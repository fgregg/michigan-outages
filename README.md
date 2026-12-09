# Michigan outage archive

An hourly archive of the public outage maps of DTE Energy and Consumers Energy,
running on Cloudflare: a Worker scrapes both maps at :17 past every hour, keeps every
raw snapshot in R2, and folds each one into a clean database of outages in D1.

Snapshots go back to July 2023. They were collected by the earlier GitHub Actions
scrapers (fgregg/dte-outages, fgregg/consumer-energy-outages) and moved here.

## Data

**Downloads**, one file each, refreshed nightly:

| | DTE | Consumers Energy |
|---|---|---|
| Every raw snapshot (tar.gz) | [dte-all.tar.gz](https://data.bunkum.us/raw/dte/dte-all.tar.gz) (100 MB) | [ce-all.tar.gz](https://data.bunkum.us/raw/consumers/ce-all.tar.gz) (114 MB) |
| Clean database (SQLite, zipped) | [dte_outages.db.zip](https://data.bunkum.us/clean/dte_outages.db.zip) (86 MB) | [consumers_outages.db.zip](https://data.bunkum.us/clean/consumers_outages.db.zip) (59 MB) |

**Raw snapshots** (the source of truth). Every scrape, byte for byte as the utility
served it, one tarball per month:

    https://data.bunkum.us/raw/dte/dte-YYYY-MM.tar.gz
    https://data.bunkum.us/raw/consumers/ce-YYYY-MM.tar.gz

Members are named `dte_YYYYMMDDHHMMSS.json` / `ce_YYYYMMDDHHMMSS.json` (UTC). DTE
files are the JSON list printed by `kubra INSTANCE VIEW --raw`
([kubra](https://github.com/fgregg/kubra)); Consumers files are the GeoJSON returned
by the outage map's ArcGIS layer. The current month's tarball is rebuilt nightly. The
newest snapshot is also at `https://data.bunkum.us/latest/{dte,consumers}.json`.

**Clean database** (derived). One D1 database per utility:

| table | one row per |
|---|---|
| `snapshot` | scrape: time, number of outages and customers out, or the error |
| `outage` | real-world outage: start, first and last snapshot it was on the map, most customers out |
| `outage_state` | distinct state of an outage: customers out, restoration estimate, cause, crew, location, polygon; `first_seen` and `last_seen` bound when the map showed it |
| `area` / `geometry` | outage polygon, stored once |

An outage *shrinking* is a sequence of `outage_state` rows with falling `customers`
and changing polygons.

How snapshots are matched to outages:

* **DTE.** Kubra gives no stable outage id. A record is the same outage as one seen
  in the last 7 days if their start times are within 1 second and their map points
  are within 1 km (the point moves as an outage shrinks). Outages DTE shows only
  inside a cluster carry the cluster's point and match on start time alone.
* **Consumers.** Same `JOB_ID`, same outage.

**Published summary statistics** (since 2026-12-09). Each hour the Worker also saves
the numbers the utilities publish beside their maps, which they overwrite in place:

* **DTE**: the Kubra summary file: customers served (`total_cust_s`), customers
  out, outages, percent with power, and the map's `page_mode` (`BLUESKY`, or a storm
  mode DTE declares). DTE's map hides these totals.
* **Consumers**: the ArcGIS `ServiceDashboard` service, by service district (31),
  county (61) and town (post office, 447): customers served, outages, percent out,
  and by district also wires down, hazards, unsecured hazards, crews assigned and
  priority outages. Columns keep the source's names (`OUTAGE_COUNT` is not
  documented). Area boundaries, refreshed nightly:
  `https://data.bunkum.us/stats/consumers/boundaries-{district,county,town}.geojson`.

Raw files: `https://data.bunkum.us/stats/{dte,consumers}/{dte,ce}-stats-YYYY-MM.tar.gz`,
all in one at `.../{dte,ce}-stats-all.tar.gz`, newest at
`https://data.bunkum.us/latest/{dte,consumers}-stats.json`. In the clean database:
`stats_snapshot` (every scrape), `dte_summary` (one row per scrape) and, for
Consumers, `area_stats` (one row per area and distinct set of values, with
`first_seen` and `last_seen`).

## API

`https://outages.bunkum.us/`

* `/{dte|consumers}/history`: outages and customers out at every snapshot
* `/{dte|consumers}/at?t=2024-08-02T12:00:00Z`: the outages on the map at the last
  snapshot at or before `t` (default: now)
* `/{dte|consumers}/outages/{id}`: one outage and every state it went through
* `/{dte|consumers}/stats?since=…&until=…`: published summary statistics (default:
  the last 30 days); for Consumers add `&level=district|county|town`

## Code

* `src/scrape.js`: fetches each map (DTE's is a port of `kubra`)
* `src/clean.js`: applies one snapshot to the clean database
* `src/stats.js`: fetches the published summary statistics and applies them
* `src/archive.js`: snapshot objects in R2 and the monthly tarballs
* `src/index.js`: crons, API and admin routes
* `build/merge_tarballs.py`: merges the monthly tarballs into the all-snapshots one
* `.github/workflows/publish-downloads.yml`: nightly, publishes the single-file
  downloads, rebuilding the clean database from the raw tarballs and checking it
  against D1 (needs secret `CLOUDFLARE_API_TOKEN` and variable `CLOUDFLARE_ACCOUNT_ID`)
* `build/build_clean.py`: rebuilds a clean database from the raw tarballs, by the
  same rules as `src/clean.js`. To change the rules, change both, rebuild, and reload
  D1. A parity test (Worker ingest vs. Python rebuild on a month of storm data) agreed
  on every row. `build/build_stats.py` does the same for the summary statistics.

Admin routes (bearer `ADMIN_TOKEN`): `POST /admin/ingest/{utility}/{filename}` with a
raw snapshot as the body, `POST /admin/rollup/{utility}/{YYYY-MM}[?kind=stats]`, and
`POST /admin/stats/{utility}` (scrape the summary statistics now).

### Rebuilding the clean database

    curl -O https://data.bunkum.us/raw/dte/dte-2023-07.tar.gz   # ... every month
    python build/build_clean.py dte dte.db dte-*.tar.gz
    sqlite3 dte.db .dump | grep -v -E '^(BEGIN TRANSACTION|COMMIT|PRAGMA)' > dte.sql
    npx wrangler d1 execute michigan-outages-dte --remote --file dte.sql

(into an empty database; stop the hourly cron while you do it, then ingest any
snapshots taken since the last tarball, oldest first.)

### Deploying

    npm install
    npx wrangler deploy
