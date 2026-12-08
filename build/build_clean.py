"""Build the clean outage database from raw monthly snapshot tarballs.

usage: python build/build_clean.py {dte|consumers} OUT.db RAW_TARBALL [...]

The raw tarballs (one per month, every snapshot byte for byte as served) are the
source of truth; this database is derived and can be rebuilt at any time with
different rules. The Cloudflare Worker applies the same rules one snapshot at a
time (src/clean.js); keep the two in step.

Model
  snapshot       one row per scrape
  outage         one row per real-world outage
  outage_state   one row per distinct state of an outage (customers, restoration
                 estimate, cause, crew, location, polygon); first_seen/last_seen
                 are the first and last snapshots that showed it
  area/geometry  outage polygons, stored once each

Matching snapshots to outages
  DTE        same outage if start_time within 1 second and point within 1 km
             (the map point drifts as an outage shrinks). Members of a Kubra
             cluster have no point of their own; they take the cluster's point
             and match on start_time alone.
  Consumers  same outage if same JOB_ID.
"""

import datetime
import hashlib
import json
import math
import re
import sqlite3
import sys
import tarfile

MATCH_SECONDS = 1.0
MATCH_KM = 1.0
REOPEN_DAYS = 7  # an outage unseen for longer than this is never matched again

DTE_SCHEMA = """
CREATE TABLE area (id INTEGER PRIMARY KEY, sha1 TEXT NOT NULL UNIQUE, polylines TEXT NOT NULL);
CREATE TABLE snapshot (
    retrieved_at TEXT PRIMARY KEY,   -- UTC ISO 8601
    n_records INTEGER, n_outages INTEGER, n_customers INTEGER,
    error TEXT
);
CREATE TABLE outage (
    id INTEGER PRIMARY KEY,
    start_time TEXT NOT NULL,
    lat REAL, lon REAL,              -- first known location
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    max_customers INTEGER,
    ever_clustered INTEGER NOT NULL DEFAULT 0,
    current_state_id INTEGER          -- the latest outage_state row
);
CREATE TABLE outage_state (
    id INTEGER PRIMARY KEY,
    outage_id INTEGER NOT NULL REFERENCES outage(id),
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    in_cluster INTEGER NOT NULL,     -- shown only as part of a cluster
    customers INTEGER, customers_masked INTEGER,
    etr TEXT, etr_confidence TEXT,
    cause TEXT, cause_label TEXT,
    crew_status TEXT, crew_icon INTEGER,
    comments TEXT, inc_id TEXT,
    lat REAL, lon REAL, point TEXT,  -- encoded polyline, as served
    area_id INTEGER REFERENCES area(id)
);
CREATE INDEX outage_start_idx ON outage(start_time);
CREATE INDEX outage_last_seen_idx ON outage(last_seen);
CREATE INDEX state_outage_idx ON outage_state(outage_id);
CREATE INDEX state_time_idx ON outage_state(first_seen, last_seen);
"""

CONSUMERS_SCHEMA = """
CREATE TABLE geometry (id INTEGER PRIMARY KEY, sha1 TEXT NOT NULL UNIQUE, geojson TEXT NOT NULL);
CREATE TABLE snapshot (
    retrieved_at TEXT PRIMARY KEY, n_outages INTEGER, n_customers INTEGER, error TEXT
);
CREATE TABLE outage (
    id INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE,
    outage_time TEXT,
    lat REAL, lon REAL,
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    max_customers INTEGER,
    current_state_id INTEGER          -- the latest outage_state row
);
CREATE TABLE outage_state (
    id INTEGER PRIMARY KEY,
    outage_id INTEGER NOT NULL REFERENCES outage(id),
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    customers INTEGER, crew_assigned INTEGER, group_level INTEGER,
    est_restoration TEXT, est_etr TEXT, cause_cd TEXT, cause_desc TEXT,
    storm_messaging TEXT, headquarter TEXT,
    lat REAL, lon REAL,
    geometry_id INTEGER REFERENCES geometry(id)
);
CREATE INDEX state_outage_idx ON outage_state(outage_id);
CREATE INDEX state_time_idx ON outage_state(first_seen, last_seen);
CREATE INDEX outage_last_seen_idx ON outage(last_seen);
"""


def stamp(name):
    m = re.search(r"(\d{14})\.json$", name)
    return datetime.datetime.strptime(m[1], "%Y%m%d%H%M%S").replace(
        tzinfo=datetime.timezone.utc).isoformat()


def parse_time(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))


def decode_point(encoded):
    values, i = [], 0
    while i < len(encoded) and len(values) < 2:
        shift = result = 0
        while True:
            b = ord(encoded[i]) - 63
            i += 1
            result |= (b & 0x1F) << shift
            shift += 5
            if b < 0x20:
                break
        values.append(~(result >> 1) if result & 1 else result >> 1)
    return values[0] / 1e5, values[1] / 1e5


def km(a, b):
    return math.hypot((a[0] - b[0]) * 111.0, (a[1] - b[1]) * 111.0 * math.cos(math.radians(a[0])))


def canonical_json(value):
    """JSON text as JavaScript's JSON.stringify writes it, so the Worker hashes the same
    polygon to the same row: whole-number floats lose their .0, non-ASCII is kept."""
    def fix(v):
        if isinstance(v, float) and v.is_integer():
            return int(v)
        if isinstance(v, list):
            return [fix(x) for x in v]
        if isinstance(v, dict):
            return {k: fix(x) for k, x in v.items()}
        return v
    return json.dumps(fix(value), separators=(",", ":"), ensure_ascii=False)


def plain_sum(values):
    """Left-to-right float sum, as JavaScript does it (Python 3.12's sum() compensates)."""
    total = 0
    for v in values:
        total += v
    return total


def intern(conn, table, column, value):
    text = canonical_json(value)
    digest = hashlib.sha1(text.encode()).hexdigest()
    row = conn.execute(f"SELECT id FROM {table} WHERE sha1 = ?", (digest,)).fetchone()
    if row:
        return row[0]
    return conn.execute(f"INSERT INTO {table} (sha1, {column}) VALUES (?, ?)", (digest, text)).lastrowid


class Builder:
    """Applies snapshots in time order. `open` holds outages seen recently, with
    their current state, so a snapshot can be matched without querying."""

    def __init__(self, conn):
        self.conn = conn
        self.open = {}  # outage_id -> dict(key..., state_id, state tuple, last_seen)

    def expire(self, now):
        cutoff = now - datetime.timedelta(days=REOPEN_DAYS)
        for oid in [o for o, v in self.open.items() if v["last_seen_dt"] < cutoff]:
            del self.open[oid]

    def touch(self, oid, at, state, customers, new_fields):
        """Record that outage `oid` was seen at `at` in `state`."""
        info = self.open[oid]
        if info["state"] == state:
            self.conn.execute("UPDATE outage_state SET last_seen = ? WHERE id = ?", (at, info["state_id"]))
        else:
            info["state_id"] = self.insert_state(oid, at, new_fields)
            info["state"] = state
        self.conn.execute(
            "UPDATE outage SET last_seen = ?, max_customers = max(coalesce(max_customers, 0), ?) WHERE id = ?",
            (at, customers or 0, oid))
        info["last_seen_dt"] = parse_time(at)


class DteBuilder(Builder):
    STATE = ("in_cluster", "customers", "customers_masked", "etr", "etr_confidence", "cause",
             "cause_label", "crew_status", "crew_icon", "comments", "inc_id", "lat", "lon",
             "point", "area_id")

    def insert_state(self, oid, at, f):
        cols = ",".join(self.STATE)
        state_id = self.conn.execute(
            f"INSERT INTO outage_state (outage_id, first_seen, last_seen, {cols}) "
            f"VALUES (?, ?, ?, {','.join('?' * len(self.STATE))})",
            (oid, at, at, *[f[c] for c in self.STATE])).lastrowid
        self.conn.execute("UPDATE outage SET current_state_id = ? WHERE id = ?", (state_id, oid))
        return state_id

    def items(self, records):
        """Flatten a Kubra snapshot into outage observations."""
        for r in records:
            d = r.get("desc") or {}
            g = r.get("geom") or {}
            point = (g.get("p") or [None])[0]
            lat, lon = decode_point(point) if point else (None, None)
            area_id = intern(self.conn, "area", "polylines", g["a"]) if g.get("a") else None
            members = d.get("outages") or []
            if d.get("cluster") and members:
                for m in members:
                    yield self.fields(m, True, lat, lon, point, None, d)
            elif d.get("start_time"):
                yield self.fields(d, bool(d.get("cluster")), lat, lon, point, area_id, d)

    @staticmethod
    def fields(d, in_cluster, lat, lon, point, area_id, parent):
        cust = d.get("cust_a") or {}
        cause = d.get("cause")
        orig, label = (cause.get("orig"), cause.get("EN-US")) if isinstance(cause, dict) else (cause, None)
        return dict(start_time=d.get("start_time"), in_cluster=int(in_cluster),
                    customers=cust.get("val"), customers_masked=cust.get("mask"),
                    etr=d.get("etr"), etr_confidence=d.get("etr_confidence", parent.get("etr_confidence")),
                    cause=orig, cause_label=label,
                    crew_status=d.get("crew_status", parent.get("crew_status")),
                    crew_icon=None if d.get("crew_icon") is None else int(bool(d.get("crew_icon"))),
                    comments=d.get("comments", parent.get("comments")), inc_id=d.get("inc_id"),
                    lat=lat, lon=lon, point=point, area_id=area_id)

    def apply(self, at, records):
        now = parse_time(at)
        self.expire(now)
        # index open outages by start second for matching
        by_second = {}
        for oid, v in self.open.items():
            by_second.setdefault(int(v["start"]), []).append(oid)
        matched = set()
        for f in self.items(records):
            if not f["start_time"]:
                continue
            start = parse_time(f["start_time"]).timestamp()
            best, best_d = None, None
            for sec in (int(start) - 1, int(start), int(start) + 1):
                for oid in by_second.get(sec, ()):
                    v = self.open[oid]
                    if oid in matched or abs(v["start"] - start) > MATCH_SECONDS:
                        continue
                    if f["in_cluster"] or v["clustered_now"] or f["lat"] is None or v["lat"] is None:
                        d = 0.0
                    else:
                        d = km((f["lat"], f["lon"]), (v["lat"], v["lon"]))
                        if d >= MATCH_KM:
                            continue
                    if best is None or d < best_d:
                        best, best_d = oid, d
            state = tuple(f[c] for c in self.STATE)
            if best is None:
                best = self.conn.execute(
                    "INSERT INTO outage (start_time, lat, lon, first_seen, last_seen, max_customers, ever_clustered) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f["start_time"], f["lat"], f["lon"], at, at, f["customers"] or 0, f["in_cluster"])).lastrowid
                self.open[best] = dict(start=start, lat=f["lat"], lon=f["lon"], last_seen_dt=now,
                                       state=state, state_id=self.insert_state(best, at, f),
                                       clustered_now=f["in_cluster"])
                by_second.setdefault(int(start), []).append(best)
            else:
                self.touch(best, at, state, f["customers"], f)
                v = self.open[best]
                v["clustered_now"] = f["in_cluster"]
                if not f["in_cluster"] and f["lat"] is not None:
                    v["lat"], v["lon"] = f["lat"], f["lon"]
                if f["in_cluster"]:
                    self.conn.execute("UPDATE outage SET ever_clustered = 1 WHERE id = ?", (best,))
            matched.add(best)

    def snapshot(self, at, records, error=None):
        if error:
            self.conn.execute("INSERT INTO snapshot (retrieved_at, error) VALUES (?, ?)", (at, error))
            return
        self.conn.execute(
            "INSERT INTO snapshot VALUES (?, ?, ?, ?, NULL)",
            (at, len(records), sum((r.get("desc") or {}).get("n_out") or 0 for r in records),
             sum(((r.get("desc") or {}).get("cust_a") or {}).get("val") or 0 for r in records)))
        self.apply(at, records)

    @staticmethod
    def parse(raw):
        data = json.loads(raw)
        if not isinstance(data, list):
            raise ValueError("expected a list")
        return data


class ConsumersBuilder(Builder):
    STATE = ("customers", "crew_assigned", "group_level", "est_restoration", "est_etr",
             "cause_cd", "cause_desc", "storm_messaging", "headquarter", "lat", "lon", "geometry_id")

    def insert_state(self, oid, at, f):
        cols = ",".join(self.STATE)
        state_id = self.conn.execute(
            f"INSERT INTO outage_state (outage_id, first_seen, last_seen, {cols}) "
            f"VALUES (?, ?, ?, {','.join('?' * len(self.STATE))})",
            (oid, at, at, *[f[c] for c in self.STATE])).lastrowid
        self.conn.execute("UPDATE outage SET current_state_id = ? WHERE id = ?", (state_id, oid))
        return state_id

    @staticmethod
    def iso(ms):
        if ms in (None, ""):
            return None
        return datetime.datetime.fromtimestamp(int(ms) / 1000, datetime.timezone.utc).isoformat()

    def apply(self, at, features):
        now = parse_time(at)
        self.expire(now)
        by_job = {v["job"]: oid for oid, v in self.open.items()}
        seen = set()
        for feat in features:
            p = feat.get("properties") or {}
            job = p.get("JOB_ID")
            if not job or job in seen:  # a job listed twice: keep the first
                continue
            seen.add(job)
            geom = feat.get("geometry")
            ring = []
            if geom:
                coords = geom.get("coordinates") or []
                if geom.get("type") == "MultiPolygon" and coords:
                    coords = coords[0]
                ring = coords[0] if coords else []
            lat = plain_sum(c[1] for c in ring) / len(ring) if ring else None
            lon = plain_sum(c[0] for c in ring) / len(ring) if ring else None
            # OBJECTID is reassigned on every map refresh, so it is not part of the state
            f = dict(customers=p.get("CUSTOMER_COUNT"),
                     crew_assigned=p.get("CREW_ASSIGNED"), group_level=p.get("GROUP_LEVEL"),
                     est_restoration=self.iso(p.get("EST_TIME_RESTORATION")),
                     est_etr=self.iso(p.get("EST_TIME_ETR")) if p.get("EST_TIME_ETR") else None,
                     cause_cd=p.get("CAUSE_CD"), cause_desc=p.get("CAUSE_DESC"),
                     storm_messaging=p.get("DisplayStormMessaging"), headquarter=p.get("HEADQUARTER"),
                     lat=lat, lon=lon,
                     geometry_id=intern(self.conn, "geometry", "geojson", geom) if geom else None)
            state = tuple(f[c] for c in self.STATE)
            oid = by_job.get(job)
            if oid is None:
                row = self.conn.execute("SELECT id FROM outage WHERE job_id = ?", (job,)).fetchone()
                if row:  # reappeared after a long gap: same job, same outage
                    oid = row[0]
                    self.open[oid] = dict(job=job, last_seen_dt=now, state=None, state_id=None)
                    self.touch(oid, at, state, f["customers"], f)
                else:
                    oid = self.conn.execute(
                        "INSERT INTO outage (job_id, outage_time, lat, lon, first_seen, last_seen, max_customers) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (job, self.iso(p.get("OUTAGE_TIME")), lat, lon, at, at, f["customers"] or 0)).lastrowid
                    self.open[oid] = dict(job=job, last_seen_dt=now, state=state,
                                          state_id=self.insert_state(oid, at, f))
                by_job[job] = oid
            else:
                self.touch(oid, at, state, f["customers"], f)

    def snapshot(self, at, features, error=None):
        if error:
            self.conn.execute("INSERT INTO snapshot (retrieved_at, error) VALUES (?, ?)", (at, error))
            return
        self.conn.execute("INSERT INTO snapshot VALUES (?, ?, ?, NULL)",
                          (at, len(features),
                           sum((f.get("properties") or {}).get("CUSTOMER_COUNT") or 0 for f in features)))
        self.apply(at, features)

    @staticmethod
    def parse(raw):
        data = json.loads(raw)
        if "features" not in data:
            raise ValueError(json.dumps(data)[:300])
        return data["features"]


def main():
    utility, out, *tarballs = sys.argv[1:]
    conn = sqlite3.connect(out)
    if utility == "dte":
        conn.executescript(DTE_SCHEMA)
        builder = DteBuilder(conn)
    else:
        conn.executescript(CONSUMERS_SCHEMA)
        builder = ConsumersBuilder(conn)
    n = 0
    for path in sorted(tarballs):
        with tarfile.open(path) as tar:
            for member in sorted(tar.getmembers(), key=lambda m: m.name):
                at = stamp(member.name)
                raw = tar.extractfile(member).read()
                with conn:
                    try:
                        records = builder.parse(raw)
                    except (ValueError, UnicodeDecodeError) as error:
                        builder.snapshot(at, None, str(error)[:300])
                    else:
                        builder.snapshot(at, records)
                n += 1
        print(path, n, file=sys.stderr)
    conn.execute("VACUUM")


if __name__ == "__main__":
    main()
