// System and area summary statistics the utilities publish next to their outage maps.
// These are overwritten in place, so the archive is the only history of them.
//
//   DTE: Kubra's summary file. Customers served, customers out, outages, and the
//        map's page mode (BLUESKY, or a storm mode DTE declares).
//   Consumers: the ArcGIS "ServiceDashboard" service. Customers served, outages,
//        wires down, hazards and crews by service district (ELECDISTWHQ), and
//        customers served and outages by county and by town (post office).
//
// Raw responses go to R2 as stats/{utility}/{YYYY-MM}/{prefix}_stats_{stamp}.json and
// roll up nightly like the outage snapshots. build/build_stats.py rebuilds the
// tables below from those files; keep the two in step.
//
//   dte_summary (DTE DB): one row per scrape.
//   area_stats (Consumers DB): one row per area and distinct set of values, with the
//     first and last scrape that showed it (like outage_state).
//   stats_snapshot (both): every scrape that succeeded.
import { chunks, jsonInsert } from "./clean.js";

const KUBRA = "https://kubra.io";
const CONSUMERS = "https://www.consumersenergy.com/arcgispublic/rest/services/ServiceDashboard/FeatureServer";
const HEADERS = { headers: { "User-Agent": "michigan-outages-archive" } };

async function fetchJson(url, attempts = 3) {
  for (let attempt = 1; ; attempt++) {
    try {
      const response = await fetch(url, HEADERS);
      if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
      return await response.json();
    } catch (error) {
      if (attempt >= attempts) throw error;
      await new Promise((resolve) => setTimeout(resolve, 5000 * attempt));
    }
  }
}

// ---------------------------------------------------------------- fetch

async function fetchDte(instanceId, viewId) {
  const base = `${KUBRA}/stormcenter/api/v1/stormcenters/${instanceId}/views/${viewId}`;
  const state = await fetchJson(`${base}/currentState?preview=false`);
  const config = await fetchJson(`${base}/configuration/${state.stormcenterDeploymentId}?preview=false`);
  const source = config.config.summary.data.interval_generation_data.source; // public/summary-1/data.json
  return fetchJson(`${KUBRA}/${state.data.interval_generation_data}/${source}`);
}

// Layer ids in the ServiceDashboard service. Layers 1 and 2 repeat the district table.
export const CONSUMERS_LEVELS = { district: 0, county: 3, town: 4 };

async function fetchConsumers() {
  const raw = {};
  for (const [level, layer] of Object.entries(CONSUMERS_LEVELS)) {
    const data = await fetchJson(
      `${CONSUMERS}/${layer}/query?where=1%3D1&outFields=*&returnGeometry=false&orderByFields=OBJECTID&f=json`);
    if (data.error || !Array.isArray(data.features)) throw new Error(`${level}: ${JSON.stringify(data).slice(0, 200)}`);
    if (data.exceededTransferLimit) throw new Error(`${level}: more rows than one query returns`);
    raw[level] = data;
  }
  return raw;
}

export const fetchStats = (env, utility) =>
  utility === "dte" ? fetchDte(env.KUBRA_INSTANCE_ID, env.KUBRA_VIEW_ID) : fetchConsumers();

// Area boundaries, for mapping area_stats. Fetched nightly; they rarely change.
export async function fetchConsumersBoundaries() {
  const out = {};
  for (const [level, layer] of Object.entries(CONSUMERS_LEVELS))
    out[level] = await fetchJson(
      `${CONSUMERS}/${layer}/query?where=1%3D1&outFields=*&returnGeometry=true&geometryPrecision=4&outSR=4326&f=geojson`);
  return out;
}

// ---------------------------------------------------------------- rows

export const DTE_COLUMNS = ["date_generated", "total_cust_s", "total_cust_a", "total_percent_cust_a",
  "total_percent_cust_active", "total_outages", "page_mode", "overwritten_ca", "overwritten_etr"];

export function dteRow(raw) {
  const s = raw.summaryFileData;
  const t = s.totals[0];
  const val = (x) => (x && typeof x === "object" ? x.val : x) ?? null;
  const bool = (x) => (x == null ? null : x ? 1 : 0);
  return {
    date_generated: s.date_generated ?? null,
    total_cust_s: val(t.total_cust_s), total_cust_a: val(t.total_cust_a),
    total_percent_cust_a: val(t.total_percent_cust_a), total_percent_cust_active: val(t.total_percent_cust_active),
    total_outages: val(t.total_outages), page_mode: s.page_mode?.mode ?? null,
    overwritten_ca: bool(s.overwritten_ca), overwritten_etr: bool(s.overwritten_etr),
  };
}

// Consumers field -> column. Names follow the source; what OUTAGE_COUNT counts
// (customers or outages) is not documented.
const NAME_FIELD = { district: "ELECDISTWHQ", county: "COUNTY_NAME", town: "POSTAL_OFFICE" };
const VALUE_FIELDS = {
  customer_count: "CUSTOMER_COUNT", outage_count: "OUTAGE_COUNT", pct_customers_out: "PCT_CUSTOMERS_OUT",
  interruption_count: "INTERRUPTION_COUNT", priority_count: "PRIORITY_COUNT", critical_count: "CRITICAL_COUNT",
  crewassigned_count: "CREWASSIGNED_COUNT", assigned_count: "ASSIGNED_COUNT", wiredown_count: "WIREDOWN_COUNT",
  hazard_count: "HAZARD_COUNT", unsecured_count: "UNSECURED_COUNT", otherhazard_count: "OTHERHAZARD_COUNT",
};
export const AREA_COLUMNS = Object.keys(VALUE_FIELDS);

// One row per area, in source order; an area listed twice keeps the first.
export function consumersRows(raw) {
  const rows = [], seen = new Set();
  for (const level of Object.keys(CONSUMERS_LEVELS)) {
    for (const { attributes: a } of raw[level].features) {
      const name = a[NAME_FIELD[level]];
      if (name == null || seen.has(`${level}\t${name}`)) continue;
      seen.add(`${level}\t${name}`);
      const row = { level, name: String(name) };
      for (const [column, field] of Object.entries(VALUE_FIELDS)) row[column] = a[field] ?? null;
      rows.push(row);
    }
  }
  return rows;
}

// ---------------------------------------------------------------- database

const same = (a, b) => AREA_COLUMNS.every((c) => (a[c] ?? null) === (b[c] ?? null));

export async function applyStats(db, utility, at, raw) {
  if (await db.prepare("SELECT 1 FROM stats_snapshot WHERE retrieved_at = ?").bind(at).first()) return { skipped: true };
  const snapshot = db.prepare("INSERT INTO stats_snapshot (retrieved_at) VALUES (?)").bind(at);

  if (utility === "dte") {
    const row = { retrieved_at: at, ...dteRow(raw) };
    await db.batch([snapshot, jsonInsert(db, "dte_summary", ["retrieved_at", ...DTE_COLUMNS], [row])]);
    return { rows: 1 };
  }

  const rows = consumersRows(raw);
  const { results: current } = await db.prepare(
    `SELECT s.* FROM area_stats s JOIN (SELECT level, name, max(id) AS id FROM area_stats GROUP BY level, name) m
     ON m.id = s.id`).all();
  const prior = new Map(current.map((r) => [`${r.level}\t${r.name}`, r]));
  let next = ((await db.prepare("SELECT max(id) AS m FROM area_stats").first("m")) ?? 0) + 1;
  const extended = [], inserted = [];
  for (const row of rows) {
    const p = prior.get(`${row.level}\t${row.name}`);
    if (p && same(p, row)) extended.push(p.id);
    else inserted.push({ id: next++, first_seen: at, last_seen: at, ...row });
  }
  const statements = [snapshot];
  for (const c of chunks(inserted))
    statements.push(jsonInsert(db, "area_stats", ["id", "level", "name", "first_seen", "last_seen", ...AREA_COLUMNS], c));
  for (const c of chunks(extended))
    statements.push(db.prepare("UPDATE area_stats SET last_seen = ? WHERE id IN (SELECT value FROM json_each(?))")
      .bind(at, JSON.stringify(c)));
  await db.batch(statements);
  return { rows: rows.length, new_rows: inserted.length };
}
