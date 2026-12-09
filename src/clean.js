// Apply one raw snapshot to the clean database (D1). This mirrors
// build/build_clean.py, which rebuilds the same database from the raw tarballs;
// keep the two in step.
import { decodePolyline } from "./scrape.js";

const MATCH_SECONDS = 1.0;
const MATCH_KM = 1.0;
const REOPEN_DAYS = 7;
const CHUNK = 200; // rows per json_each statement

export const STATE_COLUMNS = {
  dte: ["in_cluster", "customers", "customers_masked", "etr", "etr_confidence", "cause",
    "cause_label", "crew_status", "crew_icon", "comments", "inc_id", "lat", "lon", "point", "area_id"],
  consumers: ["customers", "crew_assigned", "group_level", "est_restoration", "est_etr",
    "cause_cd", "cause_desc", "storm_messaging", "headquarter", "lat", "lon", "geometry_id"],
};

// SQLite column types, so values can be compared with what D1 hands back
// (a 0 sent to a TEXT column comes back as "0").
const TEXT_COLUMNS = new Set(["etr", "etr_confidence", "cause", "cause_label", "crew_status", "comments",
  "inc_id", "point", "est_restoration", "est_etr", "cause_cd", "cause_desc", "storm_messaging", "headquarter"]);
const INTEGER_COLUMNS = new Set(["in_cluster", "customers", "customers_masked", "crew_icon", "area_id",
  "crew_assigned", "group_level", "geometry_id"]);

function asStored(column, value) {
  if (value == null) return null;
  if (typeof value === "boolean") value = value ? 1 : 0;
  if (typeof value === "object") return JSON.stringify(value);
  if (TEXT_COLUMNS.has(column)) return typeof value === "number" ? String(value) : value;
  if (INTEGER_COLUMNS.has(column) && typeof value === "string" && /^-?\d+$/.test(value)) return Number(value);
  return value;
}

const stateFields = (utility, f) => Object.fromEntries(STATE_COLUMNS[utility].map((c) => [c, asStored(c, f[c])]));

// Timestamps are stored as Python's isoformat() writes them: 2026-12-08T13:05:00+00:00
export const isoSeconds = (date) => date.toISOString().replace(/\.\d{3}Z$/, "+00:00");
const isoMs = (ms) => (ms == null || ms === "" ? null : isoSeconds(new Date(Number(ms))));
const seconds = (iso) => Date.parse(iso) / 1000;
const sameState = (columns, a, b) => columns.every((c) => (a[c] ?? null) === (b[c] ?? null));

function km(a, b) {
  const dy = (a[0] - b[0]) * 111.0;
  const dx = (a[1] - b[1]) * 111.0 * Math.cos((a[0] * Math.PI) / 180);
  return Math.hypot(dx, dy);
}

export function chunks(rows, size = CHUNK) {
  const out = [];
  for (let i = 0; i < rows.length; i += size) out.push(rows.slice(i, i + size));
  return out;
}

async function sha1(text) {
  const digest = await crypto.subtle.digest("SHA-1", new TextEncoder().encode(text));
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export const jsonInsert = (db, table, columns, rows) =>
  db.prepare(`INSERT INTO ${table} (${columns.join(", ")})
              SELECT ${columns.map((c) => `json_extract(value, '$.${c}')`).join(", ")} FROM json_each(?)`)
    .bind(JSON.stringify(rows));

// Store each distinct polygon once, keyed by the SHA-1 of its JSON text (JSON.stringify;
// build_clean.py's canonical_json writes the same text). Returns Map(text -> id).
async function intern(db, table, column, texts) {
  const unique = [...new Set(texts)];
  const hashOf = new Map();
  for (const t of unique) hashOf.set(t, await sha1(t));
  const idOf = new Map();
  for (const chunk of chunks(unique)) {
    const { results } = await db
      .prepare(`SELECT id, sha1 FROM ${table} WHERE sha1 IN (SELECT value FROM json_each(?))`)
      .bind(JSON.stringify(chunk.map((t) => hashOf.get(t)))).all();
    for (const r of results) idOf.set(r.sha1, r.id);
  }
  const missing = unique.filter((t) => !idOf.has(hashOf.get(t)));
  if (missing.length) {
    let next = ((await db.prepare(`SELECT max(id) AS m FROM ${table}`).first("m")) ?? 0) + 1;
    const rows = missing.map((t) => ({ id: next++, sha1: hashOf.get(t), [column]: t }));
    await db.batch(chunks(rows, 50).map((c) => jsonInsert(db, table, ["id", "sha1", column], c)));
    for (const r of rows) idOf.set(r.sha1, r.id);
  }
  return new Map(unique.map((t) => [t, idOf.get(hashOf.get(t))]));
}

// Outages seen in the last REOPEN_DAYS, each with its current state, oldest first:
// cluster members often share a start time, and ties go to the oldest outage.
async function openOutages(db, utility, at, keyColumn) {
  const cutoff = isoSeconds(new Date(Date.parse(at) - REOPEN_DAYS * 86400e3));
  const columns = STATE_COLUMNS[utility].map((c) => `s.${c}`).join(", ");
  const { results } = await db
    .prepare(`SELECT o.id AS outage_id, o.${keyColumn} AS key, o.current_state_id AS state_id, ${columns}
              FROM outage o JOIN outage_state s ON s.id = o.current_state_id
              WHERE o.last_seen >= ? ORDER BY o.id`)
    .bind(cutoff).all();
  return results;
}

async function recordError(db, at, error) {
  await db.prepare("INSERT INTO snapshot (retrieved_at, error) VALUES (?, ?)")
    .bind(at, String(error).slice(0, 300)).run();
  return { error: String(error) };
}

// Write one snapshot's changes in a single transaction (D1 runs a batch atomically).
// Each observation is {outage_id | null, prior (open outage) | null, fields, outage (new row)}.
async function commit(db, utility, at, snapshotStatement, observations, outageColumns) {
  const columns = STATE_COLUMNS[utility];
  const [maxOutage, maxState] = await db.batch([
    db.prepare("SELECT max(id) AS m FROM outage"),
    db.prepare("SELECT max(id) AS m FROM outage_state"),
  ]);
  let nextOutage = (maxOutage.results[0].m ?? 0) + 1;
  let nextState = (maxState.results[0].m ?? 0) + 1;

  const newOutages = [], newStates = [], extended = [], touched = [];
  for (const o of observations) {
    if (o.outage_id == null) {
      o.outage_id = nextOutage++;
      newOutages.push({ id: o.outage_id, first_seen: at, last_seen: at, ...o.outage });
    }
    let stateId;
    if (o.prior && sameState(columns, o.prior, o.fields)) {
      stateId = o.prior.state_id;
      extended.push(stateId);
    } else {
      stateId = nextState++;
      newStates.push({ id: stateId, outage_id: o.outage_id, first_seen: at, last_seen: at, ...o.fields });
    }
    touched.push({ id: o.outage_id, state: stateId, customers: o.fields.customers ?? 0,
      clustered: o.fields.in_cluster ? 1 : 0 });
  }

  const statements = [snapshotStatement];
  for (const c of chunks(newOutages))
    statements.push(jsonInsert(db, "outage", ["id", "first_seen", "last_seen", ...outageColumns], c));
  for (const c of chunks(newStates))
    statements.push(jsonInsert(db, "outage_state", ["id", "outage_id", "first_seen", "last_seen", ...columns], c));
  for (const c of chunks(extended))
    statements.push(db.prepare("UPDATE outage_state SET last_seen = ? WHERE id IN (SELECT value FROM json_each(?))")
      .bind(at, JSON.stringify(c)));
  const clustered = utility === "dte" ? ", ever_clustered = max(ever_clustered, t.clustered)" : "";
  for (const c of chunks(touched))
    statements.push(db.prepare(
      `UPDATE outage SET last_seen = ?1, current_state_id = t.state,
              max_customers = max(coalesce(max_customers, 0), t.customers) ${clustered}
       FROM (SELECT json_extract(value, '$.id') AS id, json_extract(value, '$.state') AS state,
                    json_extract(value, '$.customers') AS customers,
                    json_extract(value, '$.clustered') AS clustered FROM json_each(?2)) AS t
       WHERE outage.id = t.id`).bind(at, JSON.stringify(c)));
  await db.batch(statements);
  return { observations: observations.length, new_outages: newOutages.length, new_states: newStates.length };
}

// ---------------------------------------------------------------- DTE

function dteFields(d, inCluster, lat, lon, point, areaText, parent) {
  const cust = d.cust_a || {};
  const cause = d.cause;
  const [orig, label] = cause && typeof cause === "object"
    ? [cause.orig ?? null, cause["EN-US"] ?? null] : [cause ?? null, null];
  const inherit = (k) => (k in d ? d[k] : parent[k]) ?? null;
  return {
    start_time: d.start_time ?? null, in_cluster: inCluster ? 1 : 0,
    customers: cust.val ?? null, customers_masked: cust.mask ?? null,
    etr: d.etr ?? null, etr_confidence: inherit("etr_confidence"),
    cause: orig, cause_label: label, crew_status: inherit("crew_status"),
    crew_icon: d.crew_icon == null ? null : d.crew_icon ? 1 : 0,
    comments: inherit("comments"), inc_id: d.inc_id ?? null,
    lat, lon, point, areaText,
  };
}

export async function applyDte(db, at, raw) {
  let records;
  try {
    records = JSON.parse(raw);
    if (!Array.isArray(records)) throw new Error("expected a list");
  } catch (error) {
    return recordError(db, at, error);
  }

  const items = [];
  for (const r of records) {
    const d = r.desc || {};
    const g = r.geom || {};
    const point = (g.p || [null])[0] ?? null;
    const [lat, lon] = point ? decodePolyline(point)[0] : [null, null];
    const members = d.outages || [];
    if (d.cluster && members.length) {
      for (const m of members) items.push(dteFields(m, true, lat, lon, point, null, d));
    } else if (d.start_time) {
      items.push(dteFields(d, !!d.cluster, lat, lon, point, g.a ? JSON.stringify(g.a) : null, d));
    }
  }
  const areaIds = await intern(db, "area", "polylines", items.map((f) => f.areaText).filter(Boolean));
  for (const f of items) f.area_id = f.areaText ? areaIds.get(f.areaText) : null;

  const bySecond = new Map();
  for (const o of await openOutages(db, "dte", at, "start_time")) {
    o.start = seconds(o.key);
    const key = Math.floor(o.start);
    bySecond.set(key, [...(bySecond.get(key) || []), o]);
  }
  const matched = new Set();
  const observations = [];
  for (const f of items) {
    if (!f.start_time) continue;
    const start = seconds(f.start_time);
    let best = null, bestDistance = null;
    for (const sec of [Math.floor(start) - 1, Math.floor(start), Math.floor(start) + 1]) {
      for (const o of bySecond.get(sec) || []) {
        if (matched.has(o) || Math.abs(o.start - start) > MATCH_SECONDS) continue;
        let d = 0;
        // cluster members carry the cluster's point, so they match on start time alone
        if (!(f.in_cluster || o.in_cluster || f.lat == null || o.lat == null)) {
          d = km([f.lat, f.lon], [o.lat, o.lon]);
          if (d >= MATCH_KM) continue;
        }
        if (best === null || d < bestDistance) { best = o; bestDistance = d; }
      }
    }
    const fields = stateFields("dte", f);
    if (best) {
      observations.push({ outage_id: best.outage_id, prior: best, fields });
      matched.add(best);
    } else {
      // a new outage is registered so later items in this snapshot see it, as in the Python build
      const o = { start, ...fields, outage_id: null };
      observations.push({ outage_id: null, prior: null, fields,
        outage: { start_time: f.start_time, lat: f.lat, lon: f.lon, max_customers: f.customers ?? 0,
          ever_clustered: f.in_cluster } });
      matched.add(o);
      bySecond.set(Math.floor(start), [...(bySecond.get(Math.floor(start)) || []), o]);
    }
  }
  const snapshot = db.prepare("INSERT INTO snapshot VALUES (?, ?, ?, ?, NULL)").bind(at, records.length,
    records.reduce((s, r) => s + ((r.desc || {}).n_out || 0), 0),
    records.reduce((s, r) => s + (((r.desc || {}).cust_a || {}).val || 0), 0));
  return commit(db, "dte", at, snapshot, observations,
    ["start_time", "lat", "lon", "max_customers", "ever_clustered"]);
}

// ---------------------------------------------------------------- Consumers

export async function applyConsumers(db, at, raw) {
  let features;
  try {
    const data = JSON.parse(raw);
    if (!data || !("features" in data)) throw new Error(JSON.stringify(data).slice(0, 300));
    features = data.features;
  } catch (error) {
    return recordError(db, at, error);
  }

  const items = [];
  for (const feat of features) {
    const p = feat.properties || {};
    if (!p.JOB_ID) continue;
    const geom = feat.geometry;
    let ring = [];
    if (geom) {
      let coords = geom.coordinates || [];
      if (geom.type === "MultiPolygon" && coords.length) coords = coords[0];
      ring = coords[0] || [];
    }
    items.push({
      job_id: p.JOB_ID, outage_time: isoMs(p.OUTAGE_TIME),
      customers: p.CUSTOMER_COUNT ?? null, crew_assigned: p.CREW_ASSIGNED ?? null,
      group_level: p.GROUP_LEVEL ?? null, est_restoration: isoMs(p.EST_TIME_RESTORATION),
      est_etr: p.EST_TIME_ETR ? isoMs(p.EST_TIME_ETR) : null,
      cause_cd: p.CAUSE_CD ?? null, cause_desc: p.CAUSE_DESC ?? null,
      storm_messaging: p.DisplayStormMessaging ?? null, headquarter: p.HEADQUARTER ?? null,
      // plain left-to-right sums, so Python gets the same floats
      lat: ring.length ? ring.reduce((s, c) => s + c[1], 0) / ring.length : null,
      lon: ring.length ? ring.reduce((s, c) => s + c[0], 0) / ring.length : null,
      geomText: geom ? JSON.stringify(geom) : null,
    });
  }
  const geomIds = await intern(db, "geometry", "geojson", items.map((f) => f.geomText).filter(Boolean));
  for (const f of items) f.geometry_id = f.geomText ? geomIds.get(f.geomText) : null;

  const open = new Map((await openOutages(db, "consumers", at, "job_id")).map((o) => [o.key, o]));
  // a job last seen more than REOPEN_DAYS ago is still the same outage
  const old = new Map();
  for (const c of chunks([...new Set(items.map((f) => f.job_id).filter((j) => !open.has(j)))])) {
    const { results } = await db.prepare("SELECT id, job_id FROM outage WHERE job_id IN (SELECT value FROM json_each(?))")
      .bind(JSON.stringify(c)).all();
    for (const r of results) old.set(r.job_id, r.id);
  }

  const observations = [];
  const seen = new Set();
  for (const f of items) {
    if (seen.has(f.job_id)) continue;
    seen.add(f.job_id);
    const fields = stateFields("consumers", f);
    const prior = open.get(f.job_id);
    if (prior) observations.push({ outage_id: prior.outage_id, prior, fields });
    else if (old.has(f.job_id)) observations.push({ outage_id: old.get(f.job_id), prior: null, fields });
    else observations.push({ outage_id: null, prior: null, fields,
      outage: { job_id: f.job_id, outage_time: f.outage_time, lat: f.lat, lon: f.lon, max_customers: f.customers ?? 0 } });
  }
  const snapshot = db.prepare("INSERT INTO snapshot VALUES (?, ?, ?, NULL)").bind(at, features.length,
    features.reduce((s, f) => s + ((f.properties || {}).CUSTOMER_COUNT || 0), 0));
  return commit(db, "consumers", at, snapshot, observations, ["job_id", "outage_time", "lat", "lon", "max_customers"]);
}

export async function applySnapshot(db, utility, at, raw) {
  if (await db.prepare("SELECT 1 FROM snapshot WHERE retrieved_at = ?").bind(at).first()) return { skipped: true };
  return utility === "dte" ? applyDte(db, at, raw) : applyConsumers(db, at, raw);
}
