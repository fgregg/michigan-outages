// Michigan outage archive: scrapes DTE and Consumers Energy hourly, keeps every raw
// snapshot in R2, and keeps a clean outage database per utility in D1.
import { scrapeKubra, scrapeConsumers } from "./scrape.js";
import { applySnapshot, isoSeconds, STATE_COLUMNS } from "./clean.js";
import { PREFIX, snapshotKey, stampToDate, rollUpMonth } from "./archive.js";
import { fetchStats, applyStats, fetchConsumersBoundaries, DTE_COLUMNS, AREA_COLUMNS } from "./stats.js";

const UTILITIES = ["dte", "consumers"];
const HOURLY = "17 * * * *";

const database = (env, utility) => (utility === "dte" ? env.DTE_DB : env.CONSUMERS_DB);

async function fetchRaw(env, utility) {
  if (utility === "dte") return JSON.stringify(await scrapeKubra(env.KUBRA_INSTANCE_ID, env.KUBRA_VIEW_ID));
  return scrapeConsumers(env.CONSUMERS_URL);
}

// Store a raw snapshot and fold it into the clean database.
async function ingest(env, utility, date, raw) {
  const key = snapshotKey(utility, date);
  const json = { httpMetadata: { contentType: "application/json" } };
  await env.BUCKET.put(key, raw, json);
  const result = await applySnapshot(database(env, utility), utility, isoSeconds(date), raw);
  return { key, ...result };
}

async function scrapeOne(env, utility) {
  const date = new Date();
  date.setUTCMilliseconds(0);
  const raw = await fetchRaw(env, utility);
  const result = await ingest(env, utility, date, raw);
  if (!result.error) await env.BUCKET.put(`latest/${utility}.json`, raw, {
    httpMetadata: { contentType: "application/json", cacheControl: "max-age=300" },
    customMetadata: { retrieved_at: isoSeconds(date) },
  });
  return result;
}

// Published summary statistics: raw to stats/..., rows to the stats tables.
async function ingestStats(env, utility, date, raw) {
  const text = typeof raw === "string" ? raw : JSON.stringify(raw);
  await env.BUCKET.put(snapshotKey(utility, date, "stats"), text, { httpMetadata: { contentType: "application/json" } });
  return applyStats(database(env, utility), utility, isoSeconds(date), typeof raw === "string" ? JSON.parse(raw) : raw);
}

async function statsOne(env, utility) {
  const date = new Date();
  date.setUTCMilliseconds(0);
  const raw = await fetchStats(env, utility);
  const result = await ingestStats(env, utility, date, raw);
  await env.BUCKET.put(`latest/${utility}-stats.json`, JSON.stringify(raw), {
    httpMetadata: { contentType: "application/json", cacheControl: "max-age=300" },
    customMetadata: { retrieved_at: isoSeconds(date) },
  });
  return result;
}

const monthOf = (date) => date.toISOString().slice(0, 7);

async function nightly(env) {
  const now = new Date();
  const months = [monthOf(now)];
  if (now.getUTCDate() <= 2) months.push(monthOf(new Date(now - 3 * 86400e3))); // finalize last month
  const results = [];
  for (const utility of UTILITIES) for (const month of months) {
    results.push(await rollUpMonth(env.BUCKET, utility, month));
    results.push(await rollUpMonth(env.BUCKET, utility, month, "stats"));
  }
  try {
    const boundaries = await fetchConsumersBoundaries();
    for (const [level, geojson] of Object.entries(boundaries))
      await env.BUCKET.put(`stats/consumers/boundaries-${level}.geojson`, JSON.stringify(geojson),
        { httpMetadata: { contentType: "application/geo+json" } });
    results.push({ boundaries: Object.keys(boundaries) });
  } catch (error) {
    results.push({ boundaries: String(error) });
  }
  return results;
}

// ---------------------------------------------------------------- API

const CORS = { "Access-Control-Allow-Origin": "*", "Access-Control-Allow-Methods": "GET, OPTIONS" };

const json = (body, status = 200, maxAge = 300) => new Response(JSON.stringify(body), {
  status, headers: { "Content-Type": "application/json", "Cache-Control": `public, max-age=${maxAge}`, ...CORS },
});

// outage_state rows plus the outage's start and polygon, in a common shape
function stateQuery(utility, where) {
  const columns = STATE_COLUMNS[utility].map((c) => `s.${c}`).join(", ");
  return utility === "dte"
    ? `SELECT s.outage_id, s.first_seen, s.last_seen, o.start_time, ${columns}, a.polylines AS area
       FROM outage_state s JOIN outage o ON o.id = s.outage_id LEFT JOIN area a ON a.id = s.area_id WHERE ${where}`
    : `SELECT s.outage_id, s.first_seen, s.last_seen, o.job_id, o.outage_time, ${columns}, g.geojson AS geometry
       FROM outage_state s JOIN outage o ON o.id = s.outage_id LEFT JOIN geometry g ON g.id = s.geometry_id WHERE ${where}`;
}

const parsePolygons = (rows) => rows.map((r) => {
  if (r.area) r.area = JSON.parse(r.area);
  if (r.geometry) r.geometry = JSON.parse(r.geometry);
  return r;
});

async function api(request, env, utility, rest) {
  const db = database(env, utility);
  const url = new URL(request.url);

  // GET /{utility}/history  -> every snapshot's totals
  if (rest === "history") {
    const rows = await db.prepare(
      "SELECT retrieved_at, n_outages, n_customers FROM snapshot WHERE error IS NULL ORDER BY retrieved_at").raw();
    return json({ columns: ["retrieved_at", "outages", "customers"], rows });
  }

  // GET /{utility}/at?t=ISO  -> outages on the map at the last snapshot at or before t
  if (rest === "at") {
    const t = url.searchParams.get("t") ? new Date(url.searchParams.get("t")) : new Date();
    if (isNaN(t)) return json({ error: "bad t" }, 400);
    const snapshot = await db.prepare(
      "SELECT * FROM snapshot WHERE retrieved_at <= ? AND error IS NULL ORDER BY retrieved_at DESC LIMIT 1")
      .bind(isoSeconds(t)).first();
    if (!snapshot) return json({ error: "no snapshot before t" }, 404);
    const at = snapshot.retrieved_at;
    const windowStart = isoSeconds(new Date(Date.parse(at) - 30 * 86400e3)); // no state lasts 30 days
    const { results } = await db.prepare(stateQuery(utility, "s.first_seen BETWEEN ?1 AND ?2 AND s.last_seen >= ?2"))
      .bind(windowStart, at).all();
    const live = Date.now() - Date.parse(at) < 2 * 3600e3;
    return json({ snapshot, outages: parsePolygons(results) }, 200, live ? 300 : 86400);
  }

  // GET /{utility}/stats?since=ISO&until=ISO[&level=district|county|town]  -> published summary statistics
  if (rest === "stats") {
    const until = url.searchParams.get("until") ? new Date(url.searchParams.get("until")) : new Date();
    const since = url.searchParams.get("since") ? new Date(url.searchParams.get("since"))
      : new Date(until - 30 * 86400e3);
    if (isNaN(since) || isNaN(until)) return json({ error: "bad since or until" }, 400);
    if (utility === "dte") {
      const columns = ["retrieved_at", ...DTE_COLUMNS];
      const rows = await db.prepare(`SELECT ${columns.join(", ")} FROM dte_summary
        WHERE retrieved_at BETWEEN ? AND ? ORDER BY retrieved_at`).bind(isoSeconds(since), isoSeconds(until)).raw();
      return json({ columns, rows });
    }
    const level = url.searchParams.get("level") ?? "district";
    if (!["district", "county", "town"].includes(level)) return json({ error: "bad level" }, 400);
    const columns = ["name", "first_seen", "last_seen", ...AREA_COLUMNS];
    const rows = await db.prepare(`SELECT ${columns.join(", ")} FROM area_stats
      WHERE level = ? AND last_seen >= ? AND first_seen <= ? ORDER BY first_seen, name`)
      .bind(level, isoSeconds(since), isoSeconds(until)).raw();
    return json({ level, columns, rows, boundaries: `https://data.bunkum.us/stats/consumers/boundaries-${level}.geojson` });
  }

  // GET /{utility}/outages/{id}  -> one outage and every state it went through
  const m = rest.match(/^outages\/(\d+)$/);
  if (m) {
    const outage = await db.prepare("SELECT * FROM outage WHERE id = ?").bind(+m[1]).first();
    if (!outage) return json({ error: "no such outage" }, 404);
    const { results } = await db.prepare(stateQuery(utility, "s.outage_id = ?1") + " ORDER BY s.first_seen")
      .bind(+m[1]).all();
    return json({ outage, states: parsePolygons(results) });
  }
  return json({ error: "not found" }, 404);
}

// POST /admin/ingest/{utility}/{filename}  body: the raw snapshot, as saved by the old scrapers
// POST /admin/rollup/{utility}/{YYYY-MM}[?kind=stats]
// POST /admin/stats/{utility}  scrape the summary statistics now
async function admin(request, env, path) {
  if (!env.ADMIN_TOKEN || request.headers.get("Authorization") !== `Bearer ${env.ADMIN_TOKEN}`)
    return json({ error: "unauthorized" }, 401, 0);
  let m = path.match(/^admin\/ingest\/(dte|consumers)\/([\w.]+)$/);
  if (m && request.method === "POST") {
    const date = stampToDate(m[2]);
    if (!date || !m[2].startsWith(PREFIX[m[1]] + "_")) return json({ error: "bad filename" }, 400, 0);
    return json(await ingest(env, m[1], date, await request.text()), 200, 0);
  }
  m = path.match(/^admin\/rollup\/(dte|consumers)\/(\d{4}-\d{2})$/);
  if (m && request.method === "POST")
    return json(await rollUpMonth(env.BUCKET, m[1], m[2], new URL(request.url).searchParams.get("kind") === "stats" ? "stats" : "raw"), 200, 0);
  m = path.match(/^admin\/stats\/(dte|consumers)$/);
  if (m && request.method === "POST") return json(await statsOne(env, m[1]), 200, 0);
  return json({ error: "not found" }, 404, 0);
}

export default {
  async scheduled(controller, env, ctx) {
    if (controller.cron === HOURLY) {
      const jobs = [...UTILITIES.map((u) => [u, () => scrapeOne(env, u)]),
        ...UTILITIES.map((u) => [`${u} stats`, () => statsOne(env, u)])];
      const results = await Promise.allSettled(jobs.map(([, job]) => job()));
      results.forEach((r, i) => console.log(jobs[i][0], r.status, JSON.stringify(r.value ?? String(r.reason))));
      if (results.some((r) => r.status === "rejected")) throw new Error("a scrape failed");
    } else {
      console.log(JSON.stringify(await nightly(env)));
    }
  },

  async fetch(request, env) {
    if (request.method === "OPTIONS") return new Response(null, { headers: CORS });
    const path = new URL(request.url).pathname.replace(/^\/+|\/+$/g, "");
    if (path.startsWith("admin/")) return admin(request, env, path);
    const m = path.match(/^(dte|consumers)\/(.+)$/);
    if (m && request.method === "GET") return api(request, env, m[1], m[2]);
    return json({
      about: "Hourly archive of DTE and Consumers Energy outage maps",
      raw_files: "https://data.bunkum.us/raw/{dte|consumers}/{dte|ce}-YYYY-MM.tar.gz",
      all_raw_files: "https://data.bunkum.us/raw/{dte|consumers}/{dte|ce}-all.tar.gz",
      clean_database: "https://data.bunkum.us/clean/{dte|consumers}_outages.db.zip",
      latest: "https://data.bunkum.us/latest/{dte|consumers}.json",
      stats_files: "https://data.bunkum.us/stats/{dte|consumers}/{dte|ce}-stats-YYYY-MM.tar.gz",
      all_stats_files: "https://data.bunkum.us/stats/{dte|consumers}/{dte|ce}-stats-all.tar.gz",
      latest_stats: "https://data.bunkum.us/latest/{dte|consumers}-stats.json",
      consumers_boundaries: "https://data.bunkum.us/stats/consumers/boundaries-{district|county|town}.geojson",
      endpoints: ["/{utility}/history", "/{utility}/at?t=ISO-8601", "/{utility}/outages/{id}",
        "/{utility}/stats?since=ISO-8601&until=ISO-8601 (consumers: &level=district|county|town)"],
    });
  },
};
