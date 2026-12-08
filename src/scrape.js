// Fetch one snapshot of each utility's public outage map.

const KUBRA = "https://kubra.io";
const MIN_ZOOM = 7;
const MAX_ZOOM = 14;
const MAX_TILE_REQUESTS = 800; // stay under the Workers subrequest limit

// A 404 means an empty tile; anything else that fails is retried twice.
async function getJson(url, attempts = 3) {
  for (let attempt = 1; ; attempt++) {
    try {
      const response = await fetch(url, { headers: { "User-Agent": "michigan-outages-archive" } });
      if (response.status === 404) return null;
      if (!response.ok) throw new Error(`${url}: HTTP ${response.status}`);
      return await response.json();
    } catch (error) {
      if (attempt >= attempts) throw error;
      await new Promise((resolve) => setTimeout(resolve, 5000 * attempt));
    }
  }
}

export function decodePolyline(encoded) {
  const points = [];
  let index = 0, lat = 0, lon = 0;
  while (index < encoded.length) {
    for (const which of [0, 1]) {
      let shift = 0, result = 0, byte;
      do {
        byte = encoded.charCodeAt(index++) - 63;
        result |= (byte & 0x1f) << shift;
        shift += 5;
      } while (byte >= 0x20);
      const delta = result & 1 ? ~(result >> 1) : result >> 1;
      if (which === 0) lat += delta;
      else lon += delta;
    }
    points.push([lat / 1e5, lon / 1e5]);
  }
  return points;
}

// Web Mercator tile helpers (same as mercantile.tiles / mercantile.quadkey).
function tileFor(lon, lat, zoom) {
  const n = 2 ** zoom;
  const x = Math.floor(((lon + 180) / 360) * n);
  const rad = (lat * Math.PI) / 180;
  const y = Math.floor(((1 - Math.log(Math.tan(rad) + 1 / Math.cos(rad)) / Math.PI) / 2) * n);
  return [Math.min(Math.max(x, 0), n - 1), Math.min(Math.max(y, 0), n - 1)];
}

function quadkey(x, y, zoom) {
  let key = "";
  for (let z = zoom; z > 0; z--) {
    const mask = 1 << (z - 1);
    key += String((x & mask ? 1 : 0) + (y & mask ? 2 : 0));
  }
  return key;
}

// DTE: a port of the `kubra` Python package's scraper (github.com/fgregg/kubra).
// Returns the same JSON list that `kubra INSTANCE VIEW --raw` prints.
export async function scrapeKubra(instanceId, viewId) {
  const base = `${KUBRA}/stormcenter/api/v1/stormcenters/${instanceId}/views/${viewId}`;
  const state = await getJson(`${base}/currentState?preview=false`);
  const config = await getJson(`${base}/configuration/${state.stormcenterDeploymentId}?preview=false`);
  const layers = config.config.layers.data.interval_generation_data.filter((l) =>
    l.type.startsWith("CLUSTER_LAYER"),
  );
  if (layers.length !== 1) throw new Error(`expected one cluster layer, found ${layers.length}`);
  // the data path contains {qkh}: the quadkey's last three digits, reversed
  const tileUrl = (key) =>
    `${KUBRA}/${state.data.cluster_interval_generation_data}/public/${layers[0].id}/${key}.json`
      .replace("{qkh}", key.slice(-3).split("").reverse().join(""));

  const [[regionsKey, regions]] = Object.entries(state.datastatic);
  const areas = await getJson(`${KUBRA}/${regions}/${regionsKey}/serviceareas.json`);
  const points = areas.file_data[0].geom.a.flatMap(decodePolyline);
  const lats = points.map((p) => p[0]);
  const lons = points.map((p) => p[1]);
  const [x0, y0] = tileFor(Math.min(...lons), Math.max(...lats), MIN_ZOOM);
  const [x1, y1] = tileFor(Math.max(...lons), Math.min(...lats), MIN_ZOOM);
  let queue = [];
  for (let x = x0; x <= x1; x++) for (let y = y0; y <= y1; y++) queue.push(quadkey(x, y, MIN_ZOOM));

  const outages = [];
  let requests = 0;
  while (queue.length) {
    const batch = queue;
    queue = [];
    requests += batch.length;
    if (requests > MAX_TILE_REQUESTS) throw new Error(`more than ${MAX_TILE_REQUESTS} tile requests`);
    const tiles = await Promise.all(
      batch.map(async (key) => ({ key, url: tileUrl(key), data: await getJson(tileUrl(key)) })),
    );
    for (const { key, url, data } of tiles) {
      if (!data) continue;
      const clustered = data.file_data.some((o) => o.desc.cluster);
      if (!clustered || key.length === MAX_ZOOM) {
        for (const outage of data.file_data) outages.push({ ...outage, source: url });
      } else {
        for (const i of [0, 1, 2, 3]) queue.push(key + i);
      }
    }
  }
  return outages;
}

// Consumers Energy: one ArcGIS query for every outage polygon. The server now and then
// answers 200 with an empty body, so retry anything that isn't a FeatureCollection.
// The last answer is returned verbatim either way (the archive keeps what was served).
export async function scrapeConsumers(url, attempts = 3) {
  let text = "";
  for (let attempt = 1; attempt <= attempts; attempt++) {
    const response = await fetch(url, { headers: { "User-Agent": "michigan-outages-archive" } });
    text = await response.text();
    if (response.ok && text.startsWith('{"type":"FeatureCollection"')) return text;
    console.log(`Consumers attempt ${attempt}: HTTP ${response.status}, ${text.length} bytes`);
    if (attempt < attempts) await new Promise((resolve) => setTimeout(resolve, 20000));
  }
  return text;
}
