// Raw snapshots in R2.
//   raw/{utility}/{YYYY-MM}/{prefix}_{YYYYMMDDHHMMSS}.json   one object per scrape, as served
//   raw/{utility}/{prefix}-{YYYY-MM}.tar.gz                   that month rolled into one tarball
//   latest/{utility}.json                                    the most recent scrape
//   stats/{utility}/{YYYY-MM}/{prefix}_stats_{stamp}.json    published summary statistics (src/stats.js)
//   stats/{utility}/{prefix}-stats-{YYYY-MM}.tar.gz          rolled up the same way

export const PREFIX = { dte: "dte", consumers: "ce" };

// kind "raw" (outage snapshots) or "stats"
const TAG = { raw: "", stats: "_stats" };
const TARBALL_TAG = { raw: "", stats: "-stats" };

export function snapshotKey(utility, date, kind = "raw") {
  const stamp = date.toISOString().replace(/[-:T]/g, "").slice(0, 14);
  return `${kind}/${utility}/${stamp.slice(0, 4)}-${stamp.slice(4, 6)}/${PREFIX[utility]}${TAG[kind]}_${stamp}.json`;
}

export function stampToDate(name) {
  const m = name.match(/(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})\.json$/);
  return m && new Date(Date.UTC(+m[1], m[2] - 1, +m[3], +m[4], +m[5], +m[6]));
}

async function listAll(bucket, prefix) {
  const keys = [];
  let cursor;
  do {
    const page = await bucket.list({ prefix, cursor });
    keys.push(...page.objects.map((o) => o.key));
    cursor = page.truncated ? page.cursor : undefined;
  } while (cursor);
  return keys.sort();
}

// A ustar header, as Python's tarfile writes for short names.
function tarHeader(name, size, mtime) {
  const header = new Uint8Array(512);
  const put = (text, offset, length) => {
    const bytes = new TextEncoder().encode(text);
    header.set(bytes.subarray(0, length), offset);
  };
  const octal = (n, length) => n.toString(8).padStart(length - 1, "0") + "\0";
  put(name, 0, 100);
  put(octal(0o644, 8), 100, 8);
  put(octal(0, 8), 108, 8);
  put(octal(0, 8), 116, 8);
  put(octal(size, 12), 124, 12);
  put(octal(mtime, 12), 136, 12);
  put("        ", 148, 8); // checksum placeholder
  put("0", 156, 1);
  put("ustar\x0000", 257, 8);
  const sum = header.reduce((s, b) => s + b, 0);
  put(sum.toString(8).padStart(6, "0") + "\0 ", 148, 8);
  return header;
}

const PART_SIZE = 8 * 1024 * 1024; // R2 multipart parts must be at least 5 MiB, except the last

// Roll one month's snapshot objects into {kind}/{utility}/{prefix}[-stats]-{month}.tar.gz.
export async function rollUpMonth(bucket, utility, month, kind = "raw") {
  const keys = await listAll(bucket, `${kind}/${utility}/${month}/`);
  if (!keys.length) return { kind, month, files: 0 };
  const target = `${kind}/${utility}/${PREFIX[utility]}${TARBALL_TAG[kind]}-${month}.tar.gz`;
  const upload = await bucket.createMultipartUpload(target, { httpMetadata: { contentType: "application/gzip" } });

  const gzip = new CompressionStream("gzip");
  const writer = gzip.writable.getWriter();
  const parts = [];
  const uploading = (async () => {
    const reader = gzip.readable.getReader();
    let pending = [], size = 0;
    const flush = async () => {
      const part = new Uint8Array(size);
      let offset = 0;
      for (const chunk of pending) { part.set(chunk, offset); offset += chunk.length; }
      parts.push(await upload.uploadPart(parts.length + 1, part));
      pending = []; size = 0;
    };
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      pending.push(value); size += value.length;
      if (size >= PART_SIZE) await flush();
    }
    if (size || !parts.length) await flush();
  })();

  try {
    for (const key of keys) {
      const body = new Uint8Array(await (await bucket.get(key)).arrayBuffer());
      const name = key.split("/").pop();
      await writer.write(tarHeader(name, body.length, Math.floor(stampToDate(name) / 1000)));
      await writer.write(body);
      const padding = (512 - (body.length % 512)) % 512;
      if (padding) await writer.write(new Uint8Array(padding));
    }
    await writer.write(new Uint8Array(1024)); // end-of-archive marker
    await writer.close();
    await uploading;
    await upload.complete(parts);
  } catch (error) {
    await upload.abort();
    throw error;
  }
  return { kind, month, files: keys.length, target };
}
