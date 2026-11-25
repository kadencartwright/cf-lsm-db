// Raw RustFS PUT throughput from inside the swarm overlay network (no deps).
// usage: node s3raw.mjs <endpoint> <cond|plain> <concurrency> <durMs>
import { createHash, createHmac } from "node:crypto";
const [endpoint, mode, concS, durS] = process.argv.slice(2);
const AK = "slatelocal", SK = "slatelocalsecret", region = "us-east-1", bucket = "slate";
const sha = (b) => createHash("sha256").update(b).digest("hex");
const hmac = (k, s) => createHmac("sha256", k).update(s).digest();
async function put(key, body, cond) {
  const u = new URL(key === "" ? `${endpoint}/${bucket}` : `${endpoint}/${bucket}/${key}`);
  const now = new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
  const date = now.slice(0, 8);
  const h = { host: u.host, "x-amz-content-sha256": sha(body), "x-amz-date": now };
  if (cond) h["if-none-match"] = "*";
  const n = Object.keys(h).sort();
  const c = ["PUT", u.pathname, "", ...n.map((k) => `${k}:${h[k]}`), "", n.join(";"), h["x-amz-content-sha256"]].join("\n");
  const scope = `${date}/${region}/s3/aws4_request`;
  const k = hmac(hmac(hmac(hmac("AWS4" + SK, date), region), "s3"), "aws4_request");
  h.authorization = `AWS4-HMAC-SHA256 Credential=${AK}/${scope}, SignedHeaders=${n.join(";")}, Signature=${createHmac("sha256", k).update(["AWS4-HMAC-SHA256", now, scope, sha(c)].join("\n")).digest("hex")}`;
  delete h.host;
  const r = await fetch(u, { method: "PUT", headers: h, body });
  await r.arrayBuffer();
  return r.status;
}
await put("", "", false); // create bucket if missing (409 if it exists)
const conc = Number(concS), DUR = Number(durS);
let ok = 0;
const lat = [];
const stop = performance.now() + DUR;
const body = "x".repeat(600);
await Promise.all(Array.from({ length: conc }, async (_, w) => {
  for (let i = 0; ; i++) {
    const s = performance.now();
    if (s >= stop) return;
    if ((await put(`raw/${process.pid}-${w}-${i}`, body, mode === "cond")) === 200) { ok++; lat.push(performance.now() - s); }
  }
}));
lat.sort((a, b) => a - b);
console.log(JSON.stringify({ mode, conc, putsPerSec: Math.round((ok / DUR) * 1000), p50: lat.length ? +lat[lat.length >> 1].toFixed(1) : null, p99: lat.length ? +lat[Math.floor(lat.length * 0.99)].toFixed(1) : null }));
