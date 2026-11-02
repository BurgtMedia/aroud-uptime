#!/usr/bin/env node
/**
 * aroud uptime checker, the backup / manual runner. The hourly checks run as a Vercel Cron job (lib/uptime/checker.ts,
 * same logic); GitHub Actions only fired this every few hours, so it is an extra runner now (see README.md).
 *
 *   1. GET  $UPTIME_BASE/cron/uptime/targets   → which sites to check (Bearer $UPTIME_TOKEN)
 *   2. each site: HTTPS GET of the homepage (redirects followed, 15 s timeout), status 2xx/3xx, response time,
 *      the expected text present, and the days until its certificate expires. A failure is retried twice (after
 *      20 s and 40 s more), like the Vercel checker: one failed check counts as down.
 *   3. POST $UPTIME_BASE/cron/uptime/report    → one result per site; aroud decides about incidents and alerts.
 *
 * No dependencies (Node 20+). Logs only counts, never addresses: the repo running this can be public.
 * If aroud itself can't be reached, it pushes to $UPTIME_NTFY_TOPIC (optional) and fails the run, so GitHub emails too.
 *
 *   UPTIME_BASE=http://localhost:3317 UPTIME_TOKEN=… node monitor/check.mjs --verbose
 */
import tls from "node:tls";

const BASE = (process.env.UPTIME_BASE || "https://aroud.ch").replace(/\/$/, "");
const TOKEN = process.env.UPTIME_TOKEN || "";
const NTFY = process.env.UPTIME_NTFY_TOPIC || "";
const VERBOSE = process.argv.includes("--verbose");
const TIMEOUT_MS = 15_000;
const RETRY_AFTER_MS = [20_000, 40_000];
const PARALLEL = 8;
const MAX_BODY = 3 * 1024 * 1024;
const UA = "aroud-uptime/1.0 (+https://aroud.ch)";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (...a) => VERBOSE && console.log(...a);

/** Days until the certificate of host:443 expires (null for http:// or when it can't be read). */
function sslInfo(url) {
  const u = new URL(url);
  if (u.protocol !== "https:") return Promise.resolve({ sslDays: null, sslExpiresAt: null });
  return new Promise((resolve) => {
    const done = (v) => {
      try {
        socket.destroy();
      } catch {}
      resolve(v);
    };
    // Validation is fetch's job; here we only read the dates, also of a broken certificate.
    const socket = tls.connect({ host: u.hostname, port: Number(u.port) || 443, servername: u.hostname, rejectUnauthorized: false, timeout: 10_000 }, () => {
      const cert = socket.getPeerCertificate();
      if (!cert?.valid_to) return done({ sslDays: null, sslExpiresAt: null });
      const end = new Date(cert.valid_to);
      done({ sslDays: Math.floor((end.getTime() - Date.now()) / 86_400_000), sslExpiresAt: end.toISOString() });
    });
    socket.on("error", () => done({ sslDays: null, sslExpiresAt: null }));
    socket.on("timeout", () => done({ sslDays: null, sslExpiresAt: null }));
  });
}

/** Reads at most MAX_BODY bytes of text. */
async function readText(res) {
  if (!res.body) return "";
  const reader = res.body.getReader();
  const chunks = [];
  let size = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    size += value.length;
    if (size >= MAX_BODY) {
      await reader.cancel().catch(() => {});
      break;
    }
  }
  return new TextDecoder().decode(Buffer.concat(chunks));
}

const clean = (s) => s.replace(/&nbsp;/g, " ").replace(/&amp;/g, "&").replace(/\s+/g, " ").toLowerCase();

async function attempt(target) {
  const started = performance.now();
  try {
    const res = await fetch(target.url, {
      redirect: "follow",
      signal: AbortSignal.timeout(TIMEOUT_MS),
      headers: { "User-Agent": UA, Accept: "text/html,*/*;q=0.8", "Cache-Control": "no-cache" },
    });
    const body = await readText(res);
    const ms = Math.round(performance.now() - started);
    if (res.status >= 400) return { ok: false, status: res.status, ms, error: `HTTP ${res.status}` };
    if (target.keyword && !clean(body).includes(clean(target.keyword))) return { ok: false, status: res.status, ms, error: `Keyword “${target.keyword}” not found on the page` };
    return { ok: true, status: res.status, ms, error: null };
  } catch (err) {
    const cause = err?.cause?.code || err?.cause?.message || "";
    const msg = err?.name === "TimeoutError" ? `Timeout after ${TIMEOUT_MS / 1000} s` : [err?.message, cause].filter(Boolean).join(": ");
    return { ok: false, status: null, ms: null, error: msg.slice(0, 300) || "Not reachable" };
  }
}

async function check(target) {
  const at = new Date().toISOString();
  const [first, ssl] = await Promise.all([attempt(target), sslInfo(target.url)]);
  let result = first;
  // One dropped packet isn't downtime: try again after 20 s, then after 40 s more.
  for (const wait of RETRY_AFTER_MS) {
    if (result.ok) break;
    await sleep(wait);
    result = await attempt(target);
  }
  log(`${result.ok ? "UP  " : "DOWN"} #${target.id} ${target.url} ${result.status ?? "-"} ${result.ms ?? "-"} ms ${result.error ?? ""} ssl=${ssl.sslDays ?? "-"}d`);
  return { id: target.id, at, ...result, ...ssl };
}

async function pool(items, n, fn) {
  const out = [];
  let i = 0;
  await Promise.all(
    Array.from({ length: Math.min(n, items.length) }, async () => {
      while (i < items.length) {
        const k = i++;
        out[k] = await fn(items[k]);
      }
    }),
  );
  return out;
}

async function aroud(path, init = {}) {
  let last;
  for (let n = 0; n < 3; n++) {
    try {
      const res = await fetch(`${BASE}${path}`, { ...init, signal: AbortSignal.timeout(30_000), headers: { Authorization: `Bearer ${TOKEN}`, "Content-Type": "application/json", "User-Agent": UA } });
      if (res.status === 401) throw Object.assign(new Error("aroud refused the token (UPTIME_TOKEN differs between GitHub and Vercel?)"), { fatal: true });
      if (!res.ok) throw new Error(`aroud answered ${res.status}`);
      return await res.json();
    } catch (err) {
      last = err;
      if (err.fatal) break;
      await sleep(3_000 * (n + 1));
    }
  }
  throw last;
}

async function pushSelf(message) {
  if (!NTFY) return;
  await fetch("https://ntfy.sh", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ topic: NTFY, title: "aroud uptime checker", message, priority: 4, tags: ["warning"] }),
  }).catch(() => {});
}

async function main() {
  if (!TOKEN) throw Object.assign(new Error("UPTIME_TOKEN is not set."), { fatal: true });
  const { monitors = [] } = await aroud("/cron/uptime/targets");
  if (!monitors.length) {
    console.log("Nothing to check.");
    return;
  }
  const results = await pool(monitors, PARALLEL, check);
  const answer = await aroud("/cron/uptime/report", { method: "POST", body: JSON.stringify({ results, checker: { version: 1 } }) });
  const down = results.filter((r) => !r.ok).length;
  console.log(`Checked ${results.length} site${results.length === 1 ? "" : "s"}: ${results.length - down} up, ${down} failing. aroud saved ${answer.saved}, alerts ${answer.alerts}.`);
}

main().catch(async (err) => {
  console.error(`Uptime check failed: ${err.message}`);
  await pushSelf(`The checker couldn't talk to aroud: ${err.message}. aroud.ch may be down.`);
  process.exit(1);
});
