import assert from "node:assert";
import { handleRequest } from "../src/worker.js";

const env = { BACKEND_URL: "https://abc-def.trycloudflare.com" };
let seen;
const fakeFetch = async (target, init) => {
  seen = { target: String(target), init };
  return new Response(JSON.stringify({ ok: true }), {
    status: 200,
    headers: {
      "Content-Type": "application/json",
      "Set-Cookie": "nb_session=x; HttpOnly; Path=/",
      Location: "https://abc-def.trycloudflare.com/app",
    },
  });
};

// /healthz is local, reports backend configured
let res = await handleRequest(
  new Request("https://nationbot.multibots.workers.dev/healthz"), env, fakeFetch);
assert.equal(res.status, 200);
assert.deepEqual(await res.json(), { ok: true, backend: true });

// root redirects to /app keeping Discord frame params
res = await handleRequest(
  new Request("https://nationbot.multibots.workers.dev/?frame_id=1"), env, fakeFetch);
assert.equal(res.status, 302);
assert.match(res.headers.get("location"), /\/app\?frame_id=1$/);

// /app proxies to backend, Origin rewritten for CSRF same-origin
res = await handleRequest(new Request(
  "https://nationbot.multibots.workers.dev/api/app/attack/action",
  { method: "POST", body: "{}",
    headers: { Origin: "https://nationbot.multibots.workers.dev",
               Cookie: "nb_session=y" } }), env, fakeFetch);
assert.equal(seen.target,
  "https://abc-def.trycloudflare.com/api/app/attack/action");
assert.equal(seen.init.headers.get("origin"),
  "https://abc-def.trycloudflare.com");
assert.equal(seen.init.headers.get("cookie"), "nb_session=y");
assert.equal(res.headers.get("cache-control"), "no-store");
assert.match(res.headers.get("set-cookie") || "", /nb_session=x/);
assert.equal(res.headers.get("location"), "/app"); // tunnel host stripped

// no BACKEND_URL -> clear 503, healthz still answers
res = await handleRequest(
  new Request("https://nationbot.multibots.workers.dev/app"), {}, fakeFetch);
assert.equal(res.status, 503);

// backend down (tunnel rotating) -> 502 JSON, not a crash
res = await handleRequest(
  new Request("https://nationbot.multibots.workers.dev/app"), env,
  async () => { throw new Error("fetch failed"); });
assert.equal(res.status, 502);

console.log("worker tests passed");
