// NationBot Discord Activity front door (Operation D-T-A).
//
// Stable workers.dev HTTPS origin -> reverse proxy to the Flask
// dashboard on X Systems (env.BACKEND_URL). The backend is only
// reachable via the quick tunnel, whose hostname changes on every
// restart; the bot auto-updates the BACKEND_URL secret via the
// Cloudflare API on each tunnel discovery (bot/cf_worker.py), so
// this file never needs editing when the tunnel rotates.
//
// Full proxy (not an API allowlist): the real /app page, its
// polling, .link-code login and website attack POSTs all live on
// the Flask backend. Cookies pass both ways; Origin/Referer are
// rewritten to the backend origin because the dashboard's CSRF
// same-origin check compares Origin against its own host.

const FRAME_HEADERS = {
  // Allow embedding only by Discord (Activity iframe) + self.
  "Content-Security-Policy":
    "frame-ancestors https://discord.com https://*.discord.com " +
    "https://*.discordsays.com 'self'",
  "X-Content-Type-Options": "nosniff",
};

function json(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
      ...FRAME_HEADERS,
    },
  });
}

export async function handleRequest(request, env, fetchImpl = fetch) {
  const url = new URL(request.url);

  if (url.pathname === "/healthz") {
    return json({ ok: true, backend: Boolean(env.BACKEND_URL) });
  }
  if (!env.BACKEND_URL) {
    return json(
      { error: "BACKEND_URL not configured (bot auto-updates it " +
               "once CF_API_TOKEN/CF_ACCOUNT_ID are set on the host)" },
      503);
  }
  // Discord loads the Activity root; the app lives at /app.
  if (url.pathname === "/") {
    return Response.redirect(new URL("/app" + url.search, url), 302);
  }

  const backend = new URL(env.BACKEND_URL);
  const target = new URL(url.pathname + url.search, backend);
  const headers = new Headers(request.headers);
  headers.delete("host");
  headers.delete("cf-connecting-ip");
  // Dashboard CSRF same-origin check: Origin must match ITS host.
  if (headers.has("origin")) headers.set("origin", backend.origin);
  if (headers.has("referer")) {
    try {
      const ref = new URL(headers.get("referer"));
      headers.set("referer", backend.origin + ref.pathname + ref.search);
    } catch { headers.delete("referer"); }
  }
  headers.set("x-forwarded-host", url.host);
  headers.set("x-forwarded-proto", "https");
  if (env.BACKEND_SECRET) {
    headers.set("x-activity-secret", env.BACKEND_SECRET);
  }

  let upstream;
  try {
    upstream = await fetchImpl(target, {
      method: request.method,
      headers,
      body: ["GET", "HEAD"].includes(request.method)
        ? undefined : request.body,
      redirect: "manual",
    });
  } catch (err) {
    return json(
      { error: "backend unreachable (tunnel rotating?)",
        detail: String(err && err.message || err).slice(0, 200) },
      502);
  }

  const out = new Headers(upstream.headers);
  for (const [k, v] of Object.entries(FRAME_HEADERS)) out.set(k, v);
  // Never let a redirect leak the raw tunnel hostname to players.
  const location = out.get("location");
  if (location && location.startsWith(backend.origin)) {
    out.set("location", location.slice(backend.origin.length) || "/app");
  }
  // Session/CSRF cookies must survive; keep every Set-Cookie.
  const setCookies = typeof upstream.headers.getSetCookie === "function"
    ? upstream.headers.getSetCookie() : [];
  if (setCookies.length) {
    out.delete("set-cookie");
    for (const cookie of setCookies) out.append("set-cookie", cookie);
  }
  // Dynamic app/API/auth responses: never edge-cache. Static-ish
  // GETs keep whatever the backend said.
  if (request.method !== "GET" ||
      url.pathname.startsWith("/api/") ||
      url.pathname.startsWith("/auth/") ||
      url.pathname === "/app" || url.pathname === "/activity") {
    out.set("Cache-Control", "no-store");
  }
  return new Response(upstream.body, {
    status: upstream.status, headers: out,
  });
}

export default {
  fetch(request, env) {
    return handleRequest(request, env);
  },
};
