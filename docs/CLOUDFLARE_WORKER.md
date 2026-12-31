# Cloudflare Worker front door — website-only setup (no terminal)

The Discord Activity needs a **stable HTTPS hostname**. Ours is a
Cloudflare Worker: **https://nationbot.multibots.workers.dev**
The Worker reverse-proxies to the Flask dashboard on X Systems.
X Systems is only reachable through the quick tunnel, whose
`*.trycloudflare.com` hostname **changes on every restart** — so
the bot itself updates the Worker's `BACKEND_URL` secret through
the Cloudflare API every time a tunnel URL is discovered
(`bot/cf_worker.py`). After this one-time setup, restarts need
**zero** manual steps.

```
Discord Activity -> nationbot.multibots.workers.dev (Worker, stable)
                 -> BACKEND_URL (current trycloudflare tunnel)
                 -> Flask dashboard on X Systems
```

## 1. Worker code (one paste, website only)

1. dash.cloudflare.com → **Workers & Pages** → **nationbot**.
2. **Edit code** → delete everything → paste the whole of
   `activity-worker/src/worker.js` from this repo → **Deploy**.
   (Re-paste only when that file changes in a future update.)
3. Open `https://nationbot.multibots.workers.dev/healthz` —
   expect `{"ok":true,"backend":true}` once step 3 below is done
   and the bot has restarted once. `"backend":false` just means
   `BACKEND_URL` has not been pushed yet.

You do **not** set `BACKEND_URL` by hand. The bot does it.

## 2. API token (website only)

1. dash.cloudflare.com → top-right profile icon → **My Profile**
   → **API Tokens** → **Create Token**.
2. Use the **Edit Cloudflare Workers** template.
3. Account Resources: **Include → your account**. Zone Resources
   can stay "All zones" (the template default) — the token is
   only used to update this Worker's secret.
4. **Continue to summary → Create Token → copy it.** It is shown
   once. Treat it like a password: host env vars only, never
   paste it in chat/Discord, never commit it.

## 3. Account ID (website only)

dash.cloudflare.com → **Workers & Pages** → the **Account ID**
is shown in the right-hand sidebar (32 hex characters). It is
also the long hex segment in dashboard URLs. It is an
identifier, not a secret, but there is no reason to post it
publicly either.

## 4. X Systems env vars

In the X Systems panel for the bot server → **Startup /
Environment Variables**, add:

```
CF_API_TOKEN=<the token from step 2>
CF_ACCOUNT_ID=<the account id from step 3>
CF_WORKER_NAME=nationbot
```

Then **restart the bot once**. In the console log look for:

```
☁️ Cloudflare Worker nationbot BACKEND_URL updated -> https://….trycloudflare.com
```

That line = done forever. Every future restart/respawn pushes
the fresh tunnel URL automatically (with retries). If instead
you see `BACKEND_URL update failed`, the log line says why
(403 = token permissions/account wrong; 404 = worker name
wrong). If you see `Cloudflare Worker auto-update off`, the env
vars did not reach the process — check they are on the right
server and restart.

## 5. Discord Developer Portal

Activities → enable (existing NationBot app, no new app).
URL Mappings:

| Prefix | Target |
|---|---|
| `/` | `nationbot.multibots.workers.dev` |
| `/sdk` | `cdn.jsdelivr.net/npm/@discord/embedded-app-sdk@1.6.1/+esm` |

No `/api` mapping needed: the Worker proxies `/api/*` itself.
See `docs/OPERATION_DTA.md` for the rest of the Activity setup.
For website Discord login, register the redirect URI on the
stable hostname: `https://nationbot.multibots.workers.dev/auth/discord/callback`.
Do **NOT** set `DASHBOARD_URL` to the workers.dev hostname:
with no named-tunnel token, a set DASHBOARD_URL tells the bot
"host serves this itself" and it stops starting the quick
tunnel — the backend the Worker proxies to would never exist.
Leave DASHBOARD_URL/WEBSITE_URL unset in this setup (the
`.link` code login works on any hostname meanwhile).

## Player-facing links

Every link shown to players — `.map` button, `.dashboard`,
`.link`, `.overview`, live-war, guild welcome — uses the stable
Worker hostname (`https://nationbot.multibots.workers.dev/app`),
never the rotating trycloudflare backend. With the three env
vars above the bot discovers its workers.dev subdomain through
the Cloudflare API and caches it, so **no extra env var is
needed**; `CF_WORKERS_SUBDOMAIN` / `CF_PUBLIC_URL` only override
discovery (e.g. if the token cannot read the subdomain). Until
the hostname is known, links stay hidden rather than leaking
the tunnel URL.

## Notes / limits

- Free Workers tier (100k requests/day) is plenty; the proxy is
  ~1ms CPU per request. Dynamic `/app`, `/api/*`, `/auth/*`
  responses are `no-store`, never edge-cached.
- The bot only ever PATCHes the single `BACKEND_URL` secret
  (secrets-bulk merge); other Worker secrets are untouched.
- If the tunnel is mid-rotation the Worker answers a clean
  `502 backend unreachable` JSON instead of hanging; it heals
  itself when the bot pushes the new URL.
- A named Cloudflare Tunnel + owned domain remains the cleaner
  long-term backend; this setup needs no domain at all.
