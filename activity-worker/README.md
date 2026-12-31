# NationBot Activity Worker

Stable front door for the Discord Activity:
**https://nationbot.multibots.workers.dev**

`src/worker.js` reverse-proxies everything to the Flask dashboard
on X Systems (`BACKEND_URL` secret). The backend hostname is a
quick-tunnel URL that changes on every restart; the bot pushes
the fresh one into the secret automatically
(`bot/cf_worker.py`, env `CF_API_TOKEN` / `CF_ACCOUNT_ID` /
`CF_WORKER_NAME=nationbot`).

Deploy/update is website-only: Cloudflare dashboard →
Workers & Pages → nationbot → Edit code → paste `src/worker.js`
→ Deploy. Full setup (API token, account ID, X Systems env,
Discord URL mappings): `../docs/CLOUDFLARE_WORKER.md`.

Tests: `node test/worker.test.mjs` (mocked backend).
