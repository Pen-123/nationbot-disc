# NationBot [![Better Stack Badge](https://incidents.betterstack.com/status-badges/v1/monitor/39c0g.svg)](https://incidents.betterstack.com/?utm_source=status_badge)

A Discord civilization-management game bot (discord.py) with a Flask web
dashboard. Players found civilizations, manage resources and territory on a
world map, train military forces, form alliances/unions, declare wars, and
react to random events. Game state lives in **Turso/libSQL** in production
(`DATABASE_BACKEND=turso`), with Firestore as the legacy default and
local SQLite for development — see "Database backend" below.

## Layout

- `main.py` — entry point: starts the Flask dashboard thread + the Discord bot
- `bot/` — game logic (`civilization.py`, `database.py`, `events.py`,
  `config.py` balance parameters, `map_render.py` Pillow map renderer)
- `bot/commands/` — command cogs (economy, military, diplomacy, territory,
  map, store, hyperitems, industrial, unions, countryballs, admin, …)
- `web/` — Flask dashboard (`/`, `/map`, `/market`, `/auctions`,
  `/map.png`, `/<country-slug>`, `/country/<slug>`, `/api/*`, `/health`)
- `data/map_polygons.json`, `province_areas.json` — committed geo data the
  bot renders/reads at runtime (see "Regenerating geo data" below)
- `tools/generate_geojson.py` — dev-only geo data generator

## Running it (host)

The host only needs the light runtime deps — no geopandas/matplotlib/GDAL:

```bash
pip install -r requirements.txt
python main.py          # Procfile: web: python main.py
```

Environment variables (see `.env.example`):

| Variable | Required | Purpose |
| --- | --- | --- |
| `DISCORD_BOT_TOKEN` | yes (bot) | Discord bot token. Without it only the dashboard runs. |
| `DATABASE_BACKEND` | **yes (prod)** | `turso` for production. Unset/`firestore` = legacy Firestore; `sqlite` = local file |
| `TURSO_DATABASE_URL` | with turso | e.g. `libsql://<db>-<org>.turso.io` (host env only) |
| `TURSO_AUTH_TOKEN` | with turso | Secret. Host env only — never commit/paste it |
| `FIREBASE_SERVICE_ACCOUNT_JSON` | firestore only | Raw service-account JSON (best for hosted deploys) |
| `FIREBASE_SERVICE_ACCOUNT_PATH` | one of the three | Path to a service-account JSON file |
| `GOOGLE_APPLICATION_CREDENTIALS` | one of the three | Standard GCP credentials path |
| `PORT` / `SERVER_PORT` | no (5000) | Dashboard port (`PORT` wins; Pterodactyl/X Systems injects `SERVER_PORT`) |
| `FLASK_SECRET_KEY` | recommended | Stable Flask secret; random per-process key if unset |
| `DATABASE_PATH` | no (`warbot.db`) | Legacy local path kept for compatibility |
| `MAP_CACHE_TTL` | no (300) | Seconds to cache the dashboard map PNG |
| `BULK_CACHE_TTL` | no (120) | Seconds to cache bulk civ/territory reads (writes invalidate) |
- `NATIONBOT_DOC_CACHE` — in-process DB doc cache for the Turso/SQLite shim (`1` default on, `0` off).
- `NATIONBOT_WRITE_BEHIND` — Turso writes reply from cache and flush batched every ~2s (`1` default on, `0` = synchronous writes). Crash loses ≤~2s of writes; graceful stop flushes. Requires ONE bot instance.
- `NATIONBOT_PREWARM` — load whole DB into cache at boot in one trip (`1` default on, `0` off).
| `STATS_CACHE_TTL` | no (300) | Seconds to cache dashboard stats |
| `HOME_CACHE_TTL` | no (120) | Seconds to cache the dashboard homepage bundle |
| `MAP_POLYGONS_PATH` | no | Override path for `data/map_polygons.json` |
| `AUTO_SYNC_COMMANDS` / `TEST_GUILD_ID` | no | Sync slash commands at startup |
| `WEBSITE_URL` | no | Public dashboard base URL for `.overview` + `.map` links (else tunnel URL) |
| `DASHBOARD_URL` | no | Public dashboard base URL for the `.map` 🌐 button. With `CLOUDFLARE_TUNNEL_TOKEN` set, this is the named tunnel's stable hostname (e.g. `https://map.example.com`) and the bot runs the tunnel to serve it. Without a token it wins over the quick tunnel (host serves it itself). On Render it defaults to `RENDER_EXTERNAL_URL` and the tunnel auto-disables; X Systems example: `DASHBOARD_URL=http://195.123.189.238:25638` with `PORT=25638` (or the injected `SERVER_PORT`) |
| `CF_API_TOKEN` / `CLOUDFLARE_API_TOKEN` | no | Cloudflare API token (Workers Scripts Edit) so the bot auto-updates the Worker `BACKEND_URL` on tunnel rotation and at startup on Render (`RENDER_EXTERNAL_URL`) + discovers its workers.dev hostname for player links. **Secret** — host env only. See `docs/CLOUDFLARE_WORKER.md` |
| `CF_ACCOUNT_ID` | no | Cloudflare account id for the Worker auto-updater |
| `CF_WORKER_NAME` | no (nationbot) | Worker script name for the auto-updater / public URL |
| `CF_WORKERS_SUBDOMAIN` | no | workers.dev account subdomain; derives `https://<CF_WORKER_NAME>.<subdomain>.workers.dev` for player links (else auto-discovered via API) |
| `CF_PUBLIC_URL` / `PUBLIC_DASHBOARD_URL` | no | Explicit stable public base URL shown to players (overrides Worker derivation; display-only, does not stop the tunnel) |
| `RENDER_EXTERNAL_HOSTNAME` | no | Render-injected hostname fallback for the permanent dashboard URL |
| `CLOUDFLARE_TUNNEL_TOKEN` | no | Named Cloudflare tunnel token for a stable dashboard link (see "Stable dashboard link" below). **Secret** — host env only, never commit/paste it. `TUNNEL_TOKEN` accepted as a fallback name. Unset = default quick tunnel |
| `NATIONBOT_CACHE_DIR` | no | Cache dir for the pinned cloudflared binary |
| `NATIONBOT_TUNNEL` | no (on) | Dashboard tunnel: named tunnel if a token is set, else Cloudflare quick tunnel when no `DASHBOARD_URL`/`WEBSITE_URL` is set — pinned, SHA256-verified cloudflared, `https://*.trycloudflare.com` URL (changes per restart, button stays current). `0` disables both; on Render the tunnel auto-disables (permanent `*.onrender.com` URL wins; `force` overrides); download/tunnel failure just hides the button / takes the stable link down, bot unaffected |
| `DISCORD_CLIENT_ID` / `DISCORD_CLIENT_SECRET` | no | Discord OAuth for `/app` website login + Activity (identify only; secret host-env only). Register `{DASHBOARD_URL}/auth/discord/callback` as OAuth2 redirect; `.link` one-time codes work without it / when tunnel URL rotates |
| `WEB_LOGIN_SECRET` | no | HMAC key for `.link` login codes (default `FLASK_SECRET_KEY`) |
| `ADMIN_ALLOWED_IDS` | recommended | Comma-separated Discord IDs allowed admin commands; if unset a hardcoded fallback list is used |
| `GROQ_API_KEY`, `OPENROUTER`, `OPENAI_API_KEY` | no | Optional AI-flavoured commands |
| `BOT_COUNTRY_COUNT` | no | Bot country target count (default 36, cap 48; admin `.bots count` overrides) |
| `AI_AGENTS_CHANNEL_ID`, `AI_AGENTS_ENABLED`, `AI_AGENTS_INTERVAL_MINUTES` (default **2**), `AI_AGENTS_LLM`, `AI_AGENTS_STATUS_TTL` | no | AI-agent announcements/tuning (channel unset = no announcements) |
| `NATIONBOT_TUNNEL_PROTOCOL`, `NATIONBOT_TUNNEL_REGISTER_TIMEOUT` | no | Cloudflare tunnel protocol/registration timeout tuning |

Note: the bot needs the **message content** and **server members** privileged
intents enabled in the Discord Developer Portal.

### Deploying on any host (Render, X Systems, a VPS, …)

1. Pull the **latest `main`** — old checkouts keep old bugs (the
   phantom-victory and minute-per-command fixes are recent).
2. Start command: `python main.py`. Dashboard port comes from `PORT`
   (default 5000); set it if the host assigns one.
3. Set the env vars above, especially `DATABASE_BACKEND=turso` +
   `TURSO_DATABASE_URL` + `TURSO_AUTH_TOKEN` + `ADMIN_ALLOWED_IDS`.
   Without `DATABASE_BACKEND=turso` the bot silently runs on
   Firestore (startup log warns about this).
4. Run **exactly one** bot instance against the database. Two
   instances (e.g. old host + new host) double-reply, fight over
   cooldowns, and break the in-process cache's coherence.
5. CPU/RAM are rarely the bottleneck: command latency is
   DB round-trip latency × round-trip count. Pick a Turso database
   region **near the host's region** (live example: X Systems AWS EU
   host + Turso ap-south-1 Mumbai = 400–1000 ms/trip; EU DB should
   be <50 ms — move guide: [docs/TURSO_REGION_MOVE.md](docs/TURSO_REGION_MOVE.md),
   copy tool: `tools/copy_turso_db.py`). Prewarm + write-behind mask
   far-region latency meanwhile: warm commands pay 0 DB trips.
   Diagnose with `.dbping` in Discord (backend, host, 1-trip ms,
   cache/write-behind/prewarm stats) and the startup log lines
   `DB prewarm: …` / `DB startup: backend=… first_trip=…ms`;
   per-command `cmd .x took Nms db_trips=N` is also logged.

### Stable dashboard link (named Cloudflare tunnel, optional)

On **Render** none of this is needed: Render injects
`RENDER_EXTERNAL_URL` (permanent `https://<service>.onrender.com`),
the bot uses it as the dashboard URL automatically, and the
Cloudflare tunnel is auto-disabled — no changing trycloudflare
hostname, Activity/OAuth mappings stay put. Set `DASHBOARD_URL`
only to override with a custom domain.

Elsewhere, by default the dashboard link is a Cloudflare *quick tunnel*
(`https://*.trycloudflare.com`) that changes on every restart —
the `.map` 🌐 button always uses the current one, so it works,
but you can't bookmark or share the link. A *named* tunnel gives
a fixed hostname like `https://map.example.com`. The tunnel
itself is free, but it needs **your own domain** on a (free)
Cloudflare account. No domain = keep the quick tunnel, nothing
to do.

1. **Cloudflare account + domain.** Sign up / log in at
   [dash.cloudflare.com](https://dash.cloudflare.com), **Add a
   site**, enter your domain, pick the **Free** plan, and point
   the domain's nameservers at Cloudflare at your registrar
   (Cloudflare shows the two nameserver hostnames to set). Wait
   until the site shows **Active** (minutes to a few hours).
2. **Create the tunnel.** In the Cloudflare dashboard open
   **Zero Trust** (left sidebar; first time it asks you to pick
   a team name and the free plan), then **Networks → Tunnels →
   Create a tunnel → Cloudflared**, name it e.g. `nationbot`,
   **Save tunnel**.
3. **Copy the token.** The next screen shows install commands
   containing a long token (starts with `eyJ`). Copy **only the
   token**, not the whole command. The token is a **secret** —
   anyone with it can run your tunnel. It goes in the host's
   env vars only: never commit it, paste it in Discord/chat, or
   put it in code. (The bot never logs it.)
4. **Add the public hostname.** Continue to the **Public
   Hostnames** tab (or open the tunnel later → **Public
   Hostnames → Add a public hostname**):
   - **Subdomain:** e.g. `map`  ·  **Domain:** your domain  ·
     **Path:** leave empty
   - **Service:** type `HTTP`, URL `localhost:<PORT>` — i.e. the
     tunnel forwards `https://map.example.com` to
     `http://localhost:<PORT>`, where `<PORT>` is the dashboard
     port the bot actually binds: the `PORT` env if set, else
     the `SERVER_PORT` X Systems injects (see the host panel /
     startup log). If that port ever changes, update this URL.
   - **Save hostname.**
5. **Set env vars on the host** (X Systems: server → Startup /
   environment variables), then **restart** the server (still
   exactly one instance):
   - `CLOUDFLARE_TUNNEL_TOKEN=<the token from step 3>`
   - `DASHBOARD_URL=https://map.example.com` (your hostname from
     step 4, no trailing slash, no `/map` path)
   - Make sure `NATIONBOT_TUNNEL` is not `0`.
6. **Verify.** The startup log should say `Named Cloudflare
   tunnel: stable dashboard URL https://map.example.com` and
   then `🌐 Named dashboard tunnel live: https://map.example.com/map`.
   Open that URL and check `.map`'s 🌐 button points at it. The
   link now survives restarts.

Troubleshooting:

- **502 / 1033 error page** — the tunnel is up but can't reach
  the dashboard: the public hostname's `localhost:<PORT>`
  doesn't match the port the bot binds, or the bot is still
  starting. Check `PORT`/`SERVER_PORT` on the host.
- **Link works but the 🌐 button is missing** — `DASHBOARD_URL`
  is unset/invalid on the host (the bot logs a warning saying
  so; the tunnel still runs, but the bot can't know the
  hostname you configured in Cloudflare).
- **Token leaked** — in Zero Trust → Networks → Tunnels, open
  the tunnel and refresh/delete it to invalidate the old token,
  then set the new token on the host and restart.
- **Undo** — remove `CLOUDFLARE_TUNNEL_TOKEN` (and
  `DASHBOARD_URL` if it pointed at the tunnel hostname) and
  restart: you're back to the quick tunnel.

The dashboard is GET-only read-only, which is what makes
exposing it on a public hostname acceptable.

## Database backend: Firestore (default) or Turso

> **Merging/deploying the Turso support changes nothing by itself.** With
> no new environment variables set, the bot uses Firestore exactly as
> before. It only switches when you set `DATABASE_BACKEND=turso` (plus
> `TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN`); `DATABASE_BACKEND=sqlite`
> with a file path runs the same shim locally. Removing
> `DATABASE_BACKEND` (or setting it to `firestore`) and redeploying rolls
> back — the migration never writes to Firestore.

Firestore's free tier (50k reads/day) is easy for this bot to blow through;
Turso's free tier (500M rows read/month, 10M writes, 5 GB) is not.
`tools/migrate_firestore_to_turso.py` exports every collection to a
timestamped JSON backup, imports it into Turso/SQLite, and verifies
counts (exporting costs 1 Firestore read per document, so it requires
`--yes` and a paused Render service). Full step-by-step guide, including
quota-reset timing, verification checklist and rollback:
[docs/TURSO_MIGRATION.md](docs/TURSO_MIGRATION.md).

## Regenerating geo data (dev machine only)

`province_areas.json` and `data/map_polygons.json` are generated once and
committed, so the host never downloads Natural Earth data or loads the geo
stack at startup. To regenerate them after changing the region mapping:

```bash
python3 -m venv .venv-heavy
.venv-heavy/bin/pip install -r requirements-heavy.txt
.venv-heavy/bin/python tools/generate_geojson.py
git add province_areas.json data/map_polygons.json
```

(`regions.geojson` is also written for local inspection but is gitignored —
don't commit it.)

## Map rendering

`.map` in Discord and `/map.png` on the dashboard share `bot/map_render.py`:
Pillow-only equirectangular rendering of the pre-simplified polygons in
`data/map_polygons.json`, solid territory fills (no flag tiling), nation
labels on large territories, legend flag chips, gold outline for the
viewing player, darker shading for rebel-held provinces.

## Region provinces & historic bot nations

26 big countries are split into ~4-8 big attackable regions each
(292 provinces total; merged from 745 state provinces on 2026-12-27
because conquering state-by-state was too slow): Germany, United
States, Russia, China, India, Brazil, Canada, Australia, France,
United Kingdom, Spain, Italy, Turkey, Iran, Iraq, Egypt, Saudi
Arabia, Poland, Ukraine, Austria, Japan, Mexico, Argentina,
Indonesia, Pakistan, Kazakhstan. Provinces are named
`"Bavaria (Germany)"`; `.expand Bavaria` claims that region,
`.expand Germany` claims a bordering German region (capital
Brandenburg if reachable). Live worlds migrate automatically on
startup/tick (`bot/region_migration.py`): player-held land beats
bots, majority wins between players with gold compensation for
absorbed states, no fullreset needed. Region groupings live in
`tools/generate_regions.py`; the old-state -> region mapping is
committed as `data/region_members.json`.

20 historic bot nations (🤖, EASY/MEDIUM/HARD) seed into their historic
territory when free — Soviet Union, British Empire, Ottoman Empire,
Napoleonic France, German Empire, Kingdom of Prussia (East Prussia +
Posen + Brandenburg/Berlin; German Empire gets West Prussia + Upper
Silesia + the remaining German states; the Polish-Lithuanian
Commonwealth gets the remaining Polish-Lithuanian lands), Austrian
Empire, Kingdom of Castile, Mamluk Sultanate, Qajar Persia, Kingdom of
Italy, and EASY Venice/Genoa/Naples/Granada/Cyprus/Savoy/Egypt/Nejd —
never stealing player land. Empire armies/gold scale with territory but
are capped; bot income per province diminishes beyond 7 provinces.
Old bot names (Brickistan, Pebble Republic, ...) still resolve as
aliases. `.warpreview` renders a 30fps, 720x810-max, 12s GIF (parallel
frame rendering, 2x-supersampled static map, capture flashes, battle
particles, camera push-in; <25MB for Discord).

## Daily quests & buttons

- `.quests` — today's 3 daily quests (deterministic per player/day,
  progress counted automatically from completed commands), with a
  **Claim rewards** button when any are complete
- `.questclaim` — claim completed quest rewards (same as the button);
  first claim each day pays a streak bonus (50 gold × streak, cap 350)
- `.warhelp` — category select menu covering **every** command
  (205 top-level + 20 group subcommands in 13 categories,
  coverage-tested against the real bot assembly); `.map` — Refresh button;
  `.reset` — confirm/cancel buttons instead of typing
- `.store` — item select + Buy button (or `.store <item>`)
- Trade/alliance proposals carry **Accept/Decline buttons** for the
  recipient (`.accepttrade` etc. still work)
- `.status` (alias `.profile`) — profile hub: title, resources,
  wonders count, daily streak, tutorial progress, season gain,
  prestige + Map/Quests/Achievements/Leaderboard/Wonders/Market/
  Auction buttons; `.leaderboard` (alias `.lb`) — top civs by
  power, paginated. Other aliases: `.ach` achievements, `.inv`
  inventory, `.commands` warhelp, `.labour` labor, `.buylevel`
  buytech, `.retract` rectract, `.sp` simplepeace
- `.achievements` — 23 achievements across territory/economy/military/
  diplomacy/quests, one-time gold rewards, titles (Founder → Emperor)
  shown on `.status` and the dashboard country page. Unlocks are
  checked automatically (throttled) and announced in-channel
- Slash versions: `/map`, `/quests`, `/questclaim`, `/warhelp`,
  `/status`, `/overview`, `/leaderboard`, `/achievements`, `/wonders`,
  `/spy`, `/event`, `/season`, `/seasonclaim`, `/tutorial`, `/daily`,
  `/market`, `/auction`, `/wars`, `/lastbattle`, `/techtree`,
  `/prestige`
  (sync behaviour unchanged — see `AUTO_SYNC_COMMANDS`)

Quest state lives in the `daily_quests` / `daily_quest_profiles`
Firestore collections (new docs only — no migration for existing civs).
Achievements live in the `achievements` collection, same deal.

## Wonders, espionage, events & seasons (round 3)

- `.wonders` — 8 wonders (Hanging Gardens → Orbital Spire), unique per
  player, big multi-resource costs (30k–600k total), instant build paid
  transactionally, permanent buffs: gather/tax/quest-reward %, effective
  happiness, power/defense %. Select + Build button, or `.wonders <id>`.
  Owned wonders/buffs show on `.status`; 3 extra achievements (1/4/8).
  🏁 Wonders race: the first nation worldwide to build each wonder
  gets 20% of its gold cost refunded plus permanent "first built by"
  credit in `.wonders` (registry `wonder_race/first_builders`, wiped
  by `.fullreset` so each season re-races). `.wonders pyramid` works
  (fuzzy ids).
- `.spy @user [scout|sabotage|steal]` (or `.spyname <civ name>`) —
  button menu or direct op. Costs 25/100/75 gold, success from
  spies/tech/power (clamped 15–92%), per-pair cooldowns (20m scout,
  90m damaging), per-target daily caps across all attackers +
  diminishing returns, so farming is capped and newbies are
  EV-negative. Failure = caught: target notified, attacker loses
  1 spy + 50 gold fine. State in the `espionage` collection.
- `.event` — choice events: 8 events, 3 button choices (safe / risky
  with stated odds / cautious), 6h cooldown, 180s to choose; timeout
  applies the default outcome exactly once. Random local events
  sometimes DM a choice event instead of a plain one.
- `.season` / `.seasonclaim` — weekly (ISO week, UTC) season scored
  by power *gained* vs a first-sight snapshot; top 3 with positive
  gain claim 3000/2000/1250 gold (+food) once after the week ends;
  standings freeze on first claim. Dashboard `/map` shows a hall of
  fame of past champions. Collections: `choice_events`, `seasons`,
  `season_results`.
- Dashboard `/map` — HOI4-style interactive SVG map: zoom/pan/pinch,
  🎨 colors / 🏳️ flags toggle (one flag clipped per landmass, never
  tiled), curved stretched nation names along each territory's axis,
  hover highlight, click a nation for a stats panel (population,
  army/navy/air, gold, tech, happiness, wars, alliances), 60s live
  refresh; `/api/ownership` JSON, `/map.png?mode=flags` static flag
  map. Discord `.map [flags|colors]` has the same toggle button plus
  a 🌐 Interactive Map link — a stable hostname via the named
  Cloudflare tunnel when `CLOUDFLARE_TUNNEL_TOKEN` +
  `DASHBOARD_URL` are set (see "Stable dashboard link"), else
  `DASHBOARD_URL`/`WEBSITE_URL` env if set, else the auto
  Cloudflare quick tunnel (on by default,
  `NATIONBOT_TUNNEL=0` disables; dashboard is GET-only read-only).
- Friendlier command errors (usage lines, humanized cooldowns,
  suggestions); unexpected errors never leak exception text.

## Onboarding, marketplace, war depth, tech & prestige (round 4)

- `.tutorial` — 8-step guided questline (found → gather → tax →
  build/buy → territory/map → quests → alliance/trade/spy →
  wonders/season), auto-detected from real state, Claim/Next/Skip
  buttons, 1,200 gold total one-time. Veterans (civ ≥48h at first
  contact, ≥10 quests claimed, a wonder, or tech ≥3) auto-complete
  with rewards capped at 200 gold total. State: `tutorial_progress`.
- `.daily` — login streak calendar, 7-day cycle
  100/125/150/175/200/250/350 gold (1,350/week, under quest income),
  UTC days, missing a day resets the streak (best kept). Streak +
  tutorial progress show on `.status`. State: `daily_streaks`.
- `.market` — **stock market** (2026-12-29; replaced listings
  market, auctions and `.invest` — escrow/principal auto-refunded
  on boot). Apple-Stocks-style dark chart PNG (big price, green/red
  %, gradient line, 1D/1W/1M pills, watchlist sparklines).
  Commodities food/wood/stone: prices random-walk ~10min ticks with
  named shocks (living-world events feed `pending_shocks`), spread,
  portfolio avg-cost/P&L, bots trade. Trade/front companies IPO
  shares (`.market ipo`), price follows performance, dividends.
  `.printgold` (inflation), `.forge` counterfeits, `.appraiser`
  500g catches forgeries/fronts, `.frontcompany` spy fronts.
  Collections: `economy_state`, `company_listings`.
- `.timelapse` hourly ownership snapshots (`map_snapshots`, keep
  60) → empire-growth GIF. `.buildings` capital buildings lv1-3.
  `.worldevents` drought/flood/boom/plague/gold rush (`world_events`).
- `.loan offer/un/repay` + `.loans` — player and UN loans (UN max
  500k/3 days, one active), credit score, default/garnish, debt
  betrayal. `.bank` — Nationsbank deposits (interest) and credit
  cards Normal→Black with gold-back cashback (`.bank spend/pay`).
  `.advisor rich|expand|defend|happy` — advice only, confirm ONE
  action (≤1,000g, cooldowns); no autonomous loop, no auto tax/gather.
  `.tax` — passive hourly citizen tax into treasury, `.tax <0-30>`
  sets rate (bots too, catch-up capped 24h).
- `.research` — branching tech tree (military/economy/naval/air/
  industry, tiers 1–4, exclusive tier-4 doctrines, live effects).
  `.refugees` accept/reject flows; `.crisis` era events, 3 choices.
- `.fleet`/`.squadron` — moving task forces (deploy/move/blockade/
  bombard/intercept/patrol, upkeep, return fire). `.spectate`
  live war following. `.season info/start/end/archive` — big
  season with soft reset (bank/card/score/titles kept).
  `.language` en/ar/ur/es picker; dashboard is mobile-friendly.
- `.tactics` — AI tactics **button menu** (also `/tactics`): pick a
  target (or `.tactics @rival`), then domain (land/sea/air/combined),
  formation and intensity level from selects; every change
  recalculates the real simulation live (win %, expected losses,
  force/tech/superiority/logistics, allocation, risks, AI pick vs
  yours), with Compare, Recalculate, Launch (confirm step) and
  Cancel. Text shortcuts still work: `.tactics @rival sea blockade`,
  `.tactics @rival land pincer`, `.tactics @rival combined echelon 7
  launch`, `.formations` lists tactics. Formation effects are a
  modelled layer over the game's combat maths (labelled in output);
  terrain/coast/morale/weather have no game data and are not invented.
- **Province campaigns (expansion = hard mode)** — every province
  needs a DIRECT strategy fitting its geography (land border vs sea
  link, terrain, capital, fronts, supply) or the attack is blocked
  before charging, with the needed strategy named. `.tactics` menu
  gains province + strategy selects — the province picker pages
  past Discord's 25-option cap with 🔎 partial-name search and
  front/capital/coastal/progress filters (fronts first), so a
  200+ province empire stays fully pickable; text
  `province=mosc` resolves partials and the /app Attack tab has
  the same search picker; `.campaign <nation>` shows
  persistent **0/25/50/75/100% capture meters** (collection
  `province_campaigns`). A won offensive advances at most +25
  (minimum 4 wins), the 75→100 stage needs a convincing margin or
  level 7+, defeats regress −10, repeating one strategy lets the
  defender adapt. Each stage renders a province image with a story
  beat (foothold → contested → encirclement → fall); when a nation
  falls — or any time via `.warfilm <nation>` — the whole war
  renders as an mp4 recap (ffmpeg; GIF fallback).
- Auto-attack + soldier market — `.autoattack <nation/province>
  [level] [tactic]` repeats the real `.attack` up to 12 times
  (30s apart, Stop/Status buttons, stops on peace/truce);
  `.attack central mexico 10 naval` targets a specific
  province. Soldiers come from one finite market
  (`bot/soldier_market.py`): +4,000/hour restock to 20,000,
  price 20–45g by scarcity; humans, bot nations (paid
  mobilization) and AI agents all buy from the same pool.
  Spoils of war are capped (3% gold/2% goods, max 2,500g).
  Bot wars run ~2x faster (20s loop, halved intervals, two
  battle rounds, defender counter-attacks) and bots trade
  commodities + company shares every market tick.
- War depth — `.attack` victories/defeats now attach a Pillow battle
  report image and record war score on the war doc (win +8, losses
  inflicted +1/5 capped +6, province +15). `.wars` shows active wars
  + score with Offer Peace / Demand Tribute (50–2,500 gold, ≤25% of
  payer gold) / White Peace buttons; recipients Accept/Decline via
  buttons, tribute moves transactionally once. `.lastbattle` re-sends
  your latest report. Diplomacy peace/ceasefire DB methods
  (`get_peace_offer_by_id`, ceasefires, …) implemented — those
  commands previously called missing methods.
- `.techtree` — honest tier view of the 4 flat tech tracks (general
  2,000g/level via `.buytech`; ground/naval/air 500g/level via
  `.tech <branch>`), select + Research button at existing prices,
  transactional for solo civs. (First-ever `.tech` upgrade no longer
  eats 500g without levelling.)
- `.prestige` — reset your civ for permanent prestige points
  (`min(15, √(power/1000) + territories/10 + wonders)` per prestige),
  +1% gather & power per point capped at +25%. Two-step confirm
  listing exactly what's lost (civ/resources/land/military/wonders)
  vs kept (prestige, achievements+title, quest profile). Blocked in
  a union. Points live in the `prestige` collection and show on
  `.status`/`.leaderboard`.

## Performance notes

The Firestore client is blocking, so async code goes through
`bot.adb` / `bot.aciv` (`bot/async_db.py`, worker threads) instead of
calling `bot.db` on the event loop. Bulk reads
(`get_all_civilizations` / `get_all_territories`) are TTL-cached in
`Database` and invalidated by its write paths. Territory conquest,
trade acceptance, quest claims, resource spends
(`spend_resources_transactional`), store/black-market purchases, and
achievement unlocks run as Firestore transactions, so double-invokes
can't double-spend. Economy cooldown commands are also serialized
per user (`bot.user_locks`) so cooldown check-then-set can't race.
Remaining sync code is deliberate: the Flask dashboard thread, sync
helpers that already run inside worker threads, and the union
shared-state hooks in `bot/commands/unions.py`.

## Deploying on Render

1. Create a **Web Service** from this repo (or use `render.yaml` as a
   Blueprint). Runtime: Python.
2. Build command: `pip install -r requirements.txt`
3. Start command: **`python main.py`** (not `py main.py` — `py` is a
   Windows launcher and does not exist on Render; for a manually
   created service the dashboard setting wins over `render.yaml`).
4. Environment variables (see `.env.example`): `DISCORD_BOT_TOKEN`,
   `FIREBASE_SERVICE_ACCOUNT_JSON` (raw service-account JSON),
   `ADMIN_ALLOWED_IDS` (your Discord ID), optionally
   `FLASK_SECRET_KEY`, `WEBSITE_URL`, AI keys. Render sets `PORT`.
5. Health check path: `/health` (always 200; JSON `status` is
   `healthy`/`degraded`, with honest `database`/`bot` fields —
   `database: "quota_exceeded"` while the quota breaker is open).
6. Enable the **message content** + **server members** privileged
   intents in the Discord Developer Portal, invite the bot, then run
   owner-only `.sync` once to publish slash commands.

Dashboard routes: `/` (cached homepage bundle), `/map` (interactive
SVG map + season hall of fame), `/market`, `/auctions` (read-only,
60s cache), `/<country-slug>` and `/country/<slug>` (public country
overview), `/map.png`, `/api/stats`, `/api/civilizations`,
`/api/events`, `/api/ownership`, `/api/leaderboard/<category>`,
`/health`. Unknown slugs get a helpful 404 with nav links. All pages
share a nav header (Dashboard/Map/Marketplace/Auctions).

## Quota survival (Firestore free tier: 50k reads/day)

Firestore counts **per document read**: streaming civilizations costs
N reads (N = civ count), territories 176. On 2026-12-26 the live bot
blew the daily quota (429 RESOURCE_EXHAUSTED). Audit of background
loops (idle, no commands; N=20 / N=100 civs), **before**:

| Loop | Before reads/day |
| --- | --- |
| Happiness (5 min: bulk N + re-read N) | 288×2N = 11,520 / 57,600 |
| Auction sweep (60s query, even idle/empty) | 1,440 queries (+active docs each) |
| Random events (30 min bulk) | 48N = 960 / 4,800 |
| Corporation + investment bank (hourly, separate streams) | 48N = 960 / 4,800 |
| Crypto miner + product income (hourly, separate streams) | 48N = 960 / 4,800 |
| Dashboard homepage hit (past 12s cache) | ~2N + events/wars/alliances **per hit** |
| Victory check (after every command, 2s throttle) | alliances query + civ reads per check |
| Military blockade / coding / industrial loops | 0 (in-memory) |

**After** (stale snapshots for loops/dashboard, merged hourly loops,
auction next-end gating, 120–300s caches, single-flight refresh,
victory throttle 60s):

| Loop | After reads/day |
| --- | --- |
| Happiness (5-min tick, ≤15-min snapshot, civ dict passed) | ≤96N = 1,920 / 9,600 |
| Auction sweep (0 queries until next end; 15-min idle recheck) | ≤96 idle |
| Random events (shares snapshot when recent) | ≤48N = 960 / 4,800 |
| Corporation + bank merged (one hourly fetch) | 24N = 480 / 2,400 |
| Crypto + product merged (one hourly stream) | 24N = 480 / 2,400 |
| **Idle loop total (worst case)** | **≈3,900 / ≈19,300** |

That leaves most of the 50k/day for actual commands. Gameplay
timing is unchanged (happiness/event ticks, hourly payouts, auction
settlement within 60s of end); loop/dashboard inputs may be up to
15 min / 2–5 min stale respectively.

**429 circuit breaker** (`bot/quota.py`, shared by bot + dashboard):
on quota exhaustion it opens for 5 → 15 → 60 min; loops skip ticks,
bulk reads/dashboard serve stale cache with an honest quota notice,
commands reply "database quota hit, try again later" (`.warhelp`
still works), and only one warning is logged per window. After the
window a single probe query tests recovery. Code cannot restore a
blown day's quota — it resets at **midnight Pacific**; wait, or
upgrade the Firebase project to Blaze.



**Usernames + server list on the dashboard:** nations show their
leader's Discord `@username` (homepage, country page, map legend/
tooltip, `/api/civilizations`, `/api/ownership`), and the homepage
lists every Discord server the bot is in with member counts. The
server list and live usernames come from an in-memory snapshot
`main.py` publishes from the Discord gateway cache — zero DB reads,
honest empty state while the bot is offline. Durably, civ docs store
`discord_username`/`discord_display_name`: set at `.start`, and
backfilled for existing civs on their next completed command
(throttled to one check/user/day, skipped while the quota breaker is
open; `bot/identity.py`). Until a civ is backfilled, the live
snapshot covers anyone sharing a server with the bot.

## Rust mode (experimental, per-server) — PARKED

> **Scrapped/parked (2026-12-28):** Rust deploy is off the roadmap.
> The `rust` branch is kept just in case something in the future
> wants it, and the `/rust` / `/py` toggle + Python fallback below
> stay as-is. Python is the engine; no Docker/binary deploy planned.

Server admins can flip their server between engines:

- `/rust` (or `.rust`) — toggle experimental Rust mode on/off
- `/rust status` — report the current engine without toggling
- `/py` (or `.py`) — switch back to Python (idempotent)

The Python bot stays the Discord gateway. In Rust mode, supported
**prefix** commands (`.status`, `.gather`, `.leaderboard`/`.lb`,
`.map`, `.attack`, `.start`, `.daily`, `.census`, `.tax`,
`.overview`, `.conquer`) route to the Rust prototype binary
(`nationbot-rs --exec ...`, branch `rust`) as a subprocess; every
other command — and slash versions — run Python as normal. The
per-guild choice persists in `guild_settings` (kept across
`.fullreset`, like `config`). `DEFAULT_ENGINE=python|rust` sets the
engine for guilds with no stored preference; flipping it to `rust`
later makes Rust the normal option with `/py` as the opt-out.

For Rust execution the host needs:

- `RUST_BOT_BINARY` — path to a built `nationbot-rs` binary
  (`git checkout rust && cd rust && cargo build --release`).
  **Render's Python service does not build this by default** — a
  Docker/multi-build deploy step is still required there.
- A database the binary can read: `SQLITE_DATABASE_PATH` pointing at
  the shared SQLite file (same `documents` schema as the Turso
  migration), or the Turso remote store — set **both**
  `TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN` (either one alone counts
  as unavailable). Rust cannot read Firestore; on Firestore with no
  SQLite path or Turso remote, Rust-mode commands fall back to Python
  with a throttled notice.

Fallbacks never double-execute: infra errors before any write fall
back to Python; Rust game outcomes (cooldown, no civ) and
timeout/malformed output do not re-run in Python.


## War justification, annex & puppets

No instant wars: `.justify <nation>` → pick 🏴 conquest /
🕊️ liberation / 🎭 puppet → wait **1 minute** (expires after
30 min unused) → `.declare`. Bots auto-justify; a bot declaring
on you warns you first. Existing wars are unaffected.

Victory settlement (`.annex <nation>`, also `.annexland`):
**annex land 50 gold/province, whole country capped at 1,000**,
OR **puppet the whole nation for 500**, OR **liberate** their
conquests back to their owners — any option regardless of war
goal; the matching goal is 20% cheaper. Bots accept puppeting
only when losing (≤50% of war-start land and behind on score,
≤2 provinces left, or wiped). Player targets accept/refuse by
button. Puppets pay their overlord tribute every 15 minutes,
**scaled down as the overlord gets richer**: 1,000 at ≤10k
overlord gold, 500 at 50k, 250 at 100k, floor 100 at 250k+
(partial payment if broke; unrest gain scales with the amount
squeezed), show on
maps in the overlord's tinted colour/flag under their own name,
and can revolt (unrest 100 = rebels seize a province) or wage
`.independence` (+30 war score = free). Slash: `/settlement`
(justify/annexland/puppet/independence) — run `.sync` once
after deploying. Dot commands stay primary.

### Historic puppets (only historically real ones)

| Overlord | Puppets | Basis |
|---|---|---|
| British Empire | Canada, India, UAE, Oman | Dominion/raj/protectorates |
| Soviet Union | Ukraine, Belarus, Kazakhstan, Lithuania, Latvia, Estonia, Georgia, Armenia, Azerbaijan, Uzbekistan, Turkmenistan, Kyrgyzstan, Tajikistan, Moldova | All union republics; Russia direct only |
| Ottoman Empire | Kingdom of Egypt, Hejaz, Libya, Romania, Serbia, Bulgaria | Khedivate + vassal states |
| Napoleonic France | Netherlands, Belgium, Algeria | Satellite/occupied states |
| German Empire | German East Africa, German South-West Africa, Kamerun | Colonies 1884–1918 |
| Kingdom of Italy | Italian East Africa, Albania | Colony + 1939 protectorate |
| Kingdom of Castile | Sicily, Sardinia | Crown of Aragon kingdoms |
| Republic of Venice | Dalmatia | Venetian colony |
| Republic of Genoa | Corsica | Genoese Corsica |
| Polish-Lithuanian Commonwealth | Duchy of Prussia | Polish fief 1525–1657 |
| Mamluk Sultanate | Cyprus | Tribute from 1426 |
| Kingdom of Egypt | Sudan | Anglo-Egyptian condominium claim |
| Roman Empire | Kingdom of Judea, Kingdom of Mauretania | Client kingdoms |
| Seleucid Empire | Kingdom of Armenia | Vassal kingdom |
| Kingdom of Aksum | Sabaean Kingdom | Aksumite Yemen |

Empires with no historically defensible puppets get **none**:
Kingdom of Prussia, Austrian Empire (crown lands are not
puppets), Kingdom of Naples, Emirate of Granada, Kingdom of
Cyprus, Duchy of Savoy, Qajar Persia, Emirate of Nejd, and the
ancient Macedonian/Persian/Maurya/Ptolemaic/Xiongnu/Kushan/Han/
Carthage (satrapies/provinces/allies, not puppets).

Migration is safe on a live game: puppet civs are carved only
from provinces the overlord bot itself owns (or free land on a
fresh seed) — player land is never taken.

### Historic pacts

Pre-seeded factions (WW1/WW2 mixed timeline, real members only;
puppets auto-join their overlord's pact). One pact per nation, so
overlapping Entente/Axis are not seeded.

| Pact | Leader | Core members |
|---|---|---|
| Warsaw Pact | Soviet Union | Soviet + all 14 republic puppets |
| NATO | British Empire | British, Napoleonic France, Canada, Netherlands, Belgium, Kingdom of Italy |
| Central Powers | German Empire | German, Austrian, Ottoman, Bulgaria |

Players join by invite (any pact member can `.pact invite`), by
applying — `.pact join <name>`, strength score
`provinces×100 + soldiers/10 + gold/100 ≥ 1,200`, bot members
vote (hostile relations / war with a member = no) — or by being
invited unprompted at score ≥ 2,500 (max one offer per tick,
7-day cooldown per player). Seeding never forces a player nation
or pulls a bot out of an existing pact. Pact names resolve fuzzily
(`.pact info warsaw`, `.pact war nato`).

### Alliance wars & rivalries

`.pact war <pact>` (leader only) declares a pact-vs-pact war: the
normal justification rule applies against the enemy leader
(`.justify <leader> conquest` first; an existing leader-vs-leader
war is attached to instead), then **every member is at war with
every member of the enemy pact individually** — all members
auto-join as co-belligerents (nobody is skipped for lacking a
border, a bilateral alliance with an enemy, or being an enemy's
puppet; joining a pact mid-war pulls you in too), so `.attack`,
bots and AI agents can hit any enemy member, no extra justify
needed. Alliance battles **capture land**: bot members take a
border province per won battle from any enemy member (blitz may
take two), humans/agents advance the province campaign meter
through an ally's border as well as their own and capture at
100% — a wiped/capital-fallen member falls, but the alliance
war fights on until a principal falls, shared-score blowout or
peace. A player's last territory stays bot-proof. Battles feed
one **shared war score** (`.pact war` / `.pact info`). `.pact peace`
(leader) offers coalition peace priced from that score — white
peace when even, tribute from the losing leader at a ±30 lead —
through the normal peace-offer transaction; bot leaders roll
instantly, players answer `.pact peace accept|decline`. Peace
ends the war for everyone and truces **every** cross-pact pair
(3h), not just the leaders.

### Last territory & offline defence

A player down to **one territory** can never lose it to an
AI/bot nation — bots cannot wipe a player, online or offline
(campaign meter caps at 92% against them, agents won't start
a conquest war on them). Multi-territory players can lose
provinces to bots, but while **offline** (inactive 30min+) it
is much harder: defence ×1.30 scaling +0.05/hour away (cap
×1.80), defender losses/loot shrink, campaign gains halve.
Human attackers and bot-vs-bot wars are unaffected
(`bot/offline_shield.py`).

### Pact discussion & leader memory

`.pact discuss` (alias `.pact talk`) opens a button menu with your
pact leader: **war, peace, aid, counterattack, trade**, or a
free-text **message**. Text forms work too (`.pact discuss war
NATO`, `.pact discuss aid 500 100`, `.pact discuss counterattack
Warsaw Pact 7`, `.pact discuss message thank you`). Free text with a clear
intent is understood, not just noted: `.pact discuss message
the soviets own nearly everything, plan a counter attack,
safe haven in north america, rebuild behind the atlantic`
routes into the real counterattack planner against the
Soviet Union's pact with that regional strategy in the reply;
an unclear target gets a clarification with options. A **bot
leader** replies in character and judges deterministically from
ideology/tier personality plus persisted memory — relationship
score, grievances, and promises made/kept/broken — which moves
its accept threshold; an optional LLM (`PACT_DISCUSS_LLM=0`
disables) may only rephrase the reply, never decide. A **human
leader** gets an Accept/Decline proposal (channel buttons + DM,
or `.pact discuss accept|decline [id]`). Accepted proposals
execute for real through the existing machinery (alliance-war
declare/peace, `.pact aid` transfers, transactional trade) after
a confirm step; cancelling after acceptance breaks the promise
and is remembered. **Counterattack** planning picks the enemy
(active alliance-war enemy first), assigns every member a front
by strength, simulates each front with the real tactics engine
(win chance + expected losses), proposes aid and timing (now /
after recruit), and on Accept runs justify/declare/aid/attack
with every truce/ally/cooldown guard intact — Counter-propose
adjusts intensity/aid and the leader re-evaluates. The same
discussion lives in the **/app Diplomacy tab** (login + CSRF +
rate limit, `POST /api/app/discussion`), and every pact leader
is listed at **[/leaders](/leaders)** (personality, memory,
discussion log, talk form when logged in). The leader's reply
is always shown as a **💬 <leader> says:** quote in Discord,
the app and on /leaders.

`.rivalry [nation]` shows the head-to-head record derived from all
past wars (W-L-D, provinces, points). Lost your last war to them?
`.rematch <nation>` starts a revenge justification in 30 seconds
(half the normal time).

### HOI4 presentation & cities

HOI4 dressing, same simple dot commands: the map uses HOI4 sea
tint/parchment land/dark borders, brass-on-dark title and legend,
spaced country labels, ⭐ capital stars and red frontline arrows
between warring neighbours. `.wars` and `.pact war` show a
war-score bar plus enemy capitulation %; `.status` shows a
🎯 national focus (next milestone) and 📋 decisions with exact
commands; `.justify` is the war-goal screen; `.pact info` is the
faction screen.

**Cities:** 457 real cities across all 292 provinces
(`bot/cities.py`), each with HOI4 victory points (VP 1–5).
`.cities [province|city|nation]` inspects them; city dots/labels
render on the map (VP≥4 dots + VP5 labels on world view, all
cities labelled on region zooms). VP pays +25 gold per point on
each `.tax`, carries a manpower value (100/VP), and drives
capitulation % (share of the enemy's war-start VP taken).


### Espionage depth, duels/tournaments & world congress (2026-12-28)

**Espionage** (`.spy <nation> [op]`, buttons or direct): scout /
sabotage / steal plus **stealtech** (300g, 5+ spies — copy
blueprints for +1 general tech level, only if they're ahead) and
**propaganda** (150g, 4+ spies — their happiness −8, yours +3).
**`.counterintel`** buys a 24h shield (200g) cutting enemy spy
success by 15%. Daily caps/cooldowns/caught penalties as before.

**Duels:** `.duel <nation> [wager]` (10–1,000g) is a wagered
exhibition battle — strength = soldiers scaled by tech + spies +
provinces, logistic win chance clamped 5–95%, **no land ever
lost**. Bot nations duel instantly; players get an escrowed
challenge to accept/decline (`.duel accept <nation>`, buttons too,
24h expiry refunds). `.duel record` shows W–L, streaks, titles.

**Tournaments:** `.tournament join` (100g entry) opens a 4–8
nation single-elimination bracket; `.tournament fill` pads with
the strongest bot empires, `.tournament start` (entrants only)
seeds by strength and runs it — champion takes entries + 500g
sponsor prize and a title. `.tournament leave` refunds pre-start.

**World Congress:** `.congress propose
<sanctions|embargo|aid|condemn> <nation>` (100g, 24h proposer
cooldown, one resolution at a time). Bots vote immediately by
interest (war enemies punish, pact-mates protect); players vote
`.congress vote yes/no` with weight 1 + provinces/10 (cap 5).
Passes at 8+ yes-weight (majority after 24h). Sanctions fine 5%
of gold (cap 2,000) into the Congress fund + happiness −10;
embargo makes every yes-voter embargo the target; aid pays up to
1,000g from the fund; condemn is happiness −5. New slash forms
ride `/progress counterintel` and `/settlement
duel|tournament|congress` — run `.sync` once after redeploy.

### Focus tree, decision missions & war bonds (2026-12-28)

**National focus tree:** `.focus` shows 15 timed focuses across
military / economy / statecraft branches (10–120 min, one at a
time; switching loses progress, rewards claim lazily on the next
`.focus`/`.status` check — no background task). Exclusive pairs
(Army Reform vs Naval Doctrine, Industrialise vs Agrarian Reform,
Diplomatic Corps vs Splendid Isolation) lock their rival forever;
the Proclaim the Empire capstone (+1 tech) needs statecraft plus
Total War or Golden Age. `.focus <id>` (fuzzy ids, slash
autocomplete), `.focus cancel`.

**Decision missions:** `.decisions` lists six 24h missions
(expand, war chest, recruit, spy network, content the people,
tech leap). Taking one costs 50 gold, one active at a time,
target is snapshot-based; `.decisions claim` pays the reward,
lapse costs −3 happiness, same mission cools down 24h after a
claim. `.decisions abandon` drops it.

**War bonds & loans:** `.bonds issue <amount>` (500–10,000)
borrows against future tax — principal now, +25% due in 7 days.
Credit limit 2,000 + 500/province outstanding, max 2 bonds.
`.bonds repay [amount]` pays oldest first (partial allowed,
overpay rolls on). Overdue bonds default lazily: −15 happiness,
owed grows +10%/week, no new bonds until repaid; land is never
seized. Slash: `/progress focus|decisions`, `/economy bonds` —
run `.sync` once after redeploy.

### Playable rebels, dynasties & trade companies (2026-12-28)

**Playable rebels:** `.rebels` lists active civil wars;
`.rebels join <nation>` volunteers you for that nation's rebel
side. `.rebels attack [province]` leads them against a loyalist
province (never the capital, never their last province, 30s
cooldown), `.rebels fund <gold>` bankrolls rebel strength
(+1 per 10 gold), `.rebels leave` walks away. At **75% of the
civil-war split the rebellion wins**: rebel provinces break away
unclaimed, the government keeps its loyalist land, and every
volunteer is paid 500 gold + 250 per battle won. A volunteer's own
land is never at risk — only soldiers and gold. The government
still wins by `.reclaim`-ing everything (volunteer records clean
up lazily), or settles with `.rebels amnesty` (300 gold per rebel
province, keeps all land, +5 happiness).

**Dynasties & heirs:** `.dynasty` founds/shows your house — a
named ruler (title follows ideology), an heir, and a trait.
Rulers age **1 year per real day** (settled lazily on `.dynasty`,
no background task) and die of old age in their late 60s–80s:
adult heir succeeds (+5 happiness, trait bonus pays out), child
heir means a regency crisis (−10), no heir a succession crisis
(−15). `.dynasty marry <nation>` proposes a marriage alliance —
players `.dynasty accept`/`decline`, bot empires roll on the spot
(500 gold dowry); both houses +10 happiness, 30-day cooldown.
`.dynasty abdicate` hands power to the heir early.

**Trade companies:** `.company charter <province>` charters a
company in one of your far provinces (1,500 gold + 500 per
existing company, max 3, never the capital): **100 gold/day per
level**, happiness −3 per charter (the control cost).
`.company claim` collects accrued gold (max 7 days banked),
`.company upgrade <province>` raises the level (max 5),
`.company revoke <province>` dissolves it (25% refund + banked
gold, +2 happiness). Lose the province and the company goes
dormant until you hold it again. Slash: `/settlement rebels`,
`/progress dynasty`, `/economy company` — run `.sync` once after
redeploy.

**Dropshipping & niche companies:** `.dropship` opens the store
dashboard (Source New Product modal — LLM gatekeeper with
deterministic fallback, `DROPSHIP_LLM=0` disables; bot count `BOT_COUNTRY_COUNT`; troll/illegal products get a HELL NAH
roast, approved get hype/margin/24-72h trend passive gold/hour,
then -90%). Slots 1-10, store tiers to Global E-Commerce Giant,
logistics Sea->Drone, marketing, AI sponsors. `.corp` registers
one company per niche (12 niches) in any nation: corporate tax +
import tariffs fund the host treasury, factories/staff/IPO
(existing share market), `.corp policy`, trade wars, sabotage.
Bot nations do all of this too. Slash: `/commerce dropship`,
`/info corp` — `.sync` once after redeploy.

## Capital fall & successor states

Every nation has a **capital province** (+25% defence, shown in
`.status`, captured last). If an enemy captures it the nation
**crumbles**: small/medium nations collapse and the conqueror
takes all remaining provinces; big empires (5+ provinces left)
split into historically real successor states, unmatched land to
the conqueror; puppets of the crumbled overlord go independent
(and stay free). A player whose capital falls continues as a
**Free remnant** — 3 provinces, half the army, gold/stats kept.

| Empire | Successors on capital fall |
|---|---|
| Soviet Union | Free Russia (white-blue-red) + republics; 14 republic puppets freed |
| German Empire / Prussia | The German Reich (black-white-red imperial tricolour, no swastika) + Poland |
| British Empire | England, Scotland, Wales, Ireland, Australia, New Zealand, Pakistan, Bangladesh, Sri Lanka, Myanmar, Malaysia, South Africa, Nigeria, Kenya, Ghana, Jordan, Yemen |
| Canada | Quebec, Newfoundland, Dominion of Canada |
| India | Pakistan, Bangladesh, Republic of India |
| Ottoman Empire | Turkey, Iraq, Syria, Jordan, Yemen |
| Napoleonic France | Free France, Italy, Spain (Catalonia) |
| Austrian Empire | Austria, Hungary, Czechoslovakia, Yugoslavia |
| Polish-Lithuanian Commonwealth | Poland, Lithuania, Ukraine, Belarus |
| Kingdom of Italy | Republic of Italy, Libya |
| Castile / Mamluk / Qajar | Spain / Syria+Jordan+Hejaz / Persia |
| Roman Empire | Byzantine Empire, Western Roman Empire |

Successors are ordinary bot civs (own name/flag/colour/capital) —
justify, war and puppet them like anyone else.


## Tests

No Firebase/Discord credentials needed (fake Firestore in
`tests/conftest.py`):

```bash
python3 -m venv .venv-dev
.venv-dev/bin/pip install -r requirements-dev.txt
.venv-dev/bin/python -m pytest tests -q
```

## Contributing / rounds

**Update `.updates` every push.** Any round that changes gameplay,
commands or balance must add its changes to the "Latest Updates"
page in `bot/updates_pages.py` (prepend a bullet/field; move older
entries to "Recent Rounds" / "Older Log" as pages fill) in the same
commit. Roadmap pages live in the same file — keep them honest:
planned items are marked planned, with no promised dates.
