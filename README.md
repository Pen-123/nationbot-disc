# NationBot [![Better Stack Badge](https://incidents.betterstack.com/status-badges/v1/monitor/39c0g.svg)](https://incidents.betterstack.com/?utm_source=status_badge)

A Discord civilization-management game bot (discord.py) with a Flask web
dashboard. Players found civilizations, manage resources and territory on a
world map, train military forces, form alliances/unions, declare wars, and
react to random events. Game state lives in **Firestore** (Firebase Admin SDK).

## Layout

- `main.py` — entry point: starts the Flask dashboard thread + the Discord bot
- `bot/` — game logic (`civilization.py`, `database.py`, `events.py`,
  `config.py` balance parameters, `map_render.py` Pillow map renderer)
- `bot/commands/` — command cogs (economy, military, diplomacy, territory,
  map, store, hyperitems, industrial, unions, countryballs, admin, …)
- `web/` — Flask dashboard (`/`, `/map.png`, `/api/*`, `/<country-slug>`)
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
| `FIREBASE_SERVICE_ACCOUNT_JSON` | one of the three | Raw service-account JSON (best for hosted deploys) |
| `FIREBASE_SERVICE_ACCOUNT_PATH` | one of the three | Path to a service-account JSON file |
| `GOOGLE_APPLICATION_CREDENTIALS` | one of the three | Standard GCP credentials path |
| `PORT` | no (5000) | Dashboard port |
| `FLASK_SECRET_KEY` | recommended | Stable Flask secret; random per-process key if unset |
| `DATABASE_PATH` | no (`warbot.db`) | Legacy local path kept for compatibility |
| `MAP_CACHE_TTL` | no (15) | Seconds to cache the dashboard map PNG |
| `BULK_CACHE_TTL` | no (12) | Seconds to cache bulk civ/territory reads |
| `STATS_CACHE_TTL` | no (30) | Seconds to cache dashboard stats |
| `AUTO_SYNC_COMMANDS` / `TEST_GUILD_ID` | no | Sync slash commands at startup |
| `WEBSITE_URL`, `ADMIN_ALLOWED_IDS` | no | Dashboard link / extra-economy admins |
| `GROQ_API_KEY`, `OPENROUTER`, `OPENAI_API_KEY` | no | Optional AI-flavoured commands |

Note: the bot needs the **message content** and **server members** privileged
intents enabled in the Discord Developer Portal.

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
`data/map_polygons.json`, with per-civilization/union colours and darker
shading for rebel-held provinces.

## Daily quests & buttons

- `.quests` — today's 3 daily quests (deterministic per player/day,
  progress counted automatically from completed commands), with a
  **Claim rewards** button when any are complete
- `.questclaim` — claim completed quest rewards (same as the button);
  first claim each day pays a streak bonus (50 gold × streak, cap 350)
- `.warhelp` — category select menu; `.map` — Refresh button;
  `.reset` — confirm/cancel buttons instead of typing
- `.store` — item select + Buy button (or `.store <item>`)
- Trade/alliance proposals carry **Accept/Decline buttons** for the
  recipient (`.accepttrade` etc. still work)
- `.status` — profile with title + Map/Quests/Achievements/
  Leaderboard buttons; `.leaderboard` — top civs by power, paginated
- `.achievements` — 20 achievements across territory/economy/military/
  diplomacy/quests, one-time gold rewards, titles (Founder → Emperor)
  shown on `.status` and the dashboard country page. Unlocks are
  checked automatically (throttled) and announced in-channel
- Slash versions: `/map`, `/quests`, `/questclaim`, `/warhelp`,
  `/status`, `/overview`, `/leaderboard`, `/achievements`
  (sync behaviour unchanged — see `AUTO_SYNC_COMMANDS`)

Quest state lives in the `daily_quests` / `daily_quest_profiles`
Firestore collections (new docs only — no migration for existing civs).
Achievements live in the `achievements` collection, same deal.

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

## Tests

No Firebase/Discord credentials needed (fake Firestore in
`tests/conftest.py`):

```bash
python3 -m venv .venv-dev
.venv-dev/bin/pip install -r requirements-dev.txt
.venv-dev/bin/python -m pytest tests -q
```
