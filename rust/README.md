# nationbot-rs — NationBot Rust engine 🧱

The Rust engine behind per-server Rust mode (`/rust` / `/py`): the
Python bot stays the Discord gateway and routes supported prefix
commands to this binary (`--exec` JSON protocol) when a guild enables
Rust mode. It also runs standalone as a poise/serenity bot with the
same commands. **Not a full rewrite**: Python remains the real bot;
this covers the routed command set below against the shared database.

## Routed commands (exact parity list)

Exactly these 12 names route to Rust (mirrors `bot/engine.py`
`SUPPORTED_COMMANDS`); everything else runs Python as normal:

`status` · `gather` · `leaderboard` · `lb` · `map` · `attack` ·
`start` · `daily` · `census` · `tax` · `overview` · `conquer`

For scale: the Python bot lists **216 commands in `.warhelp`**
(HELP_CATEGORIES) and has **~196 top-level commands** — so Rust covers
12 routed names (11 distinct commands; `lb` is an alias) out of that
total. Each routed command is a real implementation against the DB
(prefix + slash in standalone mode, `--exec` JSON in routed mode),
with Python's numbers/formulas/cooldowns:

| Command | Parity notes |
|---|---|
| `.status` | Power = Python `power_from_civ` exactly, incl. wonder happiness/power buffs + prestige (+1%/pt, cap +25) |
| `.gather` | 60s cooldown, 60%/resource, base 5–20 × employment/territory/tech, cap, then luck (>1 only) → wonder gather% → prestige%, Python's order; cooldown+credit in one transaction |
| `.leaderboard` / `.lb` | Top 10 by buffed power; one bulk prestige read |
| `.map` | Territory ownership summary (text; PNG rendering is a TODO) |
| `.attack @user` | Simplified battle: buffed power × 0.85–1.15 luck, winner loots 5% gold (cap 2,500), loser −10% soldiers, 120s cooldown, one transaction. Full Python war system (territory capture, war score, reports) not ported |
| `.start <name>` | Exact `create_civilization` doc shape + founding bonus event + ink/pen name bonuses + 5% hyper item + Anti-Nuke Shield + starting card selection (`cards/1`, 5 sampled from CARD_POOL); exists/missing-name are game errors |
| `.daily` / `.daily claim` | Bare = 7-day calendar preview (no write); claim = `bot/daily.py` transaction: 100/125/150/175/200/250/350 cycle, UTC day, streak/best in `daily_streaks`, idempotent same-day, no-civ consumes nothing |
| `.census` | Resources + population/employment/happiness/hunger snapshot |
| `.tax` | Python formula exactly: citizens×(1+tech·0.25) × happiness × employment × territory, wonder tax% before the 150,000 hard cap, ideology multiplier after it, happiness cost tiers, riot/population/soldier-loss rolls, 5-min cooldown, one transaction |
| `.overview` | Python behavior: `{WEBSITE_URL}/{slug}` country-page link (same slug rule), plus world-stats fields (civ count, territories claimed/total, top civ, gold/citizen/soldier totals). Python's 15s in-memory discord.py cooldown isn't replicated in exec mode; missing WEBSITE_URL still returns stats instead of Python's error |
| `.conquer <territory>` | Python has no `.conquer`; this is `.expand` mechanics: 171-province table generated from `territory.py` (same name matching: exact case-insensitive, then substring), area-scaled resource+soldier costs, +5%/owned province, navy/airforce reductions, overseas-needs-navy, 25% repel (30% costs lost), land += area, ownership + `territory_history` in one transaction. Deviation: already-owned is a clean game error *before* charging (Python expand charges, then fails to claim) |

Wonder buffs (`bot/wonders.py`: gather/tax/happiness/power/quest %)
and prestige (`bot/prestige.py`) apply in power, gather and tax.
Unknown civ fields are preserved verbatim on every write-back.

Not ported (still Python): everything else — economy suite beyond
gather/tax, market/auction escrow, wonders/prestige *commands*
(buffs only), espionage, events, seasons, quests, achievements,
tutorial, tech tree, unions/diplomacy, cards, industrial,
ExtraEconomy, admin, dashboard, map PNG, buttons/menus, background
loops, civil-war/testing-mode hooks in gather/tax.

## Database: shared schema, SQLite or Turso remote

Storage is exactly the Turso PR #2 schema, so both engines share one
database during the gradual migration:

```sql
CREATE TABLE documents (collection TEXT NOT NULL, id TEXT NOT NULL,
                        data TEXT NOT NULL, PRIMARY KEY (collection, id))
```

`data` is the same JSON document Python uses; subcollections are
path-encoded (`civilizations/{uid}/cooldowns`). Game code runs over a
`Store` enum with two backends:

- **Local SQLite** (rusqlite, bundled): `SQLITE_DATABASE_PATH` or
  `DATABASE_PATH` pointing at the shared file.
- **Turso remote** (Hrana HTTP, ureq+rustls, ~10s timeouts):
  `TURSO_DATABASE_URL` + `TURSO_AUTH_TOKEN`. Mirrors the Python shim's
  `_TursoTransport` exactly: `POST {base}/v2/pipeline`, Bearer token,
  typed args (omitted when empty, numbers as strings), one-shot
  `[execute, close]`, session `baton`/`base_url` threading for
  `BEGIN IMMEDIATE` … `COMMIT`/`ROLLBACK` + `close` transactions,
  read-your-writes, rollback+close attempted on any transaction
  error. URL normalization matches the shim (`libsql://`, `turso://`,
  `ws(s)://` → `https://`, bare host → `https://`, trailing
  `/v2/pipeline` stripped). Schema is ensured on open
  (`CREATE TABLE IF NOT EXISTS`).

Selection: **both** Turso vars set → Turso; exactly one set → infra
error (never a silent SQLite fallback — the databases would diverge);
else SQLite path; else infra error. Exec mode has no default file;
standalone bot mode defaults to `nationbot.db`. When Turso happens
for the Python bot, Rust mode works against the same remote database
with no code change — just the two env vars.

⚠️ **Live Turso is unverified** (no Turso account yet). The transport
is covered by mock-HTTP-server tests (pipeline URL/path, Authorization
header, typed-args shape, baton threading across
BEGIN…COMMIT, close sent, error entry → infra error, rollback on
closure error, URL normalization) and a fake-transport exec test.
First live run should be `.status` in a test guild.

## `--exec` protocol (per-server Rust mode)

```bash
SQLITE_DATABASE_PATH=/path/shared.db \
  ./nationbot-rs --exec status --user-id 111 --guild-id 555
./nationbot-rs --exec attack --user-id 111 --target-id 222
./nationbot-rs --exec start --user-id 111 \
  --args-json '["Ink Empire"]' --username pen --display-name Pen
./nationbot-rs --exec daily --user-id 111 --args-json '["claim"]'
./nationbot-rs --exec conquer --user-id 111 --args-json '["France"]'
# Turso instead of SQLite:
TURSO_DATABASE_URL=libsql://<db>.turso.io TURSO_AUTH_TOKEN=... \
  ./nationbot-rs --exec status --user-id 111
```

`--args-json` is a JSON array of strings: start/conquer get the raw
remainder as one string (multiword names), daily gets `["claim"]` or
`[]`. `--username`/`--display-name` carry the author's Discord
identity for `.start` (stored like Python).

Exactly one JSON object on stdout:
`{ok, title, description, fields[{name,value,inline}], error_kind,
fallback_safe}`. Exit 0 for game outcomes (cooldown/no-civ/already
owned are `ok=false`, `error_kind="game_*"`, `fallback_safe=false` —
Python must not re-run). Nonzero only for infra errors
(`error_kind="infra_*"`, `fallback_safe=true` — nothing written,
Python may fall back): bad args, unsupported command, no/partial DB
config, DB open failure, execution failure after rollback. There is
no `turso_not_implemented` anymore.

## Build / run / test

```bash
cd rust
cargo test                 # 35 tests: unit + integration + mock-Turso
cargo build                # debug binary: target/debug/nationbot-rs
cargo build --release      # stripped release binary
./target/debug/nationbot-rs --selftest   # seeded demo, no Discord
./target/debug/nationbot-rs --bench      # local micro-benchmarks
DISCORD_TOKEN=... ./target/debug/nationbot-rs   # standalone bot
```

Env: `DISCORD_TOKEN` (bot mode), `TURSO_DATABASE_URL` +
`TURSO_AUTH_TOKEN`, `SQLITE_DATABASE_PATH` / `DATABASE_PATH`,
`WEBSITE_URL` (`.overview` links). Stack: poise 0.6 + serenity,
tokio, serde/serde_json, rusqlite (bundled), ureq (rustls), rand.
`Cargo.lock` is committed.

## Remaining gaps / Render remainder

- **Render binary build**: the Python service still needs a build
  step that compiles this crate and sets `RUST_BOT_BINARY` to the
  binary (Docker/multi-build or a prebuilt artifact). Until then
  `/rust` stores the toggle and commands fall back safely to Python.
  Compile time on a small Render instance is the risk to measure;
  a cached/prebuilt binary avoids it.
- Live Turso verification (above) once an account exists.
- Map PNG rendering, full war system, and the ~204 unrouted Python
  commands (port order: economy suite → market/auction escrow →
  war depth → meta systems → dashboard last).
