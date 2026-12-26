# nationbot-rs — NationBot Rust prototype 🧱

Proof of concept for a possible future Rust migration. **Not a full
rewrite and not production**: the Python bot (214 commands) stays the
real bot. This prototype proves the core loop — typed models, the shared
database schema, transactional economy ops, prefix+slash commands — in
Rust, and measures it.

## What's implemented (real, against the DB)

| Command | Notes |
|---|---|
| `.status` / `/status` | Own civ summary + power (Python `power_from_civ` formula, minus wonder/prestige buffs) |
| `.gather` / `/gather` | Same numbers as Python: 60s cooldown, 60% chance/resource, base 5–20 × employment/territory/tech multipliers, cap. Cooldown + credit in one `BEGIN IMMEDIATE` transaction |
| `.leaderboard` / `.lb` | Top 10 by power |
| `.map` / `/map` | Territory ownership summary (text). PNG rendering from `data/map_polygons.json` is a TODO |
| `.attack @user` | Simplified battle: power × 0.85–1.15 luck roll, winner loots 5% gold (cap 2,500), loser −10% soldiers, 120s cooldown, one transaction over both civs |

Plus `--selftest` (seeded demo, no Discord) and `--bench` (local
micro-benchmarks).

## What's missing (parity gap)

~209 of 214 Python commands: `.start`/onboarding, economy suite
(work/farm/mine/tax/...), market + auction escrow, wonders, espionage,
events, seasons, quests, achievements, tutorial, prestige, tech tree,
unions/alliances/diplomacy, cards, industrial, ExtraEconomy, admin,
dashboard website, map PNG, buttons/menus, background loops, wonder/
prestige/luck modifiers in gather + power. Porting order if this ever
goes real: (1) `.start` + economy, (2) market/auction (escrow =
transactions, Rust shines), (3) war depth, (4) meta systems
(quests/achievements/seasons), (5) dashboard (axum) last.

## Database: same schema as the Turso migration

Storage is exactly the Turso PR #2 schema, so both bots can share one
database during a gradual migration:

```sql
CREATE TABLE documents (collection TEXT NOT NULL, id TEXT NOT NULL,
                        data TEXT NOT NULL, PRIMARY KEY (collection, id))
```

`data` is the same JSON document Python/Firestore uses; subcollections
are path-encoded (`civilizations/{uid}/cooldowns`). Unknown fields are
preserved verbatim on write-back (flattened `extra` maps), so Rust
read-modify-write never drops Python-owned fields (wonders, cards...).
Cooldown documents written by Python (ISO `last_used_at`) are honoured.

- **Local SQLite**: implemented + tested (rusqlite, bundled).
- **Turso remote**: NOT implemented yet. `TURSO_DATABASE_URL` /
  `TURSO_AUTH_TOKEN` are detected and reported at startup. The
  `DocumentStore` trait in `src/db.rs` is the swap boundary — a libsql
  remote store only needs `get/put/delete/all` + transactions. It was
  left out of the prototype to keep compile time/API risk bounded;
  it is the first task if the migration proceeds.

## Build / run / test

```bash
cd rust
cargo test                 # 19 tests, in-memory DB
cargo build --release      # binary: target/release/nationbot-rs
./target/release/nationbot-rs --selftest   # demo without Discord
./target/release/nationbot-rs --bench      # local micro-benchmarks
DISCORD_TOKEN=... DATABASE_PATH=nationbot.db ./target/release/nationbot-rs
```

Env: `DISCORD_TOKEN` (required to connect; never commit it),
`DATABASE_PATH` (default `nationbot.db`),
`TURSO_DATABASE_URL` / `TURSO_AUTH_TOKEN` (detected, TODO above).
Without a token the binary exits with a clear message, it does not crash.

Stack: poise 0.6 + serenity (prefix `.` + slash hybrid), tokio,
serde/serde_json, rusqlite (bundled SQLite), rand. `Cargo.lock` is
committed.

## `--exec` protocol (per-server Rust mode)

The Python bot is the gateway; server admins toggle Rust mode with
`/rust` / `/py`. In Rust mode, supported prefix commands route here:

```bash
SQLITE_DATABASE_PATH=/path/shared.db \
  ./nationbot-rs --exec status --user-id 111 --guild-id 555
./nationbot-rs --exec attack --user-id 111 --target-id 222
```

Exactly one JSON object on stdout:
`{ok, title, description, fields[{name,value,inline}], error_kind,
fallback_safe}`. Exit 0 for game outcomes (cooldown/no-civ are
`ok=false`, `error_kind="game_*"`, `fallback_safe=false` — Python
must not re-run). Nonzero only for infra errors
(`error_kind="infra_*"`, `fallback_safe=true` — nothing written,
Python may fall back). Supported: `status`, `gather`,
`leaderboard`/`lb`, `map`, `attack`. DB env:
`SQLITE_DATABASE_PATH` or `DATABASE_PATH`; Turso-only config returns
`infra_turso_not_implemented` until the remote store lands.


## Honest findings from prototyping

Pros:
- Type safety caught real bugs at compile time (e.g. `ThreadRng` not
  `Send` across `.await` — the class of bug Python only finds live).
- Single stripped binary, no interpreter/venv on the host; startup is
  instant and RAM footprint is a few MB class vs Python+discord.py.
- Transactions + typed models make double-spend structurally hard.
- Local ops are fast (see `--bench`); the real bottleneck remains
  Discord/network/DB round-trips, same as Python.

Cons:
- Compile times are minutes, not seconds; iteration is slower.
- Every Python dynamic-dict convenience becomes explicit types —
  214 commands is weeks of porting, with balance-parity risk per command.
- serenity/poise API churn + fewer examples than discord.py.
- Nothing here fixes quota/hosting by itself: Turso migration (PR #2)
  is the actual unlock, and it works for the Python bot today.

Verdict baked into this branch: prototype proves Rust is viable and
fast; migrate command-group by command-group against the shared Turso
schema only if/when Python actually becomes the bottleneck.
