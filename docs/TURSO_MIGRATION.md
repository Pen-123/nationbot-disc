# Moving NationBot from Firestore to Turso

Firestore's free tier allows 50,000 document reads per day, and NationBot
blew through it. This guide moves the game data to
[Turso](https://turso.tech) (hosted SQLite/libSQL), whose free tier is far
bigger for this bot: **500M rows read/month, 10M rows written/month, 5 GB
storage** at the time of writing.

**The one thing to remember: merging/deploying this change does nothing by
itself.** The bot keeps using Firestore exactly as before until you set
`DATABASE_BACKEND=turso` (plus the two Turso variables) in Render. You can
merge first and migrate whenever you're ready.

Do the steps in order. The whole thing takes maybe 20 minutes, most of it
waiting for the Firestore quota to reset.

---

## 1. Create the Turso database (any time, ~5 minutes)

1. Go to [turso.tech](https://turso.tech) and sign up (GitHub login works).
2. Create a new database. Name it something like `nationbot`. Pick a region
   near Dubai/your Render region if offered.
3. On the database page, find:
   - the **database URL** — it looks like `libsql://nationbot-....turso.io`
   - **Create token** / auth token button — generate a token and copy it.

Keep both somewhere private (a password manager, or straight into Render in
step 5). **The auth token is a password to your whole game database.** Never
paste it into Discord/chat, never commit it to GitHub, never put it in code.
If it ever leaks, delete/regenerate the token in Turso — the old one stops
working.

> Prefer the CLI? `turso db create nationbot`, then
> `turso db show nationbot --url` and `turso db tokens create nationbot`.
> The website is fine too.

## 2. Wait for the Firestore quota reset, then PAUSE Render

Exporting your data out of Firestore costs **1 read per document**, and the
free quota is 50,000 reads/day. If the quota is already blown, the export
will fail partway. The quota resets at **midnight Pacific time, which is
about noon in Dubai** (11:00 during US daylight saving, noon otherwise —
roughly midday either way).

So, on migration day:

1. Wait until after ~noon Dubai time so the quota is fresh.
2. **Pause the Render service first** (Render dashboard → your service →
   Settings → Suspend, or the pause/suspend button). This matters: if the
   bot is running, its loops and dashboard will spend the fresh 50k reads
   before your export gets them, and you'll have to wait another day.
3. While it's paused, players can't use the bot — that's expected, and it's
   why you do the export + import + switch in one sitting.

## 3. Run the migration script

You need two sets of credentials in the environment where you run it:

- Firebase: one of `FIREBASE_SERVICE_ACCOUNT_JSON`,
  `FIREBASE_SERVICE_ACCOUNT_PATH`, or `GOOGLE_APPLICATION_CREDENTIALS`
  (the same values Render already has — copy them from Render's
  Environment tab).
- Turso: `TURSO_DATABASE_URL` and `TURSO_AUTH_TOKEN` from step 1.

### Option A: on your own computer (recommended)

```bash
git clone <your nationbot repo>   # or cd into your existing clone
cd nationbot-disc
pip install -r requirements.txt

export FIREBASE_SERVICE_ACCOUNT_PATH=/path/to/service-account.json
export TURSO_DATABASE_URL='libsql://nationbot-....turso.io'
export TURSO_AUTH_TOKEN='<your token>'

python3 tools/migrate_firestore_to_turso.py --yes --target turso
```

(On Windows PowerShell, use `$env:TURSO_DATABASE_URL = '...'` instead of
`export`.)

### Option B: in the Render shell

Render dashboard → your service → **Shell** tab. The Firebase variables are
already set there; you only need to add the Turso ones for the session:

```bash
export TURSO_DATABASE_URL='libsql://nationbot-....turso.io'
export TURSO_AUTH_TOKEN='<your token>'
python3 tools/migrate_firestore_to_turso.py --yes --target turso
```

Note: the backup file (next paragraph) then lives on Render's disk, which
disappears on redeploy. Download it if you can, or prefer Option A so the
backup stays on your computer.

### What the script does

1. Prints a big warning listing the collections it will read, and refuses
   to run without `--yes` (because the export spends read quota — even
   `--dry-run` reads Firestore to count, so don't use it as a free peek).
2. Exports every collection the bot uses (civilizations, territories,
   alliances, wars, market/auction listings, quests, achievements, … —
   41 collections, plus each civilization's `cooldowns`/`cards`
   subcollections) into a timestamped JSON backup like
   `nationbot_firestore_backup_20261227_080000.json`.
3. Imports every document into Turso, printing progress per collection.
4. Verifies: re-reads Turso and compares counts per collection. It exits
   with an error if anything doesn't match — **don't switch the bot over
   unless it ends with "Verified: … all counts match."**

**Keep the backup JSON file somewhere safe** (your computer + maybe a
second copy). It contains the entire game state. Don't commit it to GitHub
or share it — treat it like a database dump, because it is one.

Useful variations:

```bash
# Only make the backup, import later (importing needs no Firestore quota):
python3 tools/migrate_firestore_to_turso.py --backup-only --yes
python3 tools/migrate_firestore_to_turso.py \
    --import-only nationbot_firestore_backup_20261227_080000.json --target turso

# Rehearse the whole thing into a local SQLite file first:
python3 tools/migrate_firestore_to_turso.py --yes --target sqlite:/tmp/nationbot.db
```

Re-running the import is safe: documents are upserted under their original
IDs, so a second run overwrites with identical data. But import into a
**fresh, empty** Turso database — if the target already has extra
documents, verification will (correctly) report a mismatch.

## 4. Point the bot at Turso (Render environment variables)

Render dashboard → your service → **Environment** → add:

| Variable | Value |
| --- | --- |
| `DATABASE_BACKEND` | `turso` |
| `TURSO_DATABASE_URL` | `libsql://nationbot-....turso.io` (from step 1) |
| `TURSO_AUTH_TOKEN` | your token (from step 1) |

Leave the Firebase variables in place — they're harmless, and rollback
(step 6) is easier with them still there.

## 5. Unpause and verify

1. Unpause/resume the Render service and let it redeploy/boot.
2. Check the **Render logs**: startup should say the Turso backend is in
   use (look for a line mentioning `turso`), not Firestore.
3. In Discord, sanity-check the basics:
   - `.status` — your civilization, resources and titles are all there
   - `.map` — the world map renders with everyone's territory
   - `.market` and `.auction` — listings survived
   - `.quests`, `.achievements`, `.leaderboard` — progress intact
4. Open the **web dashboard** and confirm it loads with real data.
5. Make one small change (e.g. `.daily` or buy something cheap), then
   restart/redeploy the service once and confirm the change is still
   there — that proves writes are landing in Turso, not memory.

If all of that works, you're done. Firestore is no longer being read, so
the quota problem is gone.

## 6. Rollback (if anything looks wrong)

Rollback is just flipping the switch back — the migration **never writes
to Firestore**, so your Firestore data is exactly as it was when you
paused Render:

1. In Render → Environment, delete `DATABASE_BACKEND` (or set it to
   `firestore`).
2. Redeploy/unpause.

The bot is back on Firestore with the pre-migration data. Note the flip
side: anything players did *while on Turso* won't be in Firestore, so roll
back quickly if you're going to, and tell players first. (Your backup JSON
also lets you re-import into a fresh Turso database later with
`--import-only`, no Firestore reads needed.)

## Risks and fine print

- **Token secrecy.** `TURSO_AUTH_TOKEN` = full access to the game database.
  Only in Render's env vars and your own shell. Never in chat, Discord,
  GitHub, screenshots, or the backup file. Regenerate it in Turso if it
  leaks.
- **Free-tier limits.** Turso's free tier (500M rows read / 10M written /
  5 GB per month at writing) is ~300× Firestore's read allowance for this
  bot, but it is still a cap: if you somehow blow through it, Turso blocks
  further usage until the next month (or an upgrade) rather than sending
  a surprise bill on the free plan. Check usage occasionally in the Turso
  dashboard.
- **The backup file is the crown jewels.** It has every player's data.
  Keep it private and keep a copy — it's also your only offline copy if
  both databases ever have a bad day.
- **One-way door, soft version.** Firestore and Turso don't sync. Whichever
  backend is live is the truth; the other is a snapshot from migration
  day. Don't flip back and forth expecting data to follow.
- **Timestamps.** The game stores times as ISO strings; any real Firestore
  timestamp values are exported tagged (`{"__datetime__": ...}`) and
  imported back as ISO strings, matching how the bot already reads them.
