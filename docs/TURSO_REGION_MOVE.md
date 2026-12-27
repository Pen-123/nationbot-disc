# Moving the Turso database to the EU (near the X Systems host)

Live `.dbping` on 2026-12-27: host is **AWS EU (X Systems node 2)**,
database is `nationbot-pen-123.aws-ap-south-1.turso.io` (**Mumbai**).
One DB trip = **400–1000 ms**. Write-behind + prewarm mask that for
commands, but the real fix is putting the database next to the host:
expect **<50 ms** per trip afterwards.

Total time: ~10 minutes, most of it waiting for deploys. The old
database stays untouched as your backup until you delete it.

## 1. Create the EU database

1. [turso.tech](https://turso.tech) → your group → **Create database**.
2. Name it e.g. `nationbot-eu`.
3. Region: pick the EU region Turso offers closest to the X Systems
   node — **eu-central-1 (Frankfurt)** or **eu-west-1 (Ireland)**,
   whichever is available/closer. (If X Systems tells you the node's
   AWS region, match it exactly.)
4. On the new database page, copy its **database URL**
   (`libsql://nationbot-eu-....turso.io`) and **create an auth token**.
   The token is a password to the whole game DB — never paste it in
   Discord/chat/GitHub.

## 2. Stop the bot

Stop/suspend the NationBot service on X Systems and wait for it to
fully stop. This matters: the bot caches writes and flushes every
~2s (write-behind), so copying while it runs can miss the last
seconds of writes and race new ones. A graceful stop flushes first.

## 3. Copy the data

On any machine with this repo (your PC or the host shell), with the
four values in the environment — never as command arguments:

```bash
OLD_TURSO_DATABASE_URL=libsql://nationbot-pen-123.aws-ap-south-1.turso.io \
OLD_TURSO_AUTH_TOKEN=<old token> \
NEW_TURSO_DATABASE_URL=libsql://nationbot-eu-....turso.io \
NEW_TURSO_AUTH_TOKEN=<new token> \
python tools/copy_turso_db.py --dry-run   # counts only, writes nothing
```

Check the per-collection counts look sane, then run it for real
(same command without `--dry-run`). It copies in batches and
verifies per-collection counts on both sides; it refuses to run if
old and new hosts are identical, and never prints tokens.

## 4. Swap the env vars on X Systems

In the NationBot service environment on X Systems, replace:

- `TURSO_DATABASE_URL` → the new EU database URL
- `TURSO_AUTH_TOKEN` → the new EU token

Leave `DATABASE_BACKEND=turso`, start command `python main.py`, and
make sure **exactly one instance** runs (the write-behind cache
assumes a single bot; `.dbping` warns if a second instance is seen).

## 5. Redeploy and verify

1. Redeploy/restart the service.
2. Logs should show `DB prewarm: N docs ... (1 trip)` and
   `DB startup: backend=turso host=...eu... first_trip=<50ms`.
3. In Discord: `.dbping` → 1-trip latency **<50 ms**, prewarm done,
   pending dirty near 0. Then `.status`, `.bots`, `.gather` — should
   feel instant.
4. Play a few minutes; check `.warpreview` picker still lists wars.

## 6. Keep the old DB as backup

Do **not** delete the Mumbai database yet. Keep it until the EU one
has run cleanly for a few days. If anything looks wrong, rollback is
just swapping the two env vars back to the old URL/token and
redeploying (data written to EU after the swap would be lost on
rollback, so decide quickly if you must).

## Notes

- `tools/migrate_firestore_to_turso.py` is Firestore→Turso only; use
  `tools/copy_turso_db.py` for Turso→Turso region moves.
- Emergency switches: `NATIONBOT_WRITE_BEHIND=0` (synchronous
  writes), `NATIONBOT_PREWARM=0`, `NATIONBOT_DOC_CACHE=0`.
- A hard crash loses at most ~2s of writes (write-behind window);
  graceful stops flush everything.
