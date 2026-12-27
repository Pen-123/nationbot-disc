#!/usr/bin/env python3
"""Copy ALL NationBot documents from one Turso DB to another.

Built for moving regions (e.g. ap-south-1 Mumbai -> EU near the
X Systems AWS EU host, where one trip drops from 400-1000ms to
<50ms).  See docs/TURSO_REGION_MOVE.md for the full sequence.

Usage (tokens via env only, never printed, never argv):

    OLD_TURSO_DATABASE_URL=libsql://old-....turso.io \
    OLD_TURSO_AUTH_TOKEN=... \
    NEW_TURSO_DATABASE_URL=libsql://new-....turso.io \
    NEW_TURSO_AUTH_TOKEN=... \
    python tools/copy_turso_db.py [--dry-run]

STOP THE BOT FIRST: copying a live DB can miss write-behind dirty
docs still in the bot's cache (<=~2s) and races new writes.

Copies the shim's single ``documents(collection, id, data)`` table
verbatim in batched transactions, then verifies per-collection
counts on both sides.  Idempotent: re-running upserts the same rows.
"""
from __future__ import annotations

import argparse
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bot.turso_shim import TursoFirestoreClient, _SCHEMA, _UPSERT  # noqa: E402

BATCH_SIZE = 200


def _host(client):
    transport = getattr(client, "_transport", None)
    return getattr(transport, "host", None) or getattr(
        client, "path", "?") or "?"


def read_all(client):
    """[(collection, id, data_text)] from a shim client (1 scan)."""
    client._ensure_schema()
    return client._transport.execute(
        "SELECT collection, id, data FROM documents "
        "ORDER BY collection, id")


def counts_by_collection(rows):
    return Counter(collection for collection, _id, _data in rows)


def copy_documents(old_client, new_client, dry_run=False,
                   batch_size=BATCH_SIZE, log=print):
    """Copy every document old -> new; verify counts.  Returns report
    dict.  Raises RuntimeError if post-copy counts differ."""
    rows = read_all(old_client)
    old_counts = counts_by_collection(rows)
    log(f"Old DB ({_host(old_client)}): {len(rows)} docs in "
        f"{len(old_counts)} collections")
    for collection in sorted(old_counts):
        log(f"  {collection}: {old_counts[collection]}")
    if dry_run:
        log(f"DRY RUN: would copy {len(rows)} docs to "
            f"{_host(new_client)}; nothing written.")
        return {"dry_run": True, "docs": len(rows),
                "collections": dict(old_counts), "verified": False}

    new_client._ensure_schema()
    written = 0
    for start in range(0, len(rows), batch_size):
        chunk = rows[start:start + batch_size]
        statements = [(_UPSERT, (c, i, d)) for c, i, d in chunk]
        if len(statements) == 1:
            new_client._transport.execute(*statements[0])
        else:
            new_client._transport.execute_txn(statements)
        written += len(chunk)
        log(f"  copied {written}/{len(rows)}")

    new_rows = read_all(new_client)
    new_counts = counts_by_collection(new_rows)
    # New DB may legitimately hold extra docs only if it wasn't empty;
    # every old collection must match exactly for a clean move.
    mismatches = {
        c: (old_counts[c], new_counts.get(c, 0))
        for c in old_counts if new_counts.get(c, 0) != old_counts[c]}
    if mismatches:
        raise RuntimeError(
            f"count mismatch after copy (old, new): {mismatches}")
    log(f"Verified: {len(new_rows)} docs in new DB "
        f"({_host(new_client)}), per-collection counts match.")
    return {"dry_run": False, "docs": written,
            "collections": dict(old_counts), "verified": True}


def _client_from_env(prefix, env):
    url = (env.get(f"{prefix}_TURSO_DATABASE_URL") or "").strip()
    token = (env.get(f"{prefix}_TURSO_AUTH_TOKEN") or "").strip()
    if not url or not token:
        raise SystemExit(
            f"Set {prefix}_TURSO_DATABASE_URL and "
            f"{prefix}_TURSO_AUTH_TOKEN in the environment "
            f"(values are never printed).")
    # Synchronous client: a copy tool must not write-behind.
    return TursoFirestoreClient(url, token, write_behind=False)


def main(argv=None, env=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true",
                        help="count old docs, write nothing")
    args = parser.parse_args(argv)
    env = os.environ if env is None else env
    old_client = _client_from_env("OLD", env)
    new_client = _client_from_env("NEW", env)
    if _host(old_client) == _host(new_client):
        raise SystemExit("OLD and NEW database hosts are identical; "
                         "refusing to copy a DB onto itself.")
    print("Reminder: the bot must be STOPPED while copying.")
    report = copy_documents(old_client, new_client,
                            dry_run=args.dry_run)
    print(f"Done: {report['docs']} docs, "
          f"verified={report['verified']}, dry_run={report['dry_run']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
