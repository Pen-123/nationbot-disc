#!/usr/bin/env python3
"""Migrate NationBot data from Firestore to Turso (or a local SQLite file).

Default mode is the full pipeline: export Firestore -> timestamped JSON
backup -> import into the target -> verify counts.  Nothing here ever
writes to Firestore; the source is only read.

    # Full migration to Turso (env: TURSO_DATABASE_URL, TURSO_AUTH_TOKEN)
    python3 tools/migrate_firestore_to_turso.py --yes

    # Just make the backup file (still reads Firestore!)
    python3 tools/migrate_firestore_to_turso.py --backup-only --yes

    # Import an existing backup (no Firestore reads at all)
    python3 tools/migrate_firestore_to_turso.py --import-only backup.json

    # Rehearse locally into SQLite, no Turso account needed
    python3 tools/migrate_firestore_to_turso.py --yes --target sqlite:/tmp/nationbot.db

WARNING -- READ QUOTA: exporting costs 1 Firestore read per document
(plus 1 read per empty collection queried).  The free tier allows
50,000 reads/day and resets at midnight Pacific.  The document count is
unknown until the export actually reads them (a count query costs reads
too), so this script refuses to export without an explicit --yes, and
prints the collections it plans to read first.  Even --dry-run reads
Firestore to count documents.  Pause the Render service before exporting
so the bot's loops do not eat the fresh quota first.

Backup format (JSON)::

    {
      "exported_at": "2026-12-27T08:00:00+00:00",
      "source": "firestore",
      "collections": {"civilizations": {"<doc_id>": {...}}, ...},
      "counts": {"civilizations": 123, ...}
    }

Subcollections (``civilizations/{id}/cooldowns`` and ``.../cards``) are
stored under their full path as the collection key, e.g.
``"civilizations/123456/cooldowns"``.  Finding them means streaming every
parent civilization document and querying each subcollection, which costs
extra reads (at minimum one per subcollection query, even when empty);
pass --skip-subcollections to skip them (cooldown/card state is then lost).

Datetime values: Firestore timestamps are serialized in the backup as
``{"__datetime__": "<iso8601>"}`` and restored on import as plain ISO
strings.  NationBot already stores its times as ISO strings almost
everywhere, and the Turso/SQLite shim stores JSON, so an ISO string is
the faithful, portable representation.  Raw bytes are stored as
``{"__bytes_b64__": "..."}`` and restored as bytes.

The target client comes from ``bot.turso_shim``
(``SqliteFirestoreClient`` / ``TursoFirestoreClient`` /
``make_client_from_env``), imported lazily so ``--help`` works without
Firebase credentials or the shim installed.  Import is an upsert per
document (``set``), so re-running it is idempotent.

The pure helpers ``export_collections`` / ``import_backup`` /
``verify_counts`` accept any Firestore-like client (real Firestore, the
shim, or a fake in tests) with ``collection(name).stream()`` snapshots
exposing ``.id`` / ``.to_dict()`` and ``.document(id).set(data)``.
"""

import argparse
import base64
import json
import os
import sys
import tempfile
from datetime import date, datetime, timezone

# Every top-level collection referenced anywhere in bot/, web/ or main.py
# (audited by grepping collection("..."), *_COLLECTION constants, generic
# create/update/delete_document("...") calls, and the collection lists in
# Database.full_reset / backup_database).  "cards"/"cooldowns" appear both
# as civilizations/{id}/... subcollections AND in full_reset's top-level
# list, so they are exported both ways in case legacy top-level docs exist.
DEFAULT_COLLECTIONS = [
    "achievements",
    "active_managers",
    "airforce",
    "alliance_invitations",
    "alliance_proposals",
    "alliances",
    "annex_requests",
    "auction_sellers",
    "auctions",
    "borders",
    "cards",
    "ceasefires",
    "choice_events",
    "coalitions",
    "civilizations",
    "config",
    "cooldowns",
    "daily_quest_profiles",
    "daily_quests",
    "daily_streaks",
    "espionage",
    "events",
    "industrial_revolutions",
    "market_listings",
    "market_sellers",
    "messages",
    "military_tech",
    "navy",
    "peace_offers",
    "player_countryballs",
    "prestige",
    "season_results",
    "seasons",
    "territories",
    "territory_history",
    "trade_proposals",
    "trade_requests",
    "training",
    "tutorial_progress",
    "union_requests",
    "unions",
    "wars",
]

# parent collection -> subcollection names under each parent document
SUBCOLLECTIONS = {"civilizations": ["cooldowns", "cards"]}

BATCH_SIZE = 400


# --------------------------------------------------------------------------
# Value (de)serialization
# --------------------------------------------------------------------------

def serialize_value(value):
    """Make a Firestore value JSON-safe (see module docstring)."""
    if isinstance(value, datetime):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, date):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, (bytes, bytearray)):
        return {"__bytes_b64__": base64.b64encode(bytes(value)).decode("ascii")}
    if isinstance(value, dict):
        return {str(k): serialize_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [serialize_value(v) for v in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    # GeoPoint / DocumentReference / anything exotic: keep a readable
    # string rather than crashing the whole export halfway through.
    return {"__unsupported__": type(value).__name__, "value": str(value)}


def deserialize_value(value):
    """Inverse of serialize_value; datetimes become ISO strings."""
    if isinstance(value, dict):
        if set(value) == {"__datetime__"}:
            return value["__datetime__"]  # ISO string, see docstring
        if set(value) == {"__bytes_b64__"}:
            return base64.b64decode(value["__bytes_b64__"].encode("ascii"))
        if set(value) == {"__unsupported__", "value"}:
            return value["value"]
        return {k: deserialize_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [deserialize_value(v) for v in value]
    return value


# --------------------------------------------------------------------------
# Pure helpers (any Firestore-like client; fakes welcome)
# --------------------------------------------------------------------------

def _doc_ref(client, collection_path, doc_id):
    """Resolve 'a' or 'a/<parent_id>/b' + doc_id to a document reference."""
    parts = collection_path.split("/")
    ref = client.collection(parts[0])
    i = 1
    while i < len(parts):
        ref = ref.document(parts[i])
        if not hasattr(ref, "collection"):
            raise RuntimeError(
                "Target client does not support subcollections "
                f"(no .collection() on document ref for {collection_path!r}). "
                "Re-run with --skip-subcollections, or update bot/turso_shim.py."
            )
        ref = ref.collection(parts[i + 1])
        i += 2
    return ref.document(str(doc_id))


def _collection_ref(client, collection_path):
    parts = collection_path.split("/")
    ref = client.collection(parts[0])
    i = 1
    while i < len(parts):
        doc = ref.document(parts[i])
        if not hasattr(doc, "collection"):
            raise RuntimeError(
                "Target client does not support subcollections "
                f"(no .collection() on document ref for {collection_path!r})."
            )
        ref = doc.collection(parts[i + 1])
        i += 2
    return ref


def export_collections(client, collections, include_subcollections=True,
                       progress=None):
    """Read `collections` from `client` and return a backup dict.

    Returns {"exported_at", "source", "collections", "counts"} where
    collections maps name -> {doc_id: data}.  Subcollections of a listed
    parent (see SUBCOLLECTIONS) are included under their full path key
    unless include_subcollections is False.  `progress(name, count)` is
    called after each collection if given.
    """
    out = {}
    counts = {}
    for name in collections:
        docs = {}
        parent_ids = []
        for snap in client.collection(name).stream():
            data = snap.to_dict() or {}
            docs[str(snap.id)] = serialize_value(data)
            parent_ids.append(str(snap.id))
        out[name] = docs
        counts[name] = len(docs)
        if progress:
            progress(name, len(docs))
        if include_subcollections:
            for sub in SUBCOLLECTIONS.get(name, []):
                for parent_id in parent_ids:
                    path = f"{name}/{parent_id}/{sub}"
                    sub_docs = {}
                    ref = _collection_ref(client, path)
                    for snap in ref.stream():
                        sub_docs[str(snap.id)] = serialize_value(
                            snap.to_dict() or {})
                    if sub_docs:  # keep the backup lean; empties cost a read but store nothing
                        out[path] = sub_docs
                        counts[path] = len(sub_docs)
                        if progress:
                            progress(path, len(sub_docs))
    return {
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "source": "firestore",
        "collections": out,
        "counts": counts,
    }


def import_backup(client, backup, collections=None, progress=None):
    """Upsert every document in `backup` into `client`; return counts.

    Idempotent: documents are written with set() under their original IDs,
    so re-running overwrites with the same data.  Uses client.batch() in
    chunks when the client supports it.  `collections`, if given, limits
    the import to those collection names (subcollection paths under a
    listed parent are included).
    """
    wanted = None
    if collections is not None:
        wanted = set(collections)
    counts = {}
    batch = None
    pending = 0

    def flush():
        nonlocal batch, pending
        if batch is not None and pending:
            batch.commit()
        batch = None
        pending = 0

    use_batch = callable(getattr(client, "batch", None))
    for name, docs in backup.get("collections", {}).items():
        if wanted is not None and name not in wanted \
                and name.split("/")[0] not in wanted:
            continue
        n = 0
        for doc_id, data in docs.items():
            ref = _doc_ref(client, name, doc_id)
            payload = deserialize_value(data)
            if use_batch:
                if batch is None:
                    batch = client.batch()
                batch.set(ref, payload)
                pending += 1
                if pending >= BATCH_SIZE:
                    flush()
            else:
                ref.set(payload)
            n += 1
        flush()
        counts[name] = n
        if progress:
            progress(name, n)
    flush()
    return counts


def verify_counts(client, backup, collections=None):
    """Stream the target and compare per-collection counts with `backup`.

    Returns {name: {"expected": int, "actual": int, "ok": bool}}.
    Strict: extra pre-existing documents in the target also count as a
    mismatch -- migrate into a fresh database.
    """
    wanted = set(collections) if collections is not None else None
    result = {}
    for name, docs in backup.get("collections", {}).items():
        if wanted is not None and name not in wanted \
                and name.split("/")[0] not in wanted:
            continue
        actual = sum(1 for _ in _collection_ref(client, name).stream())
        expected = len(docs)
        result[name] = {"expected": expected, "actual": actual,
                        "ok": actual == expected}
    return result


# --------------------------------------------------------------------------
# Backup file I/O
# --------------------------------------------------------------------------

def write_backup_atomic(path, backup):
    """Write backup JSON via temp file + os.replace (no half-written files)."""
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".backup-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(backup, f, indent=2, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def load_backup(path):
    with open(path, encoding="utf-8") as f:
        backup = json.load(f)
    if not isinstance(backup, dict) or "collections" not in backup:
        raise ValueError(f"{path} is not a NationBot migration backup "
                         "(missing top-level 'collections').")
    return backup


def default_backup_filename():
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"nationbot_firestore_backup_{stamp}.json"


# --------------------------------------------------------------------------
# Clients (lazy imports: --help must work with nothing installed)
# --------------------------------------------------------------------------

def make_firestore_client():
    """Firestore client from the same env vars bot/database.py uses."""
    try:
        import firebase_admin
        from firebase_admin import credentials, firestore
    except ImportError:
        raise SystemExit(
            "ERROR: firebase_admin is not installed, so Firestore cannot be "
            "read. Install the bot deps (pip install -r requirements.txt) "
            "or use --import-only with an existing backup file.")

    try:
        firebase_admin.get_app()
        return firestore.client()
    except ValueError:
        pass

    cred = None
    raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON")
    if raw:
        try:
            cred = credentials.Certificate(json.loads(raw))
        except Exception:
            raise SystemExit("ERROR: FIREBASE_SERVICE_ACCOUNT_JSON is set "
                             "but is not valid service-account JSON.")
    if cred is None:
        for var in ("FIREBASE_SERVICE_ACCOUNT_PATH",
                    "GOOGLE_APPLICATION_CREDENTIALS"):
            path = os.environ.get(var)
            if path and os.path.isfile(path):
                cred = credentials.Certificate(path)
                break
            if path:
                raise SystemExit(f"ERROR: {var} points at a file that does "
                                 f"not exist: {path}")
    if cred is None:
        raise SystemExit(
            "ERROR: no Firebase credentials found. Set one of "
            "FIREBASE_SERVICE_ACCOUNT_JSON, FIREBASE_SERVICE_ACCOUNT_PATH "
            "or GOOGLE_APPLICATION_CREDENTIALS (same vars the bot uses).")
    firebase_admin.initialize_app(cred)
    return firestore.client()


def _import_shim():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    try:
        from bot import turso_shim
    except ImportError as e:
        raise SystemExit(
            "ERROR: could not import bot.turso_shim "
            f"({e}). The Turso shim must be present (it ships with the "
            "DATABASE_BACKEND=turso switch) before importing. "
            "--backup-only works without it.")
    return turso_shim


def make_target_client(target):
    """Build the import target from --target / environment. Returns (client, label)."""
    shim = _import_shim()
    if target is None:
        backend = (os.environ.get("DATABASE_BACKEND") or "").strip().lower()
        if backend == "turso":
            target = "turso"
        elif backend == "sqlite":
            path = (os.environ.get("SQLITE_DATABASE_PATH")
                    or os.environ.get("DATABASE_PATH")
                    or os.environ.get("TURSO_DATABASE_URL") or "")
            if path.startswith("file:"):
                path = path[len("file:"):]
            if not path:
                raise SystemExit(
                    "ERROR: DATABASE_BACKEND=sqlite but no file path found. "
                    "Set SQLITE_DATABASE_PATH (or DATABASE_PATH), or pass "
                    "--target sqlite:PATH.")
            target = f"sqlite:{path}"
        else:
            raise SystemExit(
                "ERROR: no import target. Pass --target turso or "
                "--target sqlite:PATH, or set DATABASE_BACKEND=turso/sqlite. "
                "(Refusing to guess -- importing into Firestore by accident "
                "would be bad.)")
    if target == "turso":
        url = os.environ.get("TURSO_DATABASE_URL")
        token = os.environ.get("TURSO_AUTH_TOKEN")
        if not url or not token:
            raise SystemExit(
                "ERROR: --target turso needs TURSO_DATABASE_URL and "
                "TURSO_AUTH_TOKEN in the environment (from your Turso "
                "database page / `turso db tokens create`). "
                "Never paste the token into chat or commit it.")
        return shim.TursoFirestoreClient(url, token), "turso"
    if target.startswith("sqlite:"):
        path = target[len("sqlite:"):]
        if not path:
            raise SystemExit("ERROR: --target sqlite: needs a path, "
                             "e.g. --target sqlite:/tmp/nationbot.db")
        return shim.SqliteFirestoreClient(path), f"sqlite:{path}"
    raise SystemExit(f"ERROR: unknown --target {target!r}; "
                     "use 'turso' or 'sqlite:PATH'.")


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Migrate NationBot from Firestore to Turso/SQLite. "
                    "Exporting costs 1 Firestore read per document "
                    "(50k/day free quota, resets midnight Pacific) and "
                    "requires --yes. See docs/TURSO_MIGRATION.md.")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--backup-only", action="store_true",
                      help="export Firestore to a JSON backup and stop")
    mode.add_argument("--import-only", metavar="FILE",
                      help="import an existing backup FILE (no Firestore reads)")
    p.add_argument("--dry-run", action="store_true",
                   help="export and report counts only; write nothing. "
                        "Still costs Firestore reads unless combined with "
                        "--import-only.")
    p.add_argument("--yes", action="store_true",
                   help="confirm you understand the export will spend "
                        "Firestore read quota (required for any export)")
    p.add_argument("--collections", metavar="a,b",
                   help="comma-separated collection override "
                        f"(default: all {len(DEFAULT_COLLECTIONS)} known collections)")
    p.add_argument("--skip-subcollections", action="store_true",
                   help="do not export civilizations/{id}/cooldowns|cards "
                        "(saves reads; that state is lost)")
    p.add_argument("--target", metavar="turso|sqlite:PATH",
                   help="import target (default: from DATABASE_BACKEND env)")
    p.add_argument("--backup-file", metavar="PATH",
                   help="where to write the backup JSON "
                        "(default: nationbot_firestore_backup_<UTC>.json)")
    return p.parse_args(argv)


def _progress(verb):
    def show(name, count):
        print(f"  {verb} {name}: {count}")
    return show


def warn_before_export(collections, include_subcollections):
    print("=" * 70)
    print("WARNING: this will READ Firestore and spend read quota.")
    print("  Cost: 1 read per document (+1 per empty collection queried).")
    print("  Free quota: 50,000 reads/day, resets midnight Pacific")
    print("              (about noon in Dubai).")
    print("  The total is unknown until the documents are read -- even a")
    print("  count query costs reads, and --dry-run reads too.")
    print("  Make sure the Render service is PAUSED first, or the bot's")
    print("  loops will eat the fresh quota before this export finishes.")
    print(f"  Collections planned ({len(collections)}): "
          + ", ".join(collections))
    if include_subcollections and "civilizations" in collections:
        print("  Plus subcollections civilizations/{id}/cooldowns and "
              "civilizations/{id}/cards for every civilization "
              "(extra reads; --skip-subcollections to skip).")
    print("=" * 70)


def main(argv=None):
    args = parse_args(argv)
    collections = ([c.strip() for c in args.collections.split(",") if c.strip()]
                   if args.collections else list(DEFAULT_COLLECTIONS))
    include_subs = not args.skip_subcollections

    # --- import-only: no Firestore involvement at all ---
    if args.import_only:
        try:
            backup = load_backup(args.import_only)
        except (OSError, ValueError) as e:
            raise SystemExit(f"ERROR: cannot read backup: {e}")
        counts = {k: len(v) for k, v in backup["collections"].items()}
        print(f"Backup {args.import_only}: {sum(counts.values())} documents "
              f"in {len(counts)} collections "
              f"(exported_at={backup.get('exported_at', 'unknown')}).")
        if args.dry_run:
            for name in sorted(counts):
                print(f"  would import {name}: {counts[name]}")
            print("Dry run: nothing written.")
            return 0
        client, label = make_target_client(args.target)
        print(f"Importing into {label} ...")
        imported = import_backup(client, backup,
                                 collections=collections if args.collections else None,
                                 progress=_progress("imported"))
        return _verify_and_report(client, backup,
                                  collections if args.collections else None,
                                  imported)

    # --- every other mode exports, which costs quota ---
    warn_before_export(collections, include_subs)
    if not args.yes:
        print("Refusing to export without --yes. Re-run with --yes when "
              "the quota has reset and Render is paused.")
        return 2

    source = make_firestore_client()
    print("Exporting from Firestore ...")
    backup = export_collections(source, collections,
                                include_subcollections=include_subs,
                                progress=_progress("exported"))
    total = sum(backup["counts"].values())
    print(f"Exported {total} documents from "
          f"{len(backup['counts'])} collections.")

    if args.dry_run:
        print("Dry run: no backup file written, nothing imported. "
              "(The reads above were still spent.)")
        return 0

    backup_path = args.backup_file or default_backup_filename()
    write_backup_atomic(backup_path, backup)
    print(f"Backup written to {backup_path} -- keep this file safe, "
          "it is your rollback copy.")

    if args.backup_only:
        return 0

    client, label = make_target_client(args.target)
    print(f"Importing into {label} ...")
    imported = import_backup(client, backup, progress=_progress("imported"))
    return _verify_and_report(client, backup, None, imported)


def _verify_and_report(client, backup, collections, imported):
    print("Verifying counts in target ...")
    result = verify_counts(client, backup, collections=collections)
    mismatches = {k: v for k, v in result.items() if not v["ok"]}
    for name in sorted(result):
        v = result[name]
        mark = "ok" if v["ok"] else "MISMATCH"
        print(f"  {name}: expected {v['expected']}, found {v['actual']} [{mark}]")
    if mismatches:
        print(f"ERROR: {len(mismatches)} collection(s) do not match. "
              "Do NOT switch DATABASE_BACKEND yet. Re-running the import "
              "is safe (idempotent upserts); if counts are higher than "
              "expected, the target was not empty -- use a fresh database.")
        return 1
    print(f"Verified: {sum(imported.values())} documents imported, "
          "all counts match.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
