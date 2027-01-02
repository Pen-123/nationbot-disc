import os
import json
import random
import logging
import threading
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any

import firebase_admin
from firebase_admin import credentials, firestore

from bot import config
from bot.cache import TTLCache
from bot.quota import QuotaCircuitBreaker, QuotaExceededError, shared_breaker
from bot.turso_shim import backend_from_env, make_client_from_env
from bot.utils import iso_utc, parse_iso_utc, utcnow

logger = logging.getLogger(__name__)

# ────────────────────────────────────────────────────────────────
# FIREBASE INITIALISATION (thread‑safe)
# ────────────────────────────────────────────────────────────────

_init_lock = threading.Lock()

def _init_firebase() -> bool:
    """Initialise Firebase Admin SDK using environment variables (thread‑safe)."""
    with _init_lock:
        try:
            firebase_admin.get_app()
            return True  # Already initialised
        except ValueError:
            pass

        cred = None
        source = None

        # 1. Raw JSON string from environment (best for Railway)
        raw = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON")
        if raw:
            try:
                cred = credentials.Certificate(json.loads(raw))
                source = "FIREBASE_SERVICE_ACCOUNT_JSON"
            except Exception as e:
                logger.error(f"Failed to parse FIREBASE_SERVICE_ACCOUNT_JSON: {e}")

        # 2. Path to JSON file
        if cred is None:
            path = os.environ.get("FIREBASE_SERVICE_ACCOUNT_PATH")
            if path and os.path.isfile(path):
                try:
                    cred = credentials.Certificate(path)
                    source = f"FIREBASE_SERVICE_ACCOUNT_PATH ({path})"
                except Exception as e:
                    logger.error(f"Failed to load {path}: {e}")

        # 3. GCP default
        if cred is None:
            gcp = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
            if gcp and os.path.isfile(gcp):
                try:
                    cred = credentials.Certificate(gcp)
                    source = f"GOOGLE_APPLICATION_CREDENTIALS ({gcp})"
                except Exception as e:
                    logger.error(f"Failed to load {gcp}: {e}")

        if cred is None:
            logger.critical(
                "NO FIREBASE CREDENTIALS FOUND.\n"
                "Set one of: FIREBASE_SERVICE_ACCOUNT_JSON, "
                "FIREBASE_SERVICE_ACCOUNT_PATH, or GOOGLE_APPLICATION_CREDENTIALS"
            )
            return False

        try:
            firebase_admin.initialize_app(cred)
            logger.info(f"Firebase initialised (via {source})")
            return True
        except Exception as e:
            logger.critical(f"Firebase init failed: {e}")
            return False


# ────────────────────────────────────────────────────────────────
# HELPERS
# ────────────────────────────────────────────────────────────────

def _utc_now_iso() -> str:
    # Canonical stored format: naive UTC ISO (see bot.utils.iso_utc).
    return iso_utc()

def _parse_iso_to_utc(iso_string: str) -> Optional[datetime]:
    # Accepts naive (legacy, assumed UTC), aware, and "Z" forms;
    # always returns aware UTC.
    return parse_iso_utc(iso_string)


# ────────────────────────────────────────────────────────────────
# DATABASE CLASS
# ────────────────────────────────────────────────────────────────

class Database:
    """Firestore database wrapper – complete implementation."""

    def __init__(self, db_path: str = "warbot.db", database_url: str = None,
                 client=None, cache_ttl=None, breaker=None):
        # Quota circuit breaker: shared process-wide by default so the
        # bot and dashboard Database instances trip the same switch;
        # tests inject a fresh one with a fake clock.
        self.backend = backend_from_env() if client is None else "injected"
        if breaker is not None:
            self.breaker = breaker
        elif self.backend in ("turso", "sqlite"):
            # Quota breaker is Firestore-specific: on Turso/SQLite it
            # must never pause loops/commands, so give this Database a
            # disabled (inert) breaker instead of the shared one.
            self.breaker = QuotaCircuitBreaker(enabled=False)
        else:
            self.breaker = shared_breaker
        self.db_path = db_path  # kept for compatibility (exportdb etc.)
        if client is not None:
            # Injected client (tests / fakes): skip Firebase init entirely.
            self.client = client
        elif backend_from_env() in ("turso", "sqlite"):
            # DATABASE_BACKEND=turso|sqlite: Firestore-API shim over
            # Turso/libSQL or a local SQLite file; skip Firebase init.
            # _run_transaction already prefers client.run_transaction.
            self.client = make_client_from_env()
            logger.info(f"Database backend: {backend_from_env()} (Firestore shim)")
            # Prewarm the whole DB into cache in ONE trip at boot:
            # live Turso trips cost 400-1000ms (EU host -> Mumbai DB),
            # so commands must never wait on a cold read.  Shared
            # cache makes repeat Database() constructions no-ops.
            try:
                if hasattr(self.client, "prewarm"):
                    self.client.prewarm()
            except Exception:
                logger.exception(
                    "DB prewarm failed; cache will warm lazily")
        else:
            if not _init_firebase():
                raise RuntimeError("Firebase initialisation failed. Check credentials.")
            self.client = firestore.client()
            logger.info("Firestore database ready")
        if cache_ttl is None:
            try:
                cache_ttl = float(os.getenv("BULK_CACHE_TTL", "120"))
            except ValueError:
                cache_ttl = 120.0
        # 120s default (was 12s): write paths invalidate, so freshness
        # for normal commands is unchanged; the longer TTL only bounds
        # staleness from direct-client writes and stops loops/dashboard
        # re-streaming whole collections (176 territory docs / N civs)
        # every few seconds — that was blowing the 50k/day read quota.
        self._bulk_cache = TTLCache(cache_ttl)
        # Testing mode is read by every economy command; cache it
        # in-process (set_testing_mode updates it) instead of paying
        # a DB round trip per command.
        self._testing_mode_cache = None  # (monotonic_ts, bool)
        self._bulk_locks = {"civilizations": threading.Lock(),
                            "territories": threading.Lock()}
        self._civ_write_listeners = []  # fn(user_id_or_None), see below

    # ---- bulk-read cache ----
    def add_civ_write_listener(self, fn):
        """Register fn(user_id) called after any civilization write
        through this Database (fn(None) = all civs, e.g. full_reset).
        CivilizationManager uses it to drop its per-civ cache entry
        even when a cog writes via db.update_civilization directly
        instead of through the manager. Listeners must be cheap and
        must not call back into Database writes."""
        self._civ_write_listeners.append(fn)

    def _notify_civ_write(self, user_id=None):
        for fn in list(self._civ_write_listeners):
            try:
                fn(str(user_id) if user_id is not None else None)
            except Exception:
                logger.exception("civ write listener failed")

    def invalidate_bulk_cache(self, *keys):
        """Mark bulk results not-fresh (next normal read re-queries).

        Called by every write path in this class that touches those
        collections. The stale snapshot is retained for quota/loop
        callers (get_all_*(max_stale_age=...)); direct client writes
        elsewhere in cogs bypass invalidation, bounded by the TTL.
        """
        self._bulk_cache.invalidate(*keys)

    def clear_all_caches(self):
        """Hard-clear every in-process cache incl. stale snapshots
        and the shim doc/scan/dirty cache, then re-prewarm from the
        (wiped) backend so reads see the clean slate immediately.
        Caller must flush first — dirty writes are dropped."""
        self._bulk_cache.clear()
        clear = getattr(self.client, "clear_cache", None)
        if callable(clear):
            clear()
        prewarm = getattr(self.client, "prewarm", None)
        if callable(prewarm):
            try:
                prewarm(force=True)
            except Exception:
                logger.exception("post-reset prewarm failed")

    def _bulk_read(self, key, fetch, max_stale_age=None):
        """Single-flight bulk collection read with stale/quota serving.

        - Fresh cache hit: no query.
        - ``max_stale_age`` set (loops/dashboard): a snapshot younger
          than that is served WITHOUT querying, even if writes have
          invalidated freshness — this is what caps loop reads/day.
        - Breaker open (quota): serve any stale snapshot; with none,
          raise QuotaExceededError instead of hammering Firestore.
        - Query raises quota error: trip breaker, serve stale if any,
          else raise QuotaExceededError. Other errors propagate to the
          caller's existing handling.
        Concurrent refreshes single-flight on a per-key lock (no
        stampede when the TTL expires under dashboard+loop load).
        """
        cached = self._bulk_cache.get(key)
        if cached is not None:
            return cached
        if max_stale_age is not None:
            stale = self._bulk_cache.get_stale(key, max_age=max_stale_age)
            if stale is not None:
                return stale
        if self.breaker.is_open():
            stale = self._bulk_cache.get_stale(key)
            if stale is not None:
                return stale
            raise QuotaExceededError()
        with self._bulk_locks[key]:
            # Re-check inside the lock: another thread may have refreshed.
            cached = self._bulk_cache.get(key)
            if cached is not None:
                return cached
            if max_stale_age is not None:
                stale = self._bulk_cache.get_stale(key, max_age=max_stale_age)
                if stale is not None:
                    return stale
            if self.breaker.is_open():
                stale = self._bulk_cache.get_stale(key)
                if stale is not None:
                    return stale
                raise QuotaExceededError()
            try:
                result = fetch()
            except Exception as e:
                if self.breaker.note_error(e, f"get_all_{key}"):
                    stale = self._bulk_cache.get_stale(key)
                    if stale is not None:
                        return stale
                    raise QuotaExceededError() from e
                raise
            self.breaker.record_success()
            return self._bulk_cache.set(key, result)

    def _run_transaction(self, fn):
        """Run fn(transaction) atomically.

        Real Firestore: @firestore.transactional handles retries.
        Fake clients in tests may provide run_transaction(fn) instead.
        Inside fn, reads must use ref.get(transaction=txn) and writes
        txn.set/update/delete — never ref.set/update directly.
        """
        runner = getattr(self.client, "run_transaction", None)
        if callable(runner):
            return runner(fn)
        transaction = self.client.transaction()

        @firestore.transactional
        def _wrapped(txn):
            return fn(txn)

        return _wrapped(transaction)

    # ---- Backward compatibility stubs ----
    def get_connection(self):
        pass

    def close_connections(self):
        pass

    def flush_db(self) -> int:
        """Force write-behind dirty docs to the backend now.
        Critical ops (fullreset/export/shutdown) call this; normal
        commands reply from cache and never wait.  Returns count."""
        flush = getattr(self.client, "flush", None)
        return flush() if callable(flush) else 0

    def full_reset(self) -> bool:
        """Delete all persistent game data for a new season."""
        collections = [
            "civilizations", "territories", "alliances", "wars", "peace_offers",
            "trade_requests", "alliance_invitations", "messages", "events",
            "territory_history", "industrial_revolutions", "unions", "navy",
            "airforce", "cards", "cooldowns", "daily_quests",
            "daily_quest_profiles", "achievements", "espionage",
            "choice_events", "seasons", "season_results",
            "season_meta", "season_archive", "ai_agents",
            "ai_agent_log",
            "tutorial_progress", "daily_streaks", "market_listings",
            "market_sellers", "prestige", "ceasefires",
            "auctions", "auction_sellers", "extra_economy",
            "alliance_proposals", "trade_proposals", "military_tech",
            "training", "borders", "player_countryballs",
            "active_managers", "union_requests", "annex_requests",
            "coalitions", "coalition_calls", "province_campaigns",
            "alliance_wars",
            "pacts", "pact_invites", "pact_discussions",
            "pact_leader_memory", "pending_investments",
            "wonder_race",
            "congress", "duels", "duel_records", "tournaments",
            "economy_state", "company_listings", "map_snapshots",
            "world_events",
            # "config" deliberately kept: testing-mode flags, not game data.
            # "guild_settings" deliberately kept: per-server engine
            # preference (/rust vs /py) is server config, not game data.
        ]
        try:
            self.flush_db()  # no unflushed writes resurrect after wipe
            for collection_name in collections:
                while True:
                    docs = list(self.client.collection(collection_name).limit(450).stream())
                    if not docs:
                        break
                    batch = self.client.batch()
                    for doc in docs:
                        batch.delete(doc.reference)
                    batch.commit()
                    if len(docs) < 450:
                        break
            self.flush_db()  # wipe must be durable before we report it
            # Hard-clear caches incl. stale snapshots + write-behind
            # dirty set: nothing pre-wipe may be served or flushed
            # back. Re-prewarms from the wiped backend.
            self.clear_all_caches()
            self._notify_civ_write(None)
            logger.warning("FULL NEW-SEASON RESET completed")
            return True
        except Exception as e:
            logger.error(f"full_reset error: {e}")
            return False


    # -------------------- GUILD SETTINGS (engine toggle) --------------------
    def get_guild_engine(self, guild_id):
        """Stored per-guild engine ("rust"/"python") or None if unset.
        Breaker-aware: raises QuotaExceededError while quota is blown so
        callers can fall back to the default without a doomed query."""
        if self.breaker.is_open():
            raise QuotaExceededError()
        try:
            doc = self.client.collection("guild_settings") \
                .document(str(guild_id)).get()
        except Exception as e:
            if self.breaker.note_error(e, "get_guild_engine"):
                raise QuotaExceededError() from e
            raise
        if not doc.exists:
            return None
        engine = (doc.to_dict() or {}).get("engine")
        return engine if engine in ("rust", "python") else None

    def set_guild_engine(self, guild_id, engine, updated_by=None) -> bool:
        if engine not in ("rust", "python"):
            raise ValueError(f"unknown engine: {engine!r}")
        try:
            self.client.collection("guild_settings") \
                .document(str(guild_id)).set({
                    "engine": engine,
                    "updated_by": str(updated_by) if updated_by else None,
                    "updated_at": _utc_now_iso(),
                }, merge=True)
            return True
        except Exception as e:
            self.breaker.note_error(e, "set_guild_engine")
            logger.error(f"set_guild_engine error: {e}")
            return False

    # -------------------- CIVILISATION CRUD --------------------
    def create_civilization(self, user_id: str, name: str, bonus_resources: Dict = None,
                            bonuses: Dict = None, hyper_item: str = None,
                            discord_username: str = None,
                            discord_display_name: str = None) -> bool:
        try:
            doc_ref = self.client.collection("civilizations").document(user_id)
            if doc_ref.get().exists:
                logger.warning(f"User {user_id} already has a civilization")
                return False

            resources = {"gold": 500, "food": 300, "stone": 100, "wood": 100}
            if bonus_resources:
                for k, v in bonus_resources.items():
                    if k in resources:
                        resources[k] += v

            pop_bonus = bonus_resources.get("population", 0) if bonus_resources else 0
            hap_bonus = bonus_resources.get("happiness", 0) if bonus_resources else 0

            # Always start with an Anti-Nuke Shield
            hyper_items = ["Anti-Nuke Shield"]
            if hyper_item:
                hyper_items.append(hyper_item)

            now = _utc_now_iso()
            data = {
                "name": name,
                "ideology": None,
                "resources": resources,
                "population": {
                    "citizens": 100 + pop_bonus,
                    "happiness": 50 + hap_bonus,
                    "hunger": 0,
                    "employed": 50,
                },
                "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
                "territory": {"land_size": 1000},
                "hyper_items": hyper_items,
                "bonuses": bonuses or {},
                "selected_cards": [],
                "region": None,
                "black_market_history": {},
                "job": "Unemployed",
                "owned_territories": [],
                "created_at": now,
                "last_active": now,
                "purchased_cards": [],
                "victory_achieved": False,
                # Who leads this nation (dashboard display). Optional
                # for legacy callers; backfilled on command completion
                # by bot.identity.UsernameRefresher when missing.
                "discord_username": discord_username,
                "discord_display_name": discord_display_name,
            }
            doc_ref.set(data)
            self.invalidate_bulk_cache("civilizations")
            self._notify_civ_write(user_id)
            self.generate_card_selection(user_id, 1)
            logger.info(f"Created civilization '{name}' for {user_id} with starting Anti-Nuke Shield")
            return True
        except Exception as e:
            logger.error(f"create_civilization error: {e}")
            return False

    def delete_civilization(self, user_id: str) -> bool:
        try:
            batch = self.client.batch()
            civ_ref = self.client.collection("civilizations").document(user_id)

            civ_doc = civ_ref.get()
            civ_data = civ_doc.to_dict() if civ_doc.exists else {}
            # Release owned territories — only docs still owned
            # by this civ (lists/docs can diverge; never delete
            # another nation's territory doc), plus orphans
            # pointing at this civ but missing from its list.
            _release = set(civ_data.get("owned_territories") or [])
            for _doc in self.client.collection("territories") \
                    .where("owner_id", "==", user_id).stream():
                _release.add(_doc.id)
            for tname in _release:
                _tref = self.client.collection("territories") \
                    .document(tname)
                _tdoc = _tref.get()
                if _tdoc.exists and str(
                        (_tdoc.to_dict() or {}).get("owner_id")
                ) == str(user_id):
                    batch.delete(_tref)
            if civ_data.get("is_bot"):
                # Bot "deletion" = wiped state, so the normal
                # 6h respawn + name rotation applies instead of
                # the roster bot vanishing until restart.
                batch.update(civ_ref, {
                    "owned_territories": [],
                    "bot_wiped_at": _utc_now_iso(),
                    "military": {**(civ_data.get("military") or {}),
                                 "soldiers": 0, "spies": 0},
                })
                batch.commit()
                self.invalidate_bulk_cache()
                self._notify_civ_write(user_id)
                logger.info("Bot %s wiped (respawn in 6h)", user_id)
                return True

            # Delete subcollections
            for sub in ["cooldowns", "cards"]:
                for d in civ_ref.collection(sub).stream():
                    batch.delete(d.reference)

            # Remove from alliances
            alliances = self.client.collection("alliances") \
                            .where("members", "array_contains", user_id) \
                            .stream()
            for al_doc in alliances:
                batch.update(al_doc.reference, {
                    "members": firestore.ArrayRemove([user_id]),
                    "join_requests": firestore.ArrayRemove([user_id])
                })

            # Delete messages, trade_requests, invitations, wars, peace_offers
            for col_name, sender_field, recipient_field in [
                ("messages", "sender_id", "recipient_id"),
                ("trade_requests", "sender_id", "recipient_id"),
                ("alliance_invitations", "sender_id", "recipient_id"),
                ("wars", "attacker_id", "defender_id"),
                ("peace_offers", "offerer_id", "receiver_id"),
                ("trade_proposals", "sender_id", "receiver_id"),
                ("alliance_proposals", "sender_id", "receiver_id"),
                ("ceasefires", "attacker_id", "defender_id"),
                ("annex_requests", "requester_id", "target_id"),
                ("union_requests", "requester_id", "target_id"),
                ("province_campaigns", "attacker_id", "defender_id"),
                ("pending_investments", "user_id", "user_id"),
            ]:
                for doc in self.client.collection(col_name).where(sender_field, "==", user_id).stream():
                    batch.delete(doc.reference)
                for doc in self.client.collection(col_name).where(recipient_field, "==", user_id).stream():
                    batch.delete(doc.reference)

            # Remove from pacts/coalitions (members arrays)
            for _coll in ("pacts", "coalitions"):
                for _doc in self.client.collection(_coll).where(
                        "members", "array_contains", user_id).stream():
                    batch.update(_doc.reference, {
                        "members": firestore.ArrayRemove([user_id])})
            # Per-user docs keyed by user_id
            for _coll in ("navy", "airforce", "military_tech",
                          "training", "extra_economy",
                          "player_countryballs", "borders"):
                # achievements + daily_quest_profiles persist
                # across delete/prestige by design
                batch.delete(self.client.collection(_coll)
                             .document(user_id))

            # Anonymise events
            for e in self.client.collection("events").where("user_id", "==", user_id).stream():
                batch.update(e.reference, {"user_id": None})

            # Delete industrial revolution document
            ind_ref = self.client.collection("industrial_revolutions").document(user_id)
            batch.delete(ind_ref)

            # Delete the civilization itself
            batch.delete(civ_ref)
            batch.commit()
            self.invalidate_bulk_cache()
            self._notify_civ_write(user_id)
            logger.info(f"Deleted civilization and all related data (including industrial revolution) for {user_id}")
            return True
        except Exception as e:
            logger.error(f"delete_civilization error: {e}")
            return False

    def get_civilization(self, user_id: str) -> Optional[Dict[str, Any]]:
        try:
            doc = self.client.collection("civilizations").document(user_id).get()
            if not doc.exists:
                return None
            data = doc.to_dict()
            # Ensure defaults
            defaults = {
                "hyper_items": [], "bonuses": {}, "selected_cards": [],
                "black_market_history": {}, "owned_territories": [],
                "region": None, "ideology": None, "job": "Unemployed",
                "resources": {}, "population": {}, "military": {}, "territory": {},
                "purchased_cards": [], "victory_achieved": False,
            }
            for k, v in defaults.items():
                data.setdefault(k, v)
            data["user_id"] = user_id
            return data
        except Exception as e:
            if self.breaker.note_error(e, "get_civilization"):
                # Never masquerade as "no civilization" on quota.
                raise QuotaExceededError() from e
            logger.error(f"get_civilization error for {user_id}: {e}")
            return None

    def update_civilization(self, user_id: str, updates: Dict[str, Any]) -> bool:
        try:
            updates = dict(updates)
            updates["last_active"] = _utc_now_iso()
            self.client.collection("civilizations").document(user_id).update(updates)
            self.invalidate_bulk_cache("civilizations")
            self._notify_civ_write(user_id)
            return True
        except Exception as e:
            logger.error(f"update_civilization error for {user_id}: {e}")
            return False

    # -------------------- TRANSACTIONAL MUTATIONS --------------------
    def mutate_civilization(self, user_id, mutator):
        """Atomically read-modify-write one civilization doc.

        mutator(civ_dict) -> updates dict, or None to abort with no write.
        Returns (ok, before_dict_or_None, updates_or_None). This replaces
        the old pattern of get_civilization() (5s cache!) -> mutate ->
        update_civilization(), which lost concurrent writes and could
        spend the same gold twice.
        """
        user_id = str(user_id)
        try:
            def _txn(txn):
                ref = self.client.collection("civilizations").document(user_id)
                doc = ref.get(transaction=txn)
                if not doc.exists:
                    return (False, None, None)
                before = doc.to_dict() or {}
                before["user_id"] = user_id
                updates = mutator(before)
                if updates is None:
                    return (False, before, None)
                updates = dict(updates)
                updates["last_active"] = _utc_now_iso()
                txn.update(ref, updates)
                return (True, before, updates)
            result = self._run_transaction(_txn)
            if result and result[0]:
                self.invalidate_bulk_cache("civilizations")
                self._notify_civ_write(user_id)
            return result
        except Exception as e:
            logger.error(f"mutate_civilization error for {user_id}: {e}")
            return (False, None, None)

    def adjust_resources_transactional(self, user_id, deltas,
                                       extra_updates=None, guard=None,
                                       require_nonnegative=True,
                                       clamp_zero=False):
        """Atomically apply resource deltas to a civilization.

        deltas: {resource: change} (negative = spend). With
        require_nonnegative, the whole adjustment aborts if any resource
        would go below zero (insufficient funds race-safe). guard(civ)
        may return False to abort (e.g. already owns the upgrade).
        extra_updates: dict, or callable(civ) -> dict, merged into the
        same atomic write (e.g. store bonus + payment together).
        Returns (ok, new_resources_dict_or_reason_str).
        """
        user_id = str(user_id)
        outcome = {}

        def _mutate(civ):
            if guard is not None and not guard(civ):
                outcome["reason"] = "guard"
                return None
            resources = dict(civ.get("resources") or {})
            for resource, change in (deltas or {}).items():
                new_value = resources.get(resource, 0) + change
                if require_nonnegative and new_value < 0:
                    outcome["reason"] = "insufficient"
                    return None
                resources[resource] = max(0, new_value) if clamp_zero else new_value
            updates = {"resources": resources}
            if extra_updates:
                extra = extra_updates(civ) if callable(extra_updates) else extra_updates
                if extra:
                    updates.update(extra)
            outcome["resources"] = resources
            return updates

        ok, before, _updates = self.mutate_civilization(user_id, _mutate)
        if ok:
            return (True, outcome.get("resources") or {})
        if before is None:
            return (False, "no_civilization")
        return (False, outcome.get("reason", "failed"))

    def spend_resources_transactional(self, user_id, costs,
                                      extra_updates=None, guard=None):
        """Spend `costs` atomically; fails if balance is insufficient."""
        deltas = {r: -abs(c) for r, c in (costs or {}).items()}
        return self.adjust_resources_transactional(
            user_id, deltas, extra_updates=extra_updates, guard=guard,
            require_nonnegative=True)

    def transact_documents(self, specs, mutator):
        """Atomically read-modify-write several documents.

        specs: [(collection, doc_id), ...]. mutator(docs) is called
        inside the transaction with {(collection, doc_id):
        data_dict_or_None} and must be pure (Firestore may retry
        it; the Turso shim holds its client lock for the whole
        callback, so no other thread can interleave either). It
        returns (result, writes) where writes is a list of
        ("update"|"set"|"delete", collection, doc_id, data_or_None),
        or None to abort with no writes. All reads happen before
        any write, as Firestore transactions require.

        Returns (True, result) when the transaction ran (result may
        still describe a domain-level refusal with zero writes), or
        (False, None) on abort/error.
        """
        specs = list(dict.fromkeys(
            (str(coll), str(doc_id)) for coll, doc_id in specs))
        applied = []

        def _txn(txn):
            refs, docs = {}, {}
            for coll, doc_id in specs:
                ref = self.client.collection(coll).document(doc_id)
                refs[(coll, doc_id)] = ref
                snap = ref.get(transaction=txn)
                docs[(coll, doc_id)] = (snap.to_dict() or {}
                                        if snap.exists else None)
            outcome = mutator(docs)
            if outcome is None:
                return (False, None)
            result, writes = outcome
            for action, coll, doc_id, data in writes or []:
                key = (str(coll), str(doc_id))
                ref = refs.get(key) or self.client.collection(
                    key[0]).document(key[1])
                if action == "delete":
                    txn.delete(ref)
                elif action == "set":
                    txn.set(ref, data)
                else:
                    txn.update(ref, data)
                applied.append(key)
            return (True, result)

        try:
            ok, result = self._run_transaction(_txn)
        except Exception as e:
            logger.error(f"transact_documents error: {e}")
            return (False, None)
        if ok and applied:
            civ_ids = [doc_id for coll, doc_id in applied
                       if coll == "civilizations"]
            if civ_ids:
                self.invalidate_bulk_cache("civilizations")
                for doc_id in dict.fromkeys(civ_ids):
                    self._notify_civ_write(doc_id)
            if any(coll == "territories" for coll, _ in applied):
                self.invalidate_bulk_cache("territories")
        return (ok, result)

    def adjust_shared_civilizations(self, member_ids, field, deltas,
                                    require_nonnegative=False,
                                    clamp_zero=True, bounds=None,
                                    only_existing=True):
        """Atomically apply deltas to a union-shared civ field.

        Union members each store a copy of the shared pool
        (resources/military/population); the canonical value is the
        first member's copy (same rep _aggregate picks). The old
        hook read the merged view, applied the delta in Python and
        wrote the whole dict back to every member non-atomically,
        so two members spending at once both read the same balance
        and the second write clobbered the first — a double-spend.
        Here every member doc is re-read inside one transaction,
        membership is re-verified, the balance check (when
        require_nonnegative) happens against the fresh value, and
        the new shared dict lands on all members atomically.

        Returns (ok, new_field_dict_or_reason_str); reasons:
        "missing", "union_changed", "insufficient", "failed".
        """
        members = list(dict.fromkeys(str(m) for m in member_ids or []))
        if not members:
            return (False, "missing")
        bounds = bounds or {}

        def _mutate(docs):
            civs = [docs.get(("civilizations", m)) for m in members]
            if any(civ is None for civ in civs):
                return ("missing", [])
            # Membership is re-verified against the fresh docs. A
            # caller that passed only itself (solo fast path) learns
            # the real member list here and retries with it, so the
            # shared pool is never written on one member doc alone.
            for civ in civs:
                current = [str(m) for m in
                           ((civ.get("union") or {})
                            .get("members") or [])]
                if len(current) >= 2 and set(current) != set(members):
                    return (("union_changed", current), [])
                if len(members) >= 2 and len(current) < 2:
                    return (("union_changed", members[:1]), [])
            raw = civs[0].get(field)
            new = dict(raw) if isinstance(raw, dict) else {}
            for key, change in (deltas or {}).items():
                if only_existing and key not in new:
                    continue
                current = new.get(key) or 0
                if not isinstance(current, (int, float)) \
                        or isinstance(current, bool) \
                        or not isinstance(change, (int, float)) \
                        or isinstance(change, bool):
                    continue
                value = current + change
                if require_nonnegative and value < 0:
                    return ("insufficient", [])
                lo, hi = bounds.get(key, (0 if clamp_zero else None,
                                          None))
                if lo is not None:
                    value = max(lo, value)
                if hi is not None:
                    value = min(hi, value)
                new[key] = value
            if field == "population" and "employed" in new \
                    and "citizens" in new:
                try:
                    new["employed"] = min(new["employed"],
                                          new["citizens"])
                except TypeError:
                    pass
            writes = [("update", "civilizations", m,
                       {field: dict(new),
                        "last_active": _utc_now_iso()})
                      for m in members]
            return (new, writes)

        ok, result = self.transact_documents(
            [("civilizations", m) for m in members], _mutate)
        if ok and isinstance(result, dict):
            return (True, result)
        if ok and isinstance(result, (str, tuple)):
            # "missing" / "insufficient" / ("union_changed", members)
            return (False, result)
        return (False, "failed")

    def _invalidate_for_collection(self, collection, doc_id=None):
        """Bulk-cache + civ-cache invalidation for generic writes.
        Rename flows write civilizations via update_document; without
        this the bulk cache served the old name/union for its TTL."""
        if collection == "civilizations":
            self.invalidate_bulk_cache("civilizations")
            self._notify_civ_write(doc_id)
        elif collection == "territories":
            self.invalidate_bulk_cache("territories")

    # -------------------- GENERIC DOCUMENT HELPERS --------------------
    def create_document(self, collection, data):
        """Create a doc with auto id; returns the id (or None)."""
        try:
            ref = self.client.collection(collection).document()
            ref.set(data)
            self._invalidate_for_collection(collection, ref.id)
            return ref.id
        except Exception as e:
            logger.error(f"create_document {collection} error: {e}")
            return None

    def update_document(self, collection, doc_id, updates):
        try:
            self.client.collection(collection).document(str(doc_id)).update(updates)
            self._invalidate_for_collection(collection, doc_id)
            return True
        except Exception as e:
            logger.error(f"update_document {collection}/{doc_id} error: {e}")
            return False

    def delete_document(self, collection, doc_id):
        try:
            self.client.collection(collection).document(str(doc_id)).delete()
            self._invalidate_for_collection(collection, doc_id)
            return True
        except Exception as e:
            logger.error(f"delete_document {collection}/{doc_id} error: {e}")
            return False

    def find_alliances_for_user(self, user_id):
        """ALL alliances/pacts containing user_id (HOI4-style: a
        nation may hold many bilateral pacts plus group alliances).
        Each entry is a dict with id. Existing docs unchanged."""
        out = []
        try:
            for doc in (self.client.collection("alliances")
                        .where("members", "array_contains", str(user_id))
                        .stream()):
                data = doc.to_dict() or {}
                data["id"] = doc.id
                out.append(data)
        except Exception as e:
            logger.error(f"find_alliances_for_user error: {e}")
        return out

    def find_alliance_for_user(self, user_id):
        """First alliance containing user_id, as dict with id, or None.
        Kept for legacy callers; prefer find_alliances_for_user."""
        alliances = self.find_alliances_for_user(user_id)
        return alliances[0] if alliances else None

    def leave_alliance(self, alliance_id, user_id):
        """Remove user from alliance; deletes it if <=2 members remain.
        Returns the alliance dict as it was before leaving, or None."""
        try:
            ref = self.client.collection("alliances").document(str(alliance_id))
            doc = ref.get()
            if not doc.exists:
                return None
            data = doc.to_dict() or {}
            members = list(data.get("members", []))
            if len(members) <= 2:
                ref.delete()
            else:
                members = [m for m in members if str(m) != str(user_id)]
                ref.update({"members": members})
                data = dict(data, members=members)
            return data
        except Exception as e:
            logger.error(f"leave_alliance error: {e}")
            return None

    # -------------------- TERRITORY --------------------
    def conquer_territory(self, victor_id: str, loser_id: str, territory_name: str, expected_owner_id="__loser__") -> bool:
        """Transfer a territory atomically (Firestore transaction).

        Previously this read both civs + the territory, then batch-wrote:
        two simultaneous conquests of the same province could both read
        the old owner and the loser list could end up inconsistent with
        the territories collection. The transaction re-reads inside the
        atomic section and Firestore retries on contention.
        """
        victor_id, loser_id = str(victor_id), (str(loser_id) if loser_id else None)
        try:
            def _txn(txn):
                victor_ref = self.client.collection("civilizations").document(victor_id)
                victor_doc = victor_ref.get(transaction=txn)
                if not victor_doc.exists:
                    logger.error(f"Victor {victor_id} not found")
                    return False
                victor_territories = list(
                    (victor_doc.to_dict() or {}).get("owned_territories", []))

                loser_ref = None
                loser_territories = []
                if loser_id:
                    loser_ref = self.client.collection("civilizations").document(loser_id)
                    loser_doc = loser_ref.get(transaction=txn)
                    if loser_doc.exists:
                        loser_territories = list(
                            (loser_doc.to_dict() or {}).get("owned_territories", []))

                territory_ref = self.client.collection("territories").document(territory_name)
                terr_doc = territory_ref.get(transaction=txn)
                prev_owner = (terr_doc.to_dict() or {}).get("owner_id") if terr_doc.exists else None
                # Expected-owner precondition inside the txn:
                # two expanders racing one province, or a target
                # changing hands mid-attack, must fail cleanly
                # instead of stealing from a third party.
                _expected = loser_id if expected_owner_id == "__loser__" else expected_owner_id
                if _expected != "__any__":
                    _allowed = {None, victor_id}
                    if _expected:
                        _allowed.add(str(_expected))
                    if (str(prev_owner) if prev_owner else None) not in _allowed:
                        return False

                # If the territory changed hands since the caller decided
                # loser_id, trust the territory doc: strip it from whoever
                # actually owns it now (when that isn't the victor).
                actual_loser_id = loser_id
                if prev_owner and str(prev_owner) != victor_id and str(prev_owner) != loser_id:
                    actual_loser_id = str(prev_owner)
                    loser_ref = self.client.collection("civilizations").document(actual_loser_id)
                    loser_doc = loser_ref.get(transaction=txn)
                    loser_territories = list(
                        (loser_doc.to_dict() or {}).get("owned_territories", [])) if loser_doc.exists else []

                # Legacy subdivided-country entries expand to
                # states so removing one state is exact.
                try:
                    from bot.regions import expand_owned
                    loser_territories = expand_owned(loser_territories)
                    victor_territories = expand_owned(victor_territories)
                except Exception:
                    pass
                now = _utc_now_iso()
                # Legacy parent-country transfer moves all states.
                try:
                    from bot.regions import PARENT_STATES
                    moved = PARENT_STATES.get(territory_name) or \
                        [territory_name]
                except Exception:
                    moved = [territory_name]
                for prov in moved:
                    if prov in loser_territories:
                        loser_territories.remove(prov)
                    if prov not in victor_territories:
                        victor_territories.append(prov)
                for prov in moved:
                    if prov != territory_name:
                        txn.set(self.client.collection(
                            "territories").document(prov), {
                            "owner_id": victor_id,
                            "conquered_at": now,
                            "previous_owner": prev_owner,
                        })

                txn.set(territory_ref, {
                    "owner_id": victor_id,
                    "conquered_at": now,
                    "previous_owner": prev_owner,
                })
                txn.update(victor_ref, {
                    "owned_territories": victor_territories,
                    "last_active": now,
                })
                txn.set(self.client.collection("territory_history").document(), {
                    "user_id": victor_id,
                    "territory_name": territory_name,
                    "action": "conquered",
                    "claimed_at": now,
                })
                if actual_loser_id and actual_loser_id != victor_id and loser_ref is not None:
                    txn.update(loser_ref, {
                        "owned_territories": loser_territories,
                        "last_active": now,
                    })
                    txn.set(self.client.collection("territory_history").document(), {
                        "user_id": actual_loser_id,
                        "territory_name": territory_name,
                        "action": "lost",
                        "claimed_at": now,
                    })
                return True

            ok = self._run_transaction(_txn)
            if ok:
                self.invalidate_bulk_cache()
                self._notify_civ_write(victor_id)
                if loser_id:
                    self._notify_civ_write(loser_id)
                logger.info(f"Territory '{territory_name}': {loser_id or 'unowned'} → {victor_id}")
            return bool(ok)
        except Exception as e:
            logger.error(f"conquer_territory error: {e}")
            return False

    def get_player_territories(self, user_id: str) -> List[str]:
        civ = self.get_civilization(user_id)
        return civ.get("owned_territories", []) if civ else []

    def get_territory_owner(self, territory_name: str) -> Optional[str]:
        doc = self.client.collection("territories").document(territory_name).get()
        if doc.exists:
            return doc.to_dict().get("owner_id")
        # Legacy: owner of a subdivided country owns all its states
        # until the tick migration rewrites the docs.
        try:
            from bot.regions import parent_of
            parent = parent_of(territory_name)
        except Exception:
            parent = None
        if parent:
            doc = self.client.collection("territories") \
                .document(parent).get()
            if doc.exists:
                return doc.to_dict().get("owner_id")
        return None

    def get_all_territories(self, max_stale_age=None) -> Dict[str, Any]:
        def _fetch():
            return {doc.id: doc.to_dict() for doc in
                    self.client.collection("territories").stream()}
        return self._bulk_read("territories", _fetch,
                               max_stale_age=max_stale_age)

    # -------------------- NAVY --------------------
    def get_navy(self, user_id: str) -> Dict[str, int]:
        doc = self.client.collection("navy").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            navy = {
                "frigate": data.get("frigate", 0),
                "destroyer": data.get("destroyer", 0),
                "battleship": data.get("battleship", 0),
                "aircraft_carrier": data.get("aircraft_carrier", 0),
                "submarine": data.get("submarine", 0),
            }
            if any(navy.values()):
                return navy
        # Bot fleets mirror on the civ doc (tick perf).
        civ = self.get_civilization(user_id) or {}
        if civ.get("is_bot"):
            from bot.bot_countries import bot_navy
            return bot_navy(civ)
        return {"frigate": 0, "destroyer": 0, "battleship": 0,
                "aircraft_carrier": 0, "submarine": 0}

    def update_navy(self, user_id: str, updates: Dict[str, int]) -> bool:
        try:
            doc_ref = self.client.collection("navy").document(user_id)
            doc = doc_ref.get()
            if doc.exists:
                current = doc.to_dict()
                for k, v in updates.items():
                    current[k] = max(0, current.get(k, 0) + v)
                doc_ref.set(current)
            else:
                doc_ref.set(updates)
            return True
        except Exception as e:
            logger.error(f"update_navy error for {user_id}: {e}")
            return False

    # -------------------- AIRFORCE --------------------
    def get_airforce(self, user_id: str) -> Dict[str, int]:
        doc = self.client.collection("airforce").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            air = {
                "fighter": data.get("fighter", 0),
                "attacker": data.get("attacker", 0),
                "bomber": data.get("bomber", 0),
            }
            if any(air.values()):
                return air
        civ = self.get_civilization(user_id) or {}
        if civ.get("is_bot"):
            from bot.bot_countries import bot_airforce
            return bot_airforce(civ)
        return {"fighter": 0, "attacker": 0, "bomber": 0}

    def update_airforce(self, user_id: str, updates: Dict[str, int]) -> bool:
        try:
            doc_ref = self.client.collection("airforce").document(user_id)
            doc = doc_ref.get()
            if doc.exists:
                current = doc.to_dict()
                for k, v in updates.items():
                    current[k] = max(0, current.get(k, 0) + v)
                doc_ref.set(current)
            else:
                doc_ref.set(updates)
            return True
        except Exception as e:
            logger.error(f"update_airforce error for {user_id}: {e}")
            return False

    # -------------------- MILITARY TECH --------------------
    def get_military_tech(self, user_id: str) -> Dict[str, int]:
        doc = self.client.collection("military_tech").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            return {
                "ground_tech": data.get("ground_tech", 1),
                "naval_tech": data.get("naval_tech", 1),
                "air_tech": data.get("air_tech", 1),
            }
        civ = self.get_civilization(user_id) or {}
        if civ.get("is_bot"):
            from bot.bot_countries import bot_military_tech
            return bot_military_tech(civ)
        return {"ground_tech": 1, "naval_tech": 1, "air_tech": 1}

    def update_military_tech(self, user_id: str, updates: Dict[str, int]) -> bool:
        try:
            doc_ref = self.client.collection("military_tech").document(user_id)
            doc = doc_ref.get()
            if doc.exists:
                current = doc.to_dict()
                for k, v in updates.items():
                    current[k] = max(1, min(10, current.get(k, 1) + v))
                doc_ref.set(current)
            else:
                defaults = {"ground_tech": 1, "naval_tech": 1, "air_tech": 1}
                for k, v in updates.items():
                    defaults[k] = max(1, min(10, 1 + v))
                doc_ref.set(defaults)
            return True
        except Exception as e:
            logger.error(f"update_military_tech error for {user_id}: {e}")
            return False

    # -------------------- TRAINING --------------------
    def get_training(self, user_id: str) -> Dict[str, int]:
        doc = self.client.collection("training").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            return {
                "level": data.get("level", 0),
                "boosted_soldiers": data.get("boosted_soldiers", 0),
            }
        return {"level": 0, "boosted_soldiers": 0}

    def update_training(self, user_id: str, updates: Dict[str, int]) -> bool:
        try:
            doc_ref = self.client.collection("training").document(user_id)
            doc = doc_ref.get()
            if doc.exists:
                current = doc.to_dict()
                for k, v in updates.items():
                    if k == "level":
                        current[k] = max(0, min(3, current.get(k, 0) + v))
                    elif k == "boosted_soldiers":
                        current[k] = max(0, current.get(k, 0) + v)
                doc_ref.set(current)
            else:
                doc_ref.set(updates)
            return True
        except Exception as e:
            logger.error(f"update_training error for {user_id}: {e}")
            return False

    # -------------------- INDUSTRIAL REVOLUTION --------------------
    def get_industrial_revolution(self, user_id: str) -> Optional[Dict[str, Any]]:
        doc = self.client.collection("industrial_revolutions").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            data["user_id"] = user_id
            return data
        return None

    def set_industrial_revolution(self, user_id: str, data: Dict[str, Any]) -> bool:
        try:
            self.client.collection("industrial_revolutions").document(user_id).set(data)
            return True
        except Exception as e:
            logger.error(f"set_industrial_revolution error for {user_id}: {e}")
            return False

    # -------------------- COOLDOWNS --------------------
    def get_command_cooldown(self, user_id: str, command: str) -> Optional[datetime]:
        try:
            doc = self.client.collection("civilizations").document(user_id) \
                      .collection("cooldowns").document(command).get()
            if doc.exists:
                ts = doc.to_dict().get("last_used_at")
                if ts:
                    return _parse_iso_to_utc(ts)
            return None
        except Exception as e:
            logger.error(f"get_command_cooldown error: {e}")
            return None

    def set_command_cooldown(self, user_id: str, command: str, timestamp: datetime = None) -> bool:
        try:
            ts = iso_utc(timestamp) if timestamp else iso_utc()
            self.client.collection("civilizations").document(user_id) \
                .collection("cooldowns").document(command) \
                .set({"last_used_at": ts})
            return True
        except Exception as e:
            logger.error(f"set_command_cooldown error: {e}")
            return False

    # -------------------- EXTRA ECONOMY INVENTORY/PRODUCTS --------------------
    # ExtraEconomy cog calls these; they never existed, so its
    # hasattr-guarded fallbacks silently dropped every purchase/product.
    # Stored per-user in the additive "extra_economy" collection.
    def get_inventory(self, user_id: str) -> List[str]:
        try:
            doc = self.client.collection("extra_economy").document(
                str(user_id)).get()
            if doc.exists:
                return list((doc.to_dict() or {}).get("inventory") or [])
        except Exception as e:
            logger.error(f"get_inventory error: {e}")
        return []

    def update_inventory(self, user_id: str, items: List[str]) -> bool:
        try:
            self.client.collection("extra_economy").document(
                str(user_id)).set(
                    {"inventory": list(items or []),
                     "updated_at": _utc_now_iso()}, merge=True)
            return True
        except Exception as e:
            logger.error(f"update_inventory error: {e}")
            return False

    def get_products(self, user_id: str) -> Dict[str, Any]:
        try:
            doc = self.client.collection("extra_economy").document(
                str(user_id)).get()
            if doc.exists:
                return dict((doc.to_dict() or {}).get("products") or {})
        except Exception as e:
            logger.error(f"get_products error: {e}")
        return {}

    def update_products(self, user_id: str, products: Dict[str, Any]) -> bool:
        try:
            self.client.collection("extra_economy").document(
                str(user_id)).set(
                    {"products": dict(products or {}),
                     "updated_at": _utc_now_iso()}, merge=True)
            return True
        except Exception as e:
            logger.error(f"update_products error: {e}")
            return False

    def get_all_extra_economy(self):
        """(inventories, products) from ONE extra_economy stream.

        The crypto-miner and product-income loops each used to stream
        the whole collection hourly (2N reads/day-hour); the merged
        loop calls this once.
        """
        inventories, products = {}, {}
        try:
            for doc in self.client.collection("extra_economy").stream():
                data = doc.to_dict() or {}
                if data.get("inventory"):
                    inventories[doc.id] = list(data["inventory"])
                if data.get("products"):
                    products[doc.id] = dict(data["products"])
        except Exception as e:
            if self.breaker.note_error(e, "get_all_extra_economy"):
                raise QuotaExceededError() from e
            logger.error(f"get_all_extra_economy error: {e}")
        return inventories, products

    def get_all_inventories(self) -> Dict[str, List[str]]:
        return self.get_all_extra_economy()[0]

    def get_all_products(self) -> Dict[str, Dict[str, Any]]:
        return self.get_all_extra_economy()[1]

    # -------------------- CARDS --------------------
    def generate_card_selection(self, user_id: str, tech_level: int) -> bool:
        try:
            card_pool = config.CARD_POOL
            available = random.sample(card_pool, min(5, len(card_pool)))
            self.client.collection("civilizations").document(user_id) \
                .collection("cards").document(str(tech_level)) \
                .set({
                    "available_cards": available,
                    "status": "pending",
                    "created_at": _utc_now_iso(),
                })
            return True
        except Exception as e:
            logger.error(f"generate_card_selection error: {e}")
            return False

    def get_card_selection(self, user_id: str, tech_level: int) -> Optional[Dict]:
        try:
            doc = self.client.collection("civilizations").document(user_id) \
                      .collection("cards").document(str(tech_level)).get()
            if doc.exists:
                data = doc.to_dict()
                if data.get("status") == "pending":
                    return data
            return None
        except Exception as e:
            logger.error(f"get_card_selection error: {e}")
            return None

    def select_card(self, user_id: str, tech_level: int, card_name: str) -> Optional[Dict]:
        try:
            selection = self.get_card_selection(user_id, tech_level)
            if not selection:
                return None
            chosen = next((c for c in selection["available_cards"] if c["name"].lower() == card_name.lower()), None)
            if not chosen:
                return None
            self.client.collection("civilizations").document(user_id) \
                .collection("cards").document(str(tech_level)) \
                .update({"status": "selected"})
            return chosen
        except Exception as e:
            logger.error(f"select_card error: {e}")
            return None

    # -------------------- BULK READS --------------------
    def get_all_civilizations(self, max_stale_age=None) -> List[Dict[str, Any]]:
        def _fetch():
            civs = []
            for doc in self.client.collection("civilizations").stream():
                data = doc.to_dict()
                data["user_id"] = doc.id
                for key in ["hyper_items", "bonuses", "selected_cards", "black_market_history",
                            "owned_territories", "resources", "population", "military", "territory",
                            "purchased_cards", "victory_achieved"]:
                    data.setdefault(key, {})
                civs.append(data)
            civs.sort(key=lambda x: x.get("last_active", ""), reverse=True)
            return civs
        try:
            return self._bulk_read("civilizations", _fetch,
                                   max_stale_age=max_stale_age)
        except QuotaExceededError:
            raise  # friendly quota reply upstream, not empty-as-if-no-civs
        except Exception as e:
            logger.error(f"get_all_civilizations error: {e}")
            return []

    # -------------------- ALLIANCES --------------------
    def create_alliance(self, name: str, leader_id: str, description: str = "") -> bool:
        try:
            existing = self.get_alliance_by_name(name)
            if existing:
                logger.warning(f"Alliance '{name}' already exists")
                return False
            self.client.collection("alliances").add({
                "name": name,
                "leader_id": leader_id,
                "description": description,
                "members": [leader_id],
                "join_requests": [],
                "created_at": _utc_now_iso(),
            })
            logger.info(f"Created alliance '{name}' by {leader_id}")
            return True
        except Exception as e:
            logger.error(f"create_alliance error: {e}")
            return False

    def get_alliance(self, alliance_id: str) -> Optional[Dict]:
        try:
            doc = self.client.collection("alliances").document(alliance_id).get()
            if doc.exists:
                data = doc.to_dict()
                data["id"] = doc.id
                data.setdefault("members", [])
                data.setdefault("join_requests", [])
                return data
            return None
        except Exception as e:
            logger.error(f"get_alliance error: {e}")
            return None

    def get_alliance_by_name(self, name: str) -> Optional[Dict]:
        try:
            docs = self.client.collection("alliances").where("name", "==", name).limit(1).stream()
            for doc in docs:
                data = doc.to_dict()
                data["id"] = doc.id
                data.setdefault("members", [])
                data.setdefault("join_requests", [])
                return data
            return None
        except Exception as e:
            logger.error(f"get_alliance_by_name error: {e}")
            return None

    def add_alliance_member(self, alliance_id: str, user_id: str) -> bool:
        try:
            self.client.collection("alliances").document(alliance_id).update({
                "members": firestore.ArrayUnion([user_id]),
                "join_requests": firestore.ArrayRemove([user_id])
            })
            return True
        except Exception as e:
            logger.error(f"add_alliance_member error: {e}")
            return False

    # -------------------- ALLIANCE PROPOSALS (persist across restarts) --------------------
    def save_alliance_proposal(self, proposal_id: str, data: dict) -> bool:
        try:
            self.client.collection("alliance_proposals").document(str(proposal_id)).set(data)
            return True
        except Exception as e:
            logger.error(f"save_alliance_proposal error: {e}")
            return False

    def get_alliance_proposal(self, proposal_id: str) -> Optional[dict]:
        try:
            doc = self.client.collection("alliance_proposals").document(str(proposal_id)).get()
            if not doc.exists:
                return None
            data = doc.to_dict()
            data["id"] = doc.id
            exp = data.get("expires")
            if exp:
                exp_dt = _parse_iso_to_utc(exp)
                if exp_dt and exp_dt <= utcnow():
                    self.client.collection("alliance_proposals").document(str(proposal_id)).delete()
                    return None
            return data
        except Exception as e:
            logger.error(f"get_alliance_proposal error: {e}")
            return None

    def get_alliance_proposals_for_user(self, user_id: str) -> list:
        try:
            now = utcnow()
            docs = self.client.collection("alliance_proposals").where("target_id", "==", user_id).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                exp = data.get("expires")
                if exp:
                    exp_dt = _parse_iso_to_utc(exp)
                    if exp_dt and exp_dt <= now:
                        continue
                data["id"] = doc.id
                result.append(data)
            from bot import war_names
            war_names.ensure_war_names(self, result)
            return result
        except Exception as e:
            logger.error(f"get_alliance_proposals_for_user error: {e}")
            return []

    def delete_alliance_proposal(self, proposal_id: str) -> bool:
        try:
            self.client.collection("alliance_proposals").document(str(proposal_id)).delete()
            return True
        except Exception as e:
            logger.error(f"delete_alliance_proposal error: {e}")
            return False

    # -------------------- TRADE PROPOSALS (persist across restarts) --------------------
    def save_trade_proposal(self, proposal_id: str, data: dict) -> bool:
        try:
            self.client.collection("trade_proposals").document(str(proposal_id)).set(data)
            return True
        except Exception as e:
            logger.error(f"save_trade_proposal error: {e}")
            return False

    def get_trade_proposal(self, proposal_id: str) -> Optional[dict]:
        try:
            doc = self.client.collection("trade_proposals").document(str(proposal_id)).get()
            if not doc.exists:
                return None
            data = doc.to_dict()
            data["id"] = doc.id
            exp = data.get("expires")
            if exp:
                exp_dt = _parse_iso_to_utc(exp)
                if exp_dt and exp_dt <= utcnow():
                    self.client.collection("trade_proposals").document(str(proposal_id)).delete()
                    return None
            return data
        except Exception as e:
            logger.error(f"get_trade_proposal error: {e}")
            return None

    def get_trade_proposals_for_user(self, user_id: str) -> list:
        try:
            now = utcnow()
            docs = self.client.collection("trade_proposals").where("target_id", "==", user_id).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                exp = data.get("expires")
                if exp:
                    exp_dt = _parse_iso_to_utc(exp)
                    if exp_dt and exp_dt <= now:
                        continue
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            logger.error(f"get_trade_proposals_for_user error: {e}")
            return []

    def delete_trade_proposal(self, proposal_id: str) -> bool:
        try:
            self.client.collection("trade_proposals").document(str(proposal_id)).delete()
            return True
        except Exception as e:
            logger.error(f"delete_trade_proposal error: {e}")
            return False

    # -------------------- SHARED-ALLIANCE LOOKUP (optional helper) --------------------
    def find_alliances_containing_both(self, user_a: str, user_b: str) -> list:
        try:
            docs = self.client.collection("alliances").where("members", "array_contains", user_a).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                if user_b in data.get("members", []):
                    data["id"] = doc.id
                    result.append(data)
            return result
        except Exception as e:
            logger.error(f"find_alliances_containing_both error: {e}")
            return []

    # -------------------- EVENTS --------------------
    def log_event(self, user_id: str, event_type: str, title: str, description: str, effects: Dict = None):
        try:
            self.client.collection("events").add({
                "user_id": user_id,
                "event_type": event_type,
                "title": title,
                "description": description,
                "effects": effects or {},
                "timestamp": _utc_now_iso(),
            })
        except Exception as e:
            logger.error(f"log_event error: {e}")

    def get_recent_events(self, limit: int = 50,
                          resolve_names: bool = True,
                          since: str = None) -> List[Dict[str, Any]]:
        """Recent events, newest first. resolve_names=False skips the
        per-user civ doc reads that fill civ_name (dashboard stats
        only counts timestamps — it was paying up to `limit` doc
        reads for names it never shows); civ_name is then the
        'Unknown'/'System' placeholder. since (ISO timestamp) adds a
        server-side timestamp >= since filter (single-field, no
        composite index) so counting last-24h events doesn't stream
        1000 docs when only a handful are recent."""
        try:
            query = self.client.collection("events")
            if since:
                query = query.where("timestamp", ">=", since)
            docs = query \
                       .order_by("timestamp", direction=firestore.Query.DESCENDING) \
                       .limit(limit) \
                       .stream()
            raw_events = []
            user_ids = set()
            for doc in docs:
                data = doc.to_dict()
                data["id"] = doc.id
                uid = data.get("user_id")
                if uid:
                    user_ids.add(uid)
                raw_events.append(data)

            civ_names = {}
            if resolve_names:
                for uid in user_ids:
                    civ = self.get_civilization(uid)
                    civ_names[uid] = civ["name"] if civ else "Unknown"

            events = []
            for data in raw_events:
                uid = data.get("user_id")
                data["civ_name"] = civ_names.get(uid, "System") if uid else "System"
                events.append(data)
            return events
        except Exception as e:
            if self.breaker.note_error(e, "get_recent_events"):
                raise QuotaExceededError() from e
            logger.error(f"get_recent_events error: {e}")
            return []

    # -------------------- TRADE REQUESTS (legacy collection) --------------------
    def create_trade_request(self, sender_id: str, recipient_id: str, offer: Dict, request: Dict) -> bool:
        try:
            self.client.collection("trade_requests").add({
                "sender_id": sender_id,
                "recipient_id": recipient_id,
                "offer": offer,
                "request": request,
                "created_at": _utc_now_iso(),
                "expires_at": iso_utc(utcnow() + timedelta(days=1)),
            })
            return True
        except Exception as e:
            logger.error(f"create_trade_request error: {e}")
            return False

    def get_trade_requests(self, user_id: str) -> List[Dict]:
        try:
            now = utcnow()
            docs = self.client.collection("trade_requests").where("recipient_id", "==", user_id).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                expires = data.get("expires_at", "")
                if expires:
                    exp_dt = _parse_iso_to_utc(expires)
                    if exp_dt and exp_dt <= now:
                        continue
                sender_civ = self.get_civilization(data.get("sender_id", ""))
                data["sender_name"] = sender_civ["name"] if sender_civ else "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            logger.error(f"get_trade_requests error: {e}")
            return []

    def get_trade_request_by_id(self, request_id) -> Optional[Dict]:
        try:
            rid = str(request_id)
            doc = self.client.collection("trade_requests").document(rid).get()
            if not doc.exists:
                return None
            data = doc.to_dict()
            expires = data.get("expires_at", "")
            if expires:
                exp_dt = _parse_iso_to_utc(expires)
                if exp_dt and exp_dt <= utcnow():
                    return None
            data["id"] = rid
            return data
        except Exception as e:
            logger.error(f"get_trade_request_by_id error: {e}")
            return None

    def delete_trade_request(self, request_id) -> bool:
        try:
            rid = str(request_id)
            doc_ref = self.client.collection("trade_requests").document(rid)
            if doc_ref.get().exists:
                doc_ref.delete()
                return True
            return False
        except Exception as e:
            logger.error(f"delete_trade_request error: {e}")
            return False

    # -------------------- ALLIANCE INVITATIONS (legacy collection) --------------------
    def create_alliance_invite(self, alliance_id, sender_id: str, recipient_id: str) -> bool:
        try:
            self.client.collection("alliance_invitations").add({
                "alliance_id": str(alliance_id),
                "sender_id": sender_id,
                "recipient_id": recipient_id,
                "created_at": _utc_now_iso(),
                "expires_at": iso_utc(utcnow() + timedelta(days=1)),
            })
            return True
        except Exception as e:
            logger.error(f"create_alliance_invite error: {e}")
            return False

    def get_alliance_invites(self, user_id: str) -> List[Dict]:
        try:
            now = utcnow()
            docs = self.client.collection("alliance_invitations").where("recipient_id", "==", user_id).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                expires = data.get("expires_at", "")
                if expires:
                    exp_dt = _parse_iso_to_utc(expires)
                    if exp_dt and exp_dt <= now:
                        continue
                al = self.get_alliance(data.get("alliance_id", ""))
                data["alliance_name"] = al["name"] if al else "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            logger.error(f"get_alliance_invites error: {e}")
            return []

    def get_alliance_invite_by_id(self, invite_id) -> Optional[Dict]:
        try:
            iid = str(invite_id)
            doc = self.client.collection("alliance_invitations").document(iid).get()
            if not doc.exists:
                return None
            data = doc.to_dict()
            expires = data.get("expires_at", "")
            if expires:
                exp_dt = _parse_iso_to_utc(expires)
                if exp_dt and exp_dt <= utcnow():
                    return None
            al = self.get_alliance(data.get("alliance_id", ""))
            data["alliance_name"] = al["name"] if al else "Unknown"
            data["id"] = iid
            return data
        except Exception as e:
            logger.error(f"get_alliance_invite_by_id error: {e}")
            return None

    def delete_alliance_invite(self, invite_id) -> bool:
        try:
            iid = str(invite_id)
            doc_ref = self.client.collection("alliance_invitations").document(iid)
            if doc_ref.get().exists:
                doc_ref.delete()
                return True
            return False
        except Exception as e:
            logger.error(f"delete_alliance_invite error: {e}")
            return False

    # -------------------- MESSAGES --------------------
    def send_message(self, sender_id: str, recipient_id: str, message: str) -> bool:
        try:
            self.client.collection("messages").add({
                "sender_id": sender_id,
                "recipient_id": recipient_id,
                "message": message,
                "created_at": _utc_now_iso(),
                "expires_at": iso_utc(utcnow() + timedelta(days=1)),
            })
            return True
        except Exception as e:
            logger.error(f"send_message error: {e}")
            return False

    def get_messages(self, user_id: str) -> List[Dict]:
        try:
            now = utcnow()
            docs = self.client.collection("messages").where("recipient_id", "==", user_id) \
                       .order_by("created_at", direction=firestore.Query.DESCENDING).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                expires = data.get("expires_at", "")
                if expires:
                    exp_dt = _parse_iso_to_utc(expires)
                    if exp_dt and exp_dt <= now:
                        continue
                sender_civ = self.get_civilization(data.get("sender_id", ""))
                data["sender_name"] = sender_civ["name"] if sender_civ else "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            logger.error(f"get_messages error: {e}")
            return []

    def delete_message(self, message_id) -> bool:
        try:
            mid = str(message_id)
            doc_ref = self.client.collection("messages").document(mid)
            if doc_ref.get().exists:
                doc_ref.delete()
                return True
            return False
        except Exception as e:
            logger.error(f"delete_message error: {e}")
            return False

    # -------------------- WARS --------------------
    def declare_war(self, attacker_id: str, defender_id: str, war_type: str = "standard") -> Optional[str]:
        try:
            from bot import war_names
            fields = war_names.name_new_war(
                self, attacker_id, defender_id)
            # War-start province snapshot (force-peace eligibility:
            # captured >= 60% of the enemy's starting land).
            try:
                from bot import force_peace as _fp
                fields = {**fields, **_fp.start_snapshot(
                    attacker_id, self.get_civilization(attacker_id),
                    defender_id, self.get_civilization(defender_id))}
            except Exception:
                logger.exception("war start snapshot failed")
            doc_ref = self.client.collection("wars").document()
            doc_ref.set({
                "attacker_id": attacker_id,
                "defender_id": defender_id,
                "war_type": war_type,
                "declared_at": _utc_now_iso(),
                "ended_at": None,
                "result": "ongoing",
                **fields,
            })
            return doc_ref.id
        except Exception as e:
            logger.error(f"declare_war error: {e}")
            return None

    def get_war(self, war_id: str) -> Optional[Dict]:
        try:
            doc = self.client.collection("wars").document(
                str(war_id)).get()
            if not doc.exists:
                return None
            data = doc.to_dict() or {}
            data["id"] = doc.id
            from bot import war_names
            war_names.ensure_war_names(self, [data])
            return data
        except Exception as e:
            logger.error(f"get_war error: {e}")
            return None

    def rename_war(self, war_id: str, name: str) -> bool:
        try:
            self.client.collection("wars").document(
                str(war_id)).update({
                    "war_name": name, "war_name_kind": "custom",
                    "war_name_auto": False})
            return True
        except Exception as e:
            logger.error(f"rename_war error: {e}")
            return False

    def get_wars(self, user_id: str = None, status: str = "ongoing",
                 resolve_names: bool = True) -> List[Dict]:
        """Wars with attacker/defender names. resolve_names=False
        skips the 2 civ doc reads per war for callers that only
        count or compare ids (dashboard stats, _check_war)."""
        try:
            docs = self.client.collection("wars").where("result", "==", status).stream()
            result = []
            name_cache = {}
            for doc in docs:
                data = doc.to_dict()
                if user_id and data.get("attacker_id") != user_id and data.get("defender_id") != user_id:
                    continue
                if resolve_names:
                    for side in ("attacker", "defender"):
                        uid = data.get(f"{side}_id", "")
                        if side == "defender" and str(uid).startswith(
                                "rebels:"):
                            data[f"{side}_name"] = (
                                (data.get("civil") or {})
                                .get("rebel_name") or "Rebels")
                            continue
                        if uid not in name_cache:
                            civ = self.get_civilization(uid)
                            name_cache[uid] = civ["name"] if civ else "Unknown"
                        data[f"{side}_name"] = name_cache[uid]
                else:
                    data["attacker_name"] = "Unknown"
                    data["defender_name"] = "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            if self.breaker.note_error(e, "get_wars"):
                raise QuotaExceededError() from e
            logger.error(f"get_wars error: {e}")
            return []

    def end_war(self, attacker_id: str, defender_id: str, result: str) -> bool:
        try:
            now = _utc_now_iso()
            docs = self.client.collection("wars").where("result", "==", "ongoing").stream()
            updated = False
            for doc in docs:
                data = doc.to_dict()
                a = data.get("attacker_id")
                d = data.get("defender_id")
                if (a == attacker_id and d == defender_id) or (a == defender_id and d == attacker_id):
                    doc.reference.update({"result": result, "ended_at": now})
                    updated = True
            if updated:
                # War over -> both sides' coalitions dissolve.
                try:
                    from bot import coalition as _coal
                    _coal.dissolve_for_pair(self, attacker_id, defender_id)
                except Exception:
                    logger.exception("coalition dissolve on end_war failed")
            return updated
        except Exception as e:
            logger.error(f"end_war error: {e}")
            return False

    # -------------------- PEACE OFFERS --------------------
    def create_peace_offer(self, offerer_id: str, receiver_id: str,
                           offer_type: str = "peace",
                           terms: Dict = None) -> Optional[str]:
        try:
            doc_ref = self.client.collection("peace_offers").document()
            doc_ref.set({
                "offerer_id": offerer_id,
                "receiver_id": receiver_id,
                "status": "pending",
                "type": offer_type,
                "terms": terms or {},
                "offered_at": _utc_now_iso(),
                "responded_at": None,
            })
            return doc_ref.id
        except Exception as e:
            logger.error(f"create_peace_offer error: {e}")
            return None

    def get_peace_offer_by_id(self, offer_id) -> Optional[Dict]:
        try:
            doc = self.client.collection("peace_offers").document(
                str(offer_id)).get()
            if not doc.exists:
                return None
            data = doc.to_dict() or {}
            if data.get("status") != "pending":
                return None
            data["id"] = doc.id
            return data
        except Exception as e:
            logger.error(f"get_peace_offer_by_id error: {e}")
            return None

    def delete_peace_offer(self, offer_id) -> bool:
        try:
            self.client.collection("peace_offers").document(
                str(offer_id)).delete()
            return True
        except Exception as e:
            logger.error(f"delete_peace_offer error: {e}")
            return False

    # -------------------- CEASEFIRES --------------------
    def create_ceasefire(self, civ_a: str, civ_b: str, hours) -> Optional[str]:
        try:
            expires = utcnow() + timedelta(hours=float(hours))
            doc_ref = self.client.collection("ceasefires").document()
            doc_ref.set({
                "civ_a": civ_a,
                "civ_b": civ_b,
                "created_at": _utc_now_iso(),
                "expires_at": iso_utc(expires),
            })
            return doc_ref.id
        except Exception as e:
            logger.error(f"create_ceasefire error: {e}")
            return None

    def _active_ceasefires(self) -> List[Dict]:
        now = utcnow()
        result = []
        for doc in self.client.collection("ceasefires").stream():
            data = doc.to_dict() or {}
            expires = parse_iso_utc(data.get("expires_at", ""))
            if expires is None:
                continue
            # Truces shortened to 3h: cap existing long ceasefires
            # at created+3h on load.
            created = parse_iso_utc(data.get("created_at", ""))
            if created is not None:
                expires = min(expires,
                              created + timedelta(hours=3))
                data["expires_at"] = iso_utc(expires)
            if expires > now:
                data["id"] = doc.id
                result.append(data)
        return result

    def get_active_ceasefire(self, user_a: str, user_b: str) -> Optional[Dict]:
        try:
            for cf in self._active_ceasefires():
                pair = {cf.get("civ_a"), cf.get("civ_b")}
                if pair == {user_a, user_b}:
                    return cf
            return None
        except Exception as e:
            logger.error(f"get_active_ceasefire error: {e}")
            return None

    def get_all_ceasefires_for_user(self, user_id: str) -> List[Dict]:
        try:
            return [cf for cf in self._active_ceasefires()
                    if user_id in (cf.get("civ_a"), cf.get("civ_b"))]
        except Exception as e:
            logger.error(f"get_all_ceasefires_for_user error: {e}")
            return []

    def get_peace_offers(self, user_id: str = None) -> List[Dict]:
        try:
            docs = self.client.collection("peace_offers").where("status", "==", "pending").stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                if user_id and data.get("offerer_id") != user_id and data.get("receiver_id") != user_id:
                    continue
                ofr = self.get_civilization(data.get("offerer_id", ""))
                rec = self.get_civilization(data.get("receiver_id", ""))
                data["offerer_name"] = ofr["name"] if ofr else "Unknown"
                data["receiver_name"] = rec["name"] if rec else "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
            logger.error(f"get_peace_offers error: {e}")
            return []

    def update_peace_offer(self, offer_id, status: str) -> bool:
        try:
            oid = str(offer_id)
            doc_ref = self.client.collection("peace_offers").document(oid)
            if doc_ref.get().exists:
                doc_ref.update({
                    "status": status,
                    "responded_at": _utc_now_iso(),
                })
                return True
            return False
        except Exception as e:
            logger.error(f"update_peace_offer error: {e}")
            return False

    # -------------------- STATISTICS / LEADERBOARD --------------------
    def get_user_statistics(self, user_id: str) -> Dict[str, Any]:
        try:
            civ = self.get_civilization(user_id)
            if not civ:
                return {}

            war_stats = {"total_wars": 0, "victories": 0, "defeats": 0, "peace_treaties": 0}
            for w in self.client.collection("wars").where("attacker_id", "==", user_id).stream():
                data = w.to_dict()
                war_stats["total_wars"] += 1
                r = data.get("result", "")
                if r == "victory":
                    war_stats["victories"] += 1
                elif r == "defeat":
                    war_stats["defeats"] += 1
                elif r == "peace":
                    war_stats["peace_treaties"] += 1
            for w in self.client.collection("wars").where("defender_id", "==", user_id).stream():
                data = w.to_dict()
                war_stats["total_wars"] += 1
                r = data.get("result", "")
                if r == "victory":
                    war_stats["victories"] += 1
                elif r == "defeat":
                    war_stats["defeats"] += 1
                elif r == "peace":
                    war_stats["peace_treaties"] += 1

            events = self.client.collection("events").where("user_id", "==", user_id).stream()
            total_events = sum(1 for _ in events)

            military = civ.get("military", {})
            resources = civ.get("resources", {})
            territory = civ.get("territory", {})

            military_power = (military.get("soldiers", 0) * 10 +
                              military.get("spies", 0) * 5 +
                              military.get("tech_level", 0) * 50)
            economic_power = sum(resources.values())
            territorial_power = territory.get("land_size", 0)
            total_power = military_power + economic_power + territorial_power

            return {
                "civilization": civ,
                "war_statistics": war_stats,
                "total_events": total_events,
                "power_scores": {
                    "military": military_power,
                    "economic": economic_power,
                    "territorial": territorial_power,
                    "total": total_power,
                },
            }
        except Exception as e:
            logger.error(f"get_user_statistics error: {e}")
            return {}

    def get_leaderboard(self, category: str = "power", limit: int = 10) -> List[Dict]:
        try:
            civs = self.get_all_civilizations()
            entries = []
            for civ in civs:
                military = civ.get("military", {})
                resources = civ.get("resources", {})
                territory = civ.get("territory", {})
                if category == "power":
                    score = (military.get("soldiers", 0) * 10 +
                             military.get("spies", 0) * 5 +
                             military.get("tech_level", 0) * 50 +
                             sum(resources.values()) +
                             territory.get("land_size", 0))
                elif category == "gold":
                    score = resources.get("gold", 0)
                elif category == "military":
                    score = military.get("soldiers", 0) + military.get("spies", 0)
                elif category == "territory":
                    score = territory.get("land_size", 0)
                else:
                    score = 0
                entries.append({
                    "user_id": civ["user_id"],
                    "name": civ["name"],
                    "score": score,
                })
            entries.sort(key=lambda x: x["score"], reverse=True)
            return entries[:limit]
        except Exception as e:
            logger.error(f"get_leaderboard error: {e}")
            return []

    # -------------------- REGION --------------------
    def is_region_taken(self, region_name: str, exclude_user_id: str = None) -> bool:
        try:
            docs = self.client.collection("civilizations").where("region", "==", region_name).stream()
            for doc in docs:
                if exclude_user_id and doc.id == exclude_user_id:
                    continue
                return True
            return False
        except Exception as e:
            logger.error(f"is_region_taken error: {e}")
            return False

    # -------------------- CLEANUP --------------------
    def cleanup_expired_requests(self):
        try:
            now_iso = _utc_now_iso()
            deleted = 0
            for collection_name in ["messages", "trade_requests", "alliance_invitations"]:
                docs = self.client.collection(collection_name).where("expires_at", "<=", now_iso).stream()
                batch = self.client.batch()
                count = 0
                for doc in docs:
                    batch.delete(doc.reference)
                    count += 1
                    if count % 500 == 0:
                        batch.commit()
                        batch = self.client.batch()
                if count % 500 != 0:
                    batch.commit()
                deleted += count
            logger.info(f"Cleanup: removed {deleted} expired items")
            return True
        except Exception as e:
            logger.error(f"cleanup_expired_requests error: {e}")
            return False

    # -------------------- BACKUP / INFO --------------------
    def backup_database(self, backup_path: str = None) -> bool:
        try:
            path = backup_path or f"firestore_backup_{utcnow().strftime('%Y%m%d_%H%M%S')}.json"
            all_data = {}
            top_collections = [
                "alliances", "messages", "trade_requests", "events",
                "alliance_invitations", "territories", "territory_history",
                "wars", "peace_offers", "navy", "airforce", "military_tech",
                "training", "industrial_revolutions",
                "alliance_proposals", "trade_proposals", "coalitions"
            ]
            for col_name in top_collections:
                col_data = {}
                for doc in self.client.collection(col_name).stream():
                    doc_data = doc.to_dict()
                    doc_data["_id"] = doc.id
                    col_data[doc.id] = doc_data
                all_data[col_name] = col_data

            # Civilizations + subcollections
            civs_data = {}
            civs_sub = {}
            for doc in self.client.collection("civilizations").stream():
                user_id = doc.id
                civ_data = doc.to_dict()
                civ_data["_id"] = user_id
                civs_data[user_id] = civ_data

                sub_data = {}
                for sub_name in ["cooldowns", "cards"]:
                    sub_col = {}
                    for sub_doc in doc.reference.collection(sub_name).stream():
                        sub_doc_data = sub_doc.to_dict()
                        sub_doc_data["_id"] = sub_doc.id
                        sub_col[sub_doc.id] = sub_doc_data
                    sub_data[sub_name] = sub_col
                civs_sub[user_id] = sub_data

            all_data["civilizations"] = civs_data
            all_data["civilizations_subcollections"] = civs_sub

            with open(path, "w", encoding="utf-8") as f:
                json.dump(all_data, f, indent=2, default=str)
            logger.info(f"Database exported to {path}")
            return True
        except Exception as e:
            logger.error(f"backup_database error: {e}")
            return False

    def get_database_info(self) -> Dict[str, Any]:
        try:
            info = {}
            collections = [
                "civilizations", "wars", "peace_offers", "alliances",
                "events", "trade_requests", "messages",
                "alliance_invitations", "territories",
                "territory_history", "navy", "airforce",
                "military_tech", "training", "industrial_revolutions",
                "alliance_proposals", "trade_proposals", "coalitions"
            ]
            for col_name in collections:
                docs = self.client.collection(col_name).stream()
                info[f"{col_name}_count"] = sum(1 for _ in docs)

            week_ago = utcnow() - timedelta(days=7)
            active = 0
            for doc in self.client.collection("civilizations").stream():
                last = doc.to_dict().get("last_active", "")
                if last:
                    dt = _parse_iso_to_utc(last)
                    if dt and dt >= week_ago:
                        active += 1
            info["active_users_week"] = active
            info["database_type"] = "Firestore"
            return info
        except Exception as e:
            logger.error(f"get_database_info error: {e}")
            return {}

    # -------------------- TESTING MODE --------------------
    def get_all_resources_snapshot(self) -> Dict[str, Dict[str, int]]:
        civs = self.get_all_civilizations()
        snapshot = {}
        for civ in civs:
            uid = civ['user_id']
            snapshot[uid] = civ['resources'].copy()
        return snapshot

    def set_all_resources(self, resources_dict: Dict[str, Dict[str, int]]) -> bool:
        try:
            batch = self.client.batch()
            for uid, resources in resources_dict.items():
                ref = self.client.collection("civilizations").document(uid)
                batch.update(ref, {"resources": resources, "last_active": _utc_now_iso()})
            batch.commit()
            # Invalidate after the commit: invalidating first let a
            # concurrent reader re-cache pre-write balances for a TTL.
            self.invalidate_bulk_cache("civilizations")
            self._notify_civ_write(None)
            return True
        except Exception as e:
            logger.error(f"set_all_resources error: {e}")
            return False

    def get_testing_backup(self) -> Optional[Dict[str, Dict[str, int]]]:
        doc = self.client.collection("config").document("testing_backup").get()
        if doc.exists:
            return doc.to_dict().get("backup")
        return None

    def set_testing_backup(self, backup: Dict[str, Dict[str, int]]) -> bool:
        self.client.collection("config").document("testing_backup").set({"backup": backup})
        return True

    def delete_testing_backup(self) -> bool:
        self.client.collection("config").document("testing_backup").delete()
        return True

    def set_testing_mode(self, enabled: bool) -> bool:
        try:
            self.client.collection("config").document("testing_mode").set({"enabled": enabled})
            import time as _time
            self._testing_mode_cache = (_time.monotonic(), bool(enabled))
            logger.info(f"Testing mode set to {enabled}")
            return True
        except Exception as e:
            logger.error(f"set_testing_mode error: {e}")
            return False

    def get_testing_mode(self) -> bool:
        import time as _time
        cached = getattr(self, "_testing_mode_cache", None)
        if cached is not None and _time.monotonic() - cached[0] < 60:
            return cached[1]
        try:
            doc = self.client.collection("config").document("testing_mode").get()
            enabled = bool(doc.to_dict().get("enabled", False)) \
                if doc.exists else False
            self._testing_mode_cache = (_time.monotonic(), enabled)
            return enabled
        except Exception as e:
            logger.error(f"get_testing_mode error: {e}")
            return False

    def db_ping(self) -> Dict[str, Any]:
        """Diagnostics for .dbping: backend, host (never the token),
        one-trip latency, cache/trip stats.  Never raises."""
        import time as _time
        out: Dict[str, Any] = {"backend": getattr(self, "backend", "?")}
        client = getattr(self, "client", None)
        try:
            stats = client.stats() if hasattr(client, "stats") else {}
        except Exception:
            stats = {}
        out["stats"] = stats
        out["host"] = stats.get("host") or getattr(client, "url", None) \
            or getattr(client, "path", None)
        started = _time.monotonic()
        try:
            if hasattr(client, "ping"):
                out["ping_ms"] = round(float(client.ping()), 1)
            else:  # real Firestore: cheapest doc read we have
                client.collection("config").document(
                    "testing_mode").get()
                out["ping_ms"] = round(
                    (_time.monotonic() - started) * 1000, 1)
            out["ok"] = True
        except Exception as e:
            out["ok"] = False
            out["error"] = f"{type(e).__name__}: {e}"[:200]
            out["ping_ms"] = round((_time.monotonic() - started) * 1000, 1)
        return out

    # -------------------- VICTORY CONDITIONS --------------------
    def get_victory_progress(self, user_id: str) -> Dict[str, Any]:
        """Get progress toward each victory condition."""
        civ = self.get_civilization(user_id)
        if not civ:
            return {}

        # Total provinces is the STATIC world size.  The territories
        # collection only contains CLAIMED provinces, so counting it
        # made a fresh world "1 province total" and the first player to
        # claim land (Cyprus, 1/1) instantly "won" Conquest victory +
        # the 5,000-gold Victorious achievement.
        from bot.regions import ALL_PROVINCES
        total_provinces = len(ALL_PROVINCES)
        # civ already fetched above; get_player_territories would
        # re-read the same doc.
        owned = set(civ.get("owned_territories") or [])

        # --- Domination ---
        domination_progress = len(owned) / total_provinces if total_provinces > 0 else 0

        # --- Economic ---
        resources = civ.get('resources', {})
        gold = resources.get('gold', 0)
        citizens = civ.get('population', {}).get('citizens', 1)
        gdp_per_citizen = gold / citizens if citizens > 0 else 0

        # --- Diplomatic ---
        alliance_docs = list(self.client.collection("alliances").where("members", "array_contains", user_id).stream())
        alliance_count = len(alliance_docs)
        alliance_score = 0
        for doc in alliance_docs:
            data = doc.to_dict()
            members = data.get("members", [])
            alliance_score += len(members)

        # --- Industrial ---
        megaprojects = civ.get('megaprojects', [])
        policies = civ.get('policies', {})

        return {
            "domination": {
                "progress": domination_progress,
                "target": config.VICTORY["domination_percentage"],
                "owned": len(owned),
                "total": total_provinces,
                "threshold": int(total_provinces * config.VICTORY["domination_percentage"]),
            },
            "economic": {
                "gold": gold,
                "target_gold": config.VICTORY["economic_gold"],
                "gdp": gdp_per_citizen,
                "target_gdp": config.VICTORY["economic_gdp_per_citizen"],
            },
            "diplomatic": {
                "alliances": alliance_count,
                "target_alliances": config.VICTORY["diplomatic_alliances"],
                "score": alliance_score,
                "target_score": config.VICTORY["diplomatic_score"],
            },
            "industrial": {
                "megaprojects": len(megaprojects),
                "target_megaprojects": config.VICTORY["industrial_megaprojects"],
                "policies": len(policies),
                "target_policies": config.VICTORY["industrial_policies"],
            },
            "conquest": {
                "completed": total_provinces > 0
                and len(owned) >= total_provinces,
                "owned": len(owned),
                "total": total_provinces,
            },
            "united_nations": {
                "members": alliance_count,
                "target": config.VICTORY["united_nations_members"],
                "in_alliance": alliance_count > 0,
            }
        }

    def check_victory(self, user_id: str) -> Optional[Dict[str, bool]]:
        """Check if a player has achieved any victory condition."""
        progress = self.get_victory_progress(user_id)
        if not progress:
            return None

        results = {}

        # Domination
        d = progress["domination"]
        if d["progress"] >= d["target"] and d["owned"] >= config.VICTORY["domination_min_territories"]:
            results["domination"] = True

        # Economic
        e = progress["economic"]
        if e["gold"] >= e["target_gold"] and e["gdp"] >= e["target_gdp"]:
            results["economic"] = True

        # Diplomatic
        di = progress["diplomatic"]
        if di["alliances"] >= di["target_alliances"] and di["score"] >= di["target_score"]:
            results["diplomatic"] = True

        # Industrial
        ind = progress["industrial"]
        if ind["megaprojects"] >= ind["target_megaprojects"] and ind["policies"] >= ind["target_policies"]:
            results["industrial"] = True

        # Conquest
        c = progress["conquest"]
        if config.VICTORY["conquest_required"] and c["completed"]:
            results["conquest"] = True

        # United Nations
        un = progress["united_nations"]
        if un["members"] >= un["target"] and un["in_alliance"]:
            results["united_nations"] = True

        return results if results else None

    # Gold the Victorious achievement paid out (bot/achievements.py).
    FAKE_VICTORY_GOLD = 5000

    def cleanup_fake_victory(self, user_id: str) -> Dict[str, Any]:
        """One-time, idempotent removal of the phantom-victory payout.

        The pre-fix conquest bug (world = claimed provinces only)
        flagged fresh civs as winners and paid the 5,000-gold
        Victorious achievement.  When the civ is nowhere near any
        real victory (no condition met, <10 provinces, gold <1% of
        the economic target) and still holds the flag and/or the
        achievement, remove both and deduct the 5,000 gold (floored
        at 0), stamping ``fake_victory_cleaned_at`` so it can never
        run twice.  Legitimate winners are untouched.  Also covers
        civs whose flag already self-healed but who kept the
        achievement + gold.  Returns a report dict.
        """
        user_id = str(user_id)
        report: Dict[str, Any] = {
            "cleaned": False, "reason": None,
            "achievement_removed": False, "gold_deducted": 0,
            "victory_flag_cleared": False}
        civ = self.get_civilization(user_id)
        if not civ:
            report["reason"] = "no_civ"
            return report
        if civ.get("fake_victory_cleaned_at"):
            report["reason"] = "already_cleaned"
            return report
        unlocked = self.get_achievements(user_id)
        has_flag = bool(civ.get("victory_achieved"))
        has_achievement = "victorious" in unlocked
        if not has_flag and not has_achievement:
            report["reason"] = "nothing_to_clean"
            return report
        owned = len(civ.get("owned_territories") or [])
        gold = (civ.get("resources") or {}).get("gold", 0) or 0
        if owned >= 10 or gold >= config.VICTORY["economic_gold"] // 100:
            report["reason"] = "too_big_to_be_fake"
            return report
        if self.check_victory(user_id):
            report["reason"] = "real_victory"
            return report

        def _txn(txn):
            civ_ref = self.client.collection(
                "civilizations").document(user_id)
            ach_ref = self.client.collection(
                "achievements").document(user_id)
            civ_doc = civ_ref.get(transaction=txn)
            if not civ_doc.exists:
                return None
            civ_data = civ_doc.to_dict() or {}
            if civ_data.get("fake_victory_cleaned_at"):
                return None  # raced cleanup already did it
            ach_doc = ach_ref.get(transaction=txn)
            unlocked_now = dict(
                ((ach_doc.to_dict() or {}).get("unlocked") or {})
                if ach_doc.exists else {})
            removed = unlocked_now.pop("victorious", None) is not None
            resources = dict(civ_data.get("resources") or {})
            deducted = 0
            if removed:
                have = resources.get("gold", 0) or 0
                deducted = min(self.FAKE_VICTORY_GOLD, max(0, have))
                resources["gold"] = have - deducted
            now = _utc_now_iso()
            txn.update(civ_ref, {
                "resources": resources,
                "victory_achieved": False,
                "fake_victory_cleaned_at": now,
                "fake_victory_gold_deducted": deducted,
                "last_active": now,
            })
            if removed:
                # Full replace, NOT merge: merge would keep the
                # deleted "victorious" key from the stored doc.
                txn.set(ach_ref,
                        {"user_id": user_id, "unlocked": unlocked_now})
            return {"achievement_removed": removed,
                    "gold_deducted": deducted,
                    "victory_flag_cleared": bool(
                        civ_data.get("victory_achieved"))}

        result = self._run_transaction(_txn)
        if not result:
            report["reason"] = "already_cleaned"
            return report
        self.invalidate_bulk_cache("civilizations")
        self._notify_civ_write(user_id)
        report.update(result)
        report["cleaned"] = True
        logger.warning(
            "Cleaned fake victory for %s: achievement_removed=%s "
            "gold_deducted=%s flag_cleared=%s",
            user_id, result["achievement_removed"],
            result["gold_deducted"], result["victory_flag_cleared"])
        return report

    def revoke_false_victory(self, user_id: str) -> bool:
        """Back-compat wrapper: full fake-victory cleanup (flag +
        Victorious achievement + 5,000 gold), idempotent."""
        return bool(self.cleanup_fake_victory(user_id).get("cleaned"))

    # -------------------- TRANSACTIONAL TRADE --------------------
    def execute_trade(self, trade_id, proposer_id, target_id,
                      offer_resource, offer_amount,
                      request_resource, request_amount):
        """Atomically swap resources for an accepted trade proposal.

        Re-reads both civs and the proposal inside one transaction and
        re-checks balances there, so a double-accept (or spending the
        offered gold between proposal and accept) cannot dupe resources.
        Returns (ok, reason) where reason is None on success, else one of
        'gone', 'proposer_broke', 'target_broke', 'error'. The proposal
        doc is deleted in the same transaction on success, and also when
        a side can no longer afford it (matching previous behaviour).
        """
        proposer_id, target_id = str(proposer_id), str(target_id)
        try:
            def _txn(txn):
                trade_ref = self.client.collection("trade_proposals").document(str(trade_id))
                trade_doc = trade_ref.get(transaction=txn)
                if not trade_doc.exists:
                    return (False, "gone")
                proposer_ref = self.client.collection("civilizations").document(proposer_id)
                target_ref = self.client.collection("civilizations").document(target_id)
                proposer_doc = proposer_ref.get(transaction=txn)
                target_doc = target_ref.get(transaction=txn)
                if not proposer_doc.exists or not target_doc.exists:
                    txn.delete(trade_ref)
                    return (False, "gone")
                proposer_res = dict((proposer_doc.to_dict() or {}).get("resources") or {})
                target_res = dict((target_doc.to_dict() or {}).get("resources") or {})
                if proposer_res.get(offer_resource, 0) < offer_amount:
                    txn.delete(trade_ref)
                    return (False, "proposer_broke")
                if target_res.get(request_resource, 0) < request_amount:
                    txn.delete(trade_ref)
                    return (False, "target_broke")
                proposer_res[offer_resource] = proposer_res.get(offer_resource, 0) - offer_amount
                proposer_res[request_resource] = proposer_res.get(request_resource, 0) + request_amount
                target_res[request_resource] = target_res.get(request_resource, 0) - request_amount
                target_res[offer_resource] = target_res.get(offer_resource, 0) + offer_amount
                now = _utc_now_iso()
                txn.update(proposer_ref, {"resources": proposer_res, "last_active": now})
                txn.update(target_ref, {"resources": target_res, "last_active": now})
                txn.delete(trade_ref)
                return (True, None)

            result = self._run_transaction(_txn)
            if result and result[0]:
                self.invalidate_bulk_cache("civilizations")
                self._notify_civ_write(proposer_id)
                self._notify_civ_write(target_id)
            return result
        except Exception as e:
            logger.error(f"execute_trade error: {e}")
            return (False, "error")

    # -------------------- DAILY QUESTS --------------------
    @staticmethod
    def _quest_doc_id(user_id, day):
        return f"{user_id}_{day}"

    def get_daily_quest_state(self, user_id, day):
        """{"counters": {...}, "claimed": [...]} for one user/day ({}-safe)."""
        try:
            doc = self.client.collection("daily_quests").document(
                self._quest_doc_id(str(user_id), day)).get()
            if doc.exists:
                data = doc.to_dict() or {}
                return {"counters": data.get("counters") or {},
                        "claimed": data.get("claimed") or []}
        except Exception as e:
            logger.error(f"get_daily_quest_state error: {e}")
        return {"counters": {}, "claimed": []}

    def get_daily_quest_profile(self, user_id):
        try:
            doc = self.client.collection("daily_quest_profiles").document(str(user_id)).get()
            if doc.exists:
                return doc.to_dict() or {}
        except Exception as e:
            logger.error(f"get_daily_quest_profile error: {e}")
        return {}

    def increment_daily_quest_counters(self, user_id, day, counters):
        """Atomically bump today's quest counters (Firestore Increment)."""
        if not counters:
            return True
        try:
            ref = self.client.collection("daily_quests").document(
                self._quest_doc_id(str(user_id), day))
            ref.set({
                "user_id": str(user_id),
                "date": str(day),
                "counters": {c: firestore.Increment(1) for c in counters},
            }, merge=True)
            return True
        except Exception as e:
            logger.error(f"increment_daily_quest_counters error: {e}")
            return False

    def claim_daily_quests(self, user_id, day, quests):
        """Claim all completed, unclaimed quests for today, atomically.

        One transaction re-reads quest state + civ + streak profile,
        grants rewards (+ streak bonus on first claim of the day), and
        marks quests claimed — double-clicking the claim button or
        racing .questclaim cannot pay twice.
        Returns {"claimed": [ids], "reward": {...}, "streak": int,
        "streak_bonus": int} or None if the civ doesn't exist.
        """
        from bot.quests import evaluate_claims, next_streak
        from bot.wonders import scale_reward, wonder_buffs
        user_id, day = str(user_id), str(day)
        try:
            def _txn(txn):
                quest_ref = self.client.collection("daily_quests").document(
                    self._quest_doc_id(user_id, day))
                civ_ref = self.client.collection("civilizations").document(user_id)
                profile_ref = self.client.collection("daily_quest_profiles").document(user_id)
                quest_doc = quest_ref.get(transaction=txn)
                civ_doc = civ_ref.get(transaction=txn)
                profile_doc = profile_ref.get(transaction=txn)
                if not civ_doc.exists:
                    return None
                state = (quest_doc.to_dict() or {}) if quest_doc.exists else {}
                state = {"counters": state.get("counters") or {},
                         "claimed": state.get("claimed") or []}
                claimable, reward = evaluate_claims(state, quests)
                profile = (profile_doc.to_dict() or {}) if profile_doc.exists else {}
                if not claimable:
                    return {"claimed": [], "reward": {},
                            "streak": int(profile.get("streak", 0)),
                            "streak_bonus": 0}
                civ_data = civ_doc.to_dict() or {}
                # Wonder quest buff scales quest rewards only, not the
                # streak bonus added below.
                wonder_quest_pct = wonder_buffs(civ_data)["quest_pct"]
                reward = scale_reward(reward, wonder_quest_pct)
                streak, bonus = next_streak(profile, day)
                if bonus:
                    reward["gold"] = reward.get("gold", 0) + bonus
                resources = dict(civ_data.get("resources") or {})
                for resource, amount in reward.items():
                    resources[resource] = resources.get(resource, 0) + amount
                now = _utc_now_iso()
                txn.update(civ_ref, {"resources": resources, "last_active": now})
                txn.set(quest_ref, {
                    "user_id": user_id,
                    "date": day,
                    "counters": state["counters"],
                    "claimed": state["claimed"] + claimable,
                }, merge=True)
                txn.set(profile_ref, {
                    "streak": streak,
                    "last_claim_date": day,
                    "total_claimed": int(profile.get("total_claimed", 0)) + len(claimable),
                }, merge=True)
                return {"claimed": claimable, "reward": reward,
                        "streak": streak, "streak_bonus": bonus,
                        "wonder_quest_pct": wonder_quest_pct}

            result = self._run_transaction(_txn)
            if result and result.get("claimed"):
                self.invalidate_bulk_cache("civilizations")
                self._notify_civ_write(user_id)
            return result
        except Exception as e:
            logger.error(f"claim_daily_quests error: {e}")
            return None

    # -------------------- ACHIEVEMENTS --------------------
    def get_achievements(self, user_id):
        """{achievement_id: unlocked_at_iso} for one user ({}-safe)."""
        try:
            doc = self.client.collection("achievements").document(
                str(user_id)).get()
            if doc.exists:
                return dict((doc.to_dict() or {}).get("unlocked") or {})
        except Exception as e:
            logger.error(f"get_achievements error: {e}")
        return {}

    def unlock_achievements(self, user_id, candidates):
        """Unlock candidate achievements idempotently, granting gold once.

        candidates: iterable of achievement dicts (id + reward_gold).
        One transaction re-reads the unlocked set + civ, so racing
        checks (command hook + .achievements) can't pay twice.
        Returns list of newly unlocked achievement dicts.
        """
        user_id = str(user_id)
        candidates = [c for c in (candidates or []) if c.get("id")]
        if not candidates:
            return []
        try:
            def _txn(txn):
                ach_ref = self.client.collection("achievements").document(user_id)
                civ_ref = self.client.collection("civilizations").document(user_id)
                ach_doc = ach_ref.get(transaction=txn)
                civ_doc = civ_ref.get(transaction=txn)
                if not civ_doc.exists:
                    return []
                unlocked = dict(
                    ((ach_doc.to_dict() or {}).get("unlocked") or {})
                    if ach_doc.exists else {})
                newly = [c for c in candidates if c["id"] not in unlocked]
                if not newly:
                    return []
                now = _utc_now_iso()
                for ach in newly:
                    unlocked[ach["id"]] = now
                reward = sum(int(a.get("reward_gold", 0)) for a in newly)
                civ_data = civ_doc.to_dict() or {}
                resources = dict(civ_data.get("resources") or {})
                resources["gold"] = resources.get("gold", 0) + reward
                txn.set(ach_ref, {"user_id": user_id, "unlocked": unlocked},
                        merge=True)
                txn.update(civ_ref, {"resources": resources,
                                     "last_active": now})
                return newly

            newly = self._run_transaction(_txn) or []
            if newly:
                self.invalidate_bulk_cache("civilizations")
                self._notify_civ_write(user_id)
            return newly
        except Exception as e:
            logger.error(f"unlock_achievements error: {e}")
            return []
