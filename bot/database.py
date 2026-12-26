import os
import json
import random
import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any, Tuple

import firebase_admin
from firebase_admin import credentials, firestore

from bot import config
from bot.cache import TTLCache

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
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()

def _parse_iso_to_utc(iso_string: str) -> Optional[datetime]:
    try:
        dt = datetime.fromisoformat(iso_string)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt
    except Exception:
        return None


# ────────────────────────────────────────────────────────────────
# DATABASE CLASS
# ────────────────────────────────────────────────────────────────

class Database:
    """Firestore database wrapper – complete implementation."""

    def __init__(self, db_path: str = "warbot.db", database_url: str = None,
                 client=None, cache_ttl=None):
        self.db_path = db_path  # kept for compatibility (exportdb etc.)
        if client is not None:
            # Injected client (tests / fakes): skip Firebase init entirely.
            self.client = client
        else:
            if not _init_firebase():
                raise RuntimeError("Firebase initialisation failed. Check credentials.")
            self.client = firestore.client()
            logger.info("Firestore database ready")
        if cache_ttl is None:
            try:
                cache_ttl = float(os.getenv("BULK_CACHE_TTL", "12"))
            except ValueError:
                cache_ttl = 12.0
        self._bulk_cache = TTLCache(cache_ttl)

    # ---- bulk-read cache ----
    def invalidate_bulk_cache(self, *keys):
        """Drop cached get_all_civilizations/get_all_territories results.

        Called by every write path in this class that touches those
        collections. Direct client writes elsewhere in cogs bypass it,
        but the short TTL bounds staleness there.
        """
        self._bulk_cache.invalidate(*keys)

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

    def full_reset(self) -> bool:
        """Delete all persistent game data for a new season."""
        collections = [
            "civilizations", "territories", "alliances", "wars", "peace_offers",
            "trade_requests", "alliance_invitations", "messages", "events",
            "territory_history", "industrial_revolutions", "unions", "navy",
            "airforce", "cards", "cooldowns", "daily_quests",
            "daily_quest_profiles", "achievements", "espionage",
            "choice_events", "seasons", "season_results",
            "tutorial_progress", "daily_streaks", "market_listings",
            "market_sellers", "prestige", "ceasefires",
            "auctions", "auction_sellers"
        ]
        try:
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
            self.invalidate_bulk_cache()
            logger.warning("FULL NEW-SEASON RESET completed")
            return True
        except Exception as e:
            logger.error(f"full_reset error: {e}")
            return False

    # -------------------- CIVILISATION CRUD --------------------
    def create_civilization(self, user_id: str, name: str, bonus_resources: Dict = None,
                            bonuses: Dict = None, hyper_item: str = None) -> bool:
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
            }
            doc_ref.set(data)
            self.invalidate_bulk_cache("civilizations")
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

            # Release owned territories
            civ_doc = civ_ref.get()
            if civ_doc.exists:
                civ_data = civ_doc.to_dict()
                if civ_data.get("owned_territories"):
                    for tname in civ_data["owned_territories"]:
                        self.client.collection("territories").document(tname).delete()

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
            ]:
                for doc in self.client.collection(col_name).where(sender_field, "==", user_id).stream():
                    batch.delete(doc.reference)
                for doc in self.client.collection(col_name).where(recipient_field, "==", user_id).stream():
                    batch.delete(doc.reference)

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
            logger.error(f"get_civilization error for {user_id}: {e}")
            return None

    def update_civilization(self, user_id: str, updates: Dict[str, Any]) -> bool:
        try:
            updates = dict(updates)
            updates["last_active"] = _utc_now_iso()
            self.client.collection("civilizations").document(user_id).update(updates)
            self.invalidate_bulk_cache("civilizations")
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

    # -------------------- GENERIC DOCUMENT HELPERS --------------------
    def create_document(self, collection, data):
        """Create a doc with auto id; returns the id (or None)."""
        try:
            ref = self.client.collection(collection).document()
            ref.set(data)
            return ref.id
        except Exception as e:
            logger.error(f"create_document {collection} error: {e}")
            return None

    def update_document(self, collection, doc_id, updates):
        try:
            self.client.collection(collection).document(str(doc_id)).update(updates)
            return True
        except Exception as e:
            logger.error(f"update_document {collection}/{doc_id} error: {e}")
            return False

    def delete_document(self, collection, doc_id):
        try:
            self.client.collection(collection).document(str(doc_id)).delete()
            return True
        except Exception as e:
            logger.error(f"delete_document {collection}/{doc_id} error: {e}")
            return False

    def find_alliance_for_user(self, user_id):
        """First alliance containing user_id, as dict with id, or None."""
        try:
            for doc in (self.client.collection("alliances")
                        .where("members", "array_contains", str(user_id))
                        .stream()):
                data = doc.to_dict() or {}
                data["id"] = doc.id
                return data
        except Exception as e:
            logger.error(f"find_alliance_for_user error: {e}")
        return None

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
    def conquer_territory(self, victor_id: str, loser_id: str, territory_name: str) -> bool:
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

                now = _utc_now_iso()
                if territory_name in loser_territories:
                    loser_territories.remove(territory_name)
                if territory_name not in victor_territories:
                    victor_territories.append(territory_name)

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
        return None

    def get_all_territories(self) -> Dict[str, Any]:
        cached = self._bulk_cache.get("territories")
        if cached is not None:
            return cached
        result = {}
        for doc in self.client.collection("territories").stream():
            result[doc.id] = doc.to_dict()
        return self._bulk_cache.set("territories", result)

    # -------------------- NAVY --------------------
    def get_navy(self, user_id: str) -> Dict[str, int]:
        doc = self.client.collection("navy").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            return {
                "frigate": data.get("frigate", 0),
                "destroyer": data.get("destroyer", 0),
                "battleship": data.get("battleship", 0),
                "aircraft_carrier": data.get("aircraft_carrier", 0),
                "submarine": data.get("submarine", 0),
            }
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
            return {
                "fighter": data.get("fighter", 0),
                "attacker": data.get("attacker", 0),
                "bomber": data.get("bomber", 0),
            }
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
            ts = (timestamp or datetime.now(timezone.utc)).replace(tzinfo=None).isoformat()
            self.client.collection("civilizations").document(user_id) \
                .collection("cooldowns").document(command) \
                .set({"last_used_at": ts})
            return True
        except Exception as e:
            logger.error(f"set_command_cooldown error: {e}")
            return False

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
    def get_all_civilizations(self) -> List[Dict[str, Any]]:
        cached = self._bulk_cache.get("civilizations")
        if cached is not None:
            return cached
        try:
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
            return self._bulk_cache.set("civilizations", civs)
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
                if exp_dt and exp_dt <= datetime.now(timezone.utc).replace(tzinfo=None):
                    self.client.collection("alliance_proposals").document(str(proposal_id)).delete()
                    return None
            return data
        except Exception as e:
            logger.error(f"get_alliance_proposal error: {e}")
            return None

    def get_alliance_proposals_for_user(self, user_id: str) -> list:
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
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
                if exp_dt and exp_dt <= datetime.now(timezone.utc).replace(tzinfo=None):
                    self.client.collection("trade_proposals").document(str(proposal_id)).delete()
                    return None
            return data
        except Exception as e:
            logger.error(f"get_trade_proposal error: {e}")
            return None

    def get_trade_proposals_for_user(self, user_id: str) -> list:
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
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

    def get_recent_events(self, limit: int = 50) -> List[Dict[str, Any]]:
        try:
            docs = self.client.collection("events") \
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
                "expires_at": (datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=1)).isoformat(),
            })
            return True
        except Exception as e:
            logger.error(f"create_trade_request error: {e}")
            return False

    def get_trade_requests(self, user_id: str) -> List[Dict]:
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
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
                if exp_dt and exp_dt <= datetime.now(timezone.utc).replace(tzinfo=None):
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
                "expires_at": (datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=1)).isoformat(),
            })
            return True
        except Exception as e:
            logger.error(f"create_alliance_invite error: {e}")
            return False

    def get_alliance_invites(self, user_id: str) -> List[Dict]:
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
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
                if exp_dt and exp_dt <= datetime.now(timezone.utc).replace(tzinfo=None):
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
                "expires_at": (datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(days=1)).isoformat(),
            })
            return True
        except Exception as e:
            logger.error(f"send_message error: {e}")
            return False

    def get_messages(self, user_id: str) -> List[Dict]:
        try:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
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
            doc_ref = self.client.collection("wars").document()
            doc_ref.set({
                "attacker_id": attacker_id,
                "defender_id": defender_id,
                "war_type": war_type,
                "declared_at": _utc_now_iso(),
                "ended_at": None,
                "result": "ongoing",
            })
            return doc_ref.id
        except Exception as e:
            logger.error(f"declare_war error: {e}")
            return None

    def get_wars(self, user_id: str = None, status: str = "ongoing") -> List[Dict]:
        try:
            docs = self.client.collection("wars").where("result", "==", status).stream()
            result = []
            for doc in docs:
                data = doc.to_dict()
                if user_id and data.get("attacker_id") != user_id and data.get("defender_id") != user_id:
                    continue
                atk = self.get_civilization(data.get("attacker_id", ""))
                dfd = self.get_civilization(data.get("defender_id", ""))
                data["attacker_name"] = atk["name"] if atk else "Unknown"
                data["defender_name"] = dfd["name"] if dfd else "Unknown"
                data["id"] = doc.id
                result.append(data)
            return result
        except Exception as e:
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
            expires = datetime.now(timezone.utc) + timedelta(hours=float(hours))
            doc_ref = self.client.collection("ceasefires").document()
            doc_ref.set({
                "civ_a": civ_a,
                "civ_b": civ_b,
                "created_at": _utc_now_iso(),
                "expires_at": expires.isoformat(),
            })
            return doc_ref.id
        except Exception as e:
            logger.error(f"create_ceasefire error: {e}")
            return None

    def _active_ceasefires(self) -> List[Dict]:
        now = datetime.now(timezone.utc)
        result = []
        for doc in self.client.collection("ceasefires").stream():
            data = doc.to_dict() or {}
            try:
                expires = datetime.fromisoformat(data.get("expires_at", ""))
                if expires.tzinfo is None:
                    expires = expires.replace(tzinfo=timezone.utc)
            except Exception:
                continue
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
            path = backup_path or f"firestore_backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            all_data = {}
            top_collections = [
                "alliances", "messages", "trade_requests", "events",
                "alliance_invitations", "territories", "territory_history",
                "wars", "peace_offers", "navy", "airforce", "military_tech",
                "training", "industrial_revolutions",
                "alliance_proposals", "trade_proposals"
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
                "alliance_proposals", "trade_proposals"
            ]
            for col_name in collections:
                docs = self.client.collection(col_name).stream()
                info[f"{col_name}_count"] = sum(1 for _ in docs)

            week_ago = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=7)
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
        self.invalidate_bulk_cache("civilizations")
        try:
            batch = self.client.batch()
            for uid, resources in resources_dict.items():
                ref = self.client.collection("civilizations").document(uid)
                batch.update(ref, {"resources": resources, "last_active": _utc_now_iso()})
            batch.commit()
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
            logger.info(f"Testing mode set to {enabled}")
            return True
        except Exception as e:
            logger.error(f"set_testing_mode error: {e}")
            return False

    def get_testing_mode(self) -> bool:
        try:
            doc = self.client.collection("config").document("testing_mode").get()
            if doc.exists:
                return doc.to_dict().get("enabled", False)
            return False
        except Exception as e:
            logger.error(f"get_testing_mode error: {e}")
            return False

    # -------------------- VICTORY CONDITIONS --------------------
    def get_victory_progress(self, user_id: str) -> Dict[str, Any]:
        """Get progress toward each victory condition."""
        civ = self.get_civilization(user_id)
        if not civ:
            return {}

        # Get all provinces
        all_provinces = set(self.get_all_territories().keys())
        total_provinces = len(all_provinces) if all_provinces else 1
        owned = set(self.get_player_territories(user_id))

        # --- Domination ---
        domination_progress = len(owned) / total_provinces if total_provinces > 0 else 0

        # --- Economic ---
        resources = civ.get('resources', {})
        gold = resources.get('gold', 0)
        citizens = civ.get('population', {}).get('citizens', 1)
        gdp_per_citizen = gold / citizens if citizens > 0 else 0

        # --- Diplomatic ---
        alliances = self.client.collection("alliances").where("members", "array_contains", user_id).stream()
        alliance_count = sum(1 for _ in alliances)
        alliance_score = 0
        for doc in self.client.collection("alliances").where("members", "array_contains", user_id).stream():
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
                "completed": len(owned) == total_provinces,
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
            return newly
        except Exception as e:
            logger.error(f"unlock_achievements error: {e}")
            return []
