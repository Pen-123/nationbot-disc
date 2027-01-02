import io
import random
import re
import logging
import asyncio
import time
from datetime import timedelta
from functools import wraps
from typing import Literal, Optional, Dict, Any

import discord as guilded
from discord import app_commands
from discord.ext import commands

from bot.utils import format_number, create_embed, utcnow, parse_iso_utc
from bot.views import AuthorOnlyView, ConfirmView, ProposalView
from bot import config

logger = logging.getLogger(__name__)

# ---- CONSTANTS ----
SHIP_TYPES = {
    "frigate": {"name": "Frigate", "cost_gold": config.MILITARY["ship_costs"]["frigate"]["gold"], "cost_wood": config.MILITARY["ship_costs"]["frigate"]["wood"], "cost_stone": config.MILITARY["ship_costs"]["frigate"]["stone"], "strength": 10, "counters": [], "weak_against": ["destroyer", "aircraft_carrier"], "description": "Light escort ship."},
    "destroyer": {"name": "Destroyer", "cost_gold": config.MILITARY["ship_costs"]["destroyer"]["gold"], "cost_wood": config.MILITARY["ship_costs"]["destroyer"]["wood"], "cost_stone": config.MILITARY["ship_costs"]["destroyer"]["stone"], "strength": 20, "counters": ["frigate", "submarine"], "weak_against": ["battleship"], "description": "Anti-submarine and anti-aircraft."},
    "battleship": {"name": "Battleship", "cost_gold": config.MILITARY["ship_costs"]["battleship"]["gold"], "cost_wood": config.MILITARY["ship_costs"]["battleship"]["wood"], "cost_stone": config.MILITARY["ship_costs"]["battleship"]["stone"], "strength": 40, "counters": ["destroyer", "submarine"], "weak_against": ["aircraft_carrier"], "description": "Heavily armed."},
    "aircraft_carrier": {"name": "Aircraft Carrier", "cost_gold": config.MILITARY["ship_costs"]["aircraft_carrier"]["gold"], "cost_wood": config.MILITARY["ship_costs"]["aircraft_carrier"]["wood"], "cost_stone": config.MILITARY["ship_costs"]["aircraft_carrier"]["stone"], "strength": 50, "counters": ["frigate", "destroyer", "submarine"], "weak_against": ["battleship"], "description": "Project power."},
    "submarine": {"name": "Submarine", "cost_gold": config.MILITARY["ship_costs"]["submarine"]["gold"], "cost_wood": config.MILITARY["ship_costs"]["submarine"]["wood"], "cost_stone": config.MILITARY["ship_costs"]["submarine"]["stone"], "strength": 15, "counters": ["battleship"], "weak_against": ["destroyer", "aircraft_carrier"], "description": "Stealth."}
}

PLANE_TYPES = {
    "fighter": {"name": "Fighter", "cost_gold": config.MILITARY["plane_costs"]["fighter"]["gold"], "cost_wood": config.MILITARY["plane_costs"]["fighter"]["wood"], "cost_stone": config.MILITARY["plane_costs"]["fighter"]["stone"], "range": 0, "strength": 15, "description": "Short-range air superiority."},
    "attacker": {"name": "Attacker", "cost_gold": config.MILITARY["plane_costs"]["attacker"]["gold"], "cost_wood": config.MILITARY["plane_costs"]["attacker"]["wood"], "cost_stone": config.MILITARY["plane_costs"]["attacker"]["stone"], "range": 1, "strength": 25, "description": "Medium-range ground attack."},
    "bomber": {"name": "Bomber", "cost_gold": config.MILITARY["plane_costs"]["bomber"]["gold"], "cost_wood": config.MILITARY["plane_costs"]["bomber"]["wood"], "cost_stone": config.MILITARY["plane_costs"]["bomber"]["stone"], "range": 2, "strength": 40, "description": "Long-range heavy bomber."}
}

TRAINING_LEVELS = [1.0, 1.5, 2.0, 3.0]
MAX_BOOSTED_SOLDIERS = 300
MAX_TRAIN_AMOUNT = 10_000
MAX_BUILD_AMOUNT = 1_000
PEACE_OFFER_TTL_HOURS = 24


def _user_locked(func):
    """Serialize one player's mutating military commands (economy
    precedent): a double-invoke can't pass the same balance/cooldown
    check twice and spend/attack twice."""
    @wraps(func)
    async def wrapper(self, ctx, *args, **kwargs):
        locks = getattr(getattr(self, "bot", None), "user_locks", None)
        if locks is None:
            return await func(self, ctx, *args, **kwargs)
        async with locks.lock(str(ctx.author.id)):
            return await func(self, ctx, *args, **kwargs)
    return wrapper



class _AttackAgainCtx:
    """Minimal ctx shim so the Attack-again button can re-run the real
    .attack command (all guards/cooldown/costs re-checked there).
    Sends go to the interaction followup channel."""

    def __init__(self, interaction):
        self.author = interaction.user
        self.guild = getattr(interaction, "guild", None)
        self.channel = getattr(interaction, "channel", None)
        self._interaction = interaction

    async def send(self, content=None, **kwargs):
        return await self._interaction.followup.send(
            content=content, **kwargs)


class AttackAgainView(AuthorOnlyView):
    """⚔️ Attack again — same target, level and tactic as the battle
    just fought, so province grinding is one click per battle instead
    of retyping the command. Author-only; one use per button (the new
    battle result carries a fresh button); the 5s attack cooldown and
    every guard (war state, union, ceasefire, ally, range, costs) are
    re-checked by the real attack command, so a war that ended or a
    target that fell just gets the normal refusal message."""

    def __init__(self, cog, author_id, target_name, level, tactic):
        super().__init__(author_id, timeout=300,
                         deny_message="That's not your battle — run "
                                      "`.attack` yourself.")
        self.cog = cog
        self.target_name = target_name
        self.level = level
        self.tactic = tactic
        self.used = False
        self.attack_button.label = (
            f"Attack again — {target_name} (level {level}, {tactic})"
        )[:80]

    @guilded.ui.button(label="Attack again",
                       style=guilded.ButtonStyle.danger, emoji="⚔️")
    async def attack_button(self, interaction, button):
        if self.used:
            await interaction.response.send_message(
                "Already used — use the button on the latest battle "
                "result.", ephemeral=True)
            return
        self.used = True
        self.disable_all()
        await interaction.response.defer()
        try:
            await interaction.edit_original_response(view=self)
        except Exception:
            pass
        await self.cog.attack_civilization.callback(
            self.cog, _AttackAgainCtx(interaction),
            target=self.target_name, level=self.level,
            tactic=self.tactic)


AUTOATTACK_MAX_ATTACKS = 12
AUTOATTACK_INTERVAL_SECONDS = 30
AUTOATTACK_MAX_MINUTES = 30


class _AutoAttackCtx:
    """Ctx shim: auto-attack runs the REAL .attack each cycle
    (guards/cooldown/costs re-checked), output to the channel."""

    def __init__(self, author, channel, guild=None):
        self.author = author
        self.channel = channel
        self.guild = guild
        self.messages = []

    async def send(self, content=None, **kwargs):
        self.messages.append(str(content or ""))
        if self.channel is not None:
            return await self.channel.send(content=content,
                                           **kwargs)
        return None


class AutoAttackView(AuthorOnlyView):
    def __init__(self, cog, author_id):
        super().__init__(author_id, timeout=1800,
                         deny_message="That's not your auto-attack.")
        self.cog = cog

    @guilded.ui.button(label="Stop auto-attack",
                       style=guilded.ButtonStyle.danger, emoji="🛑")
    async def stop_button(self, interaction, button):
        stopped = self.cog._stop_autoattack(
            str(interaction.user.id))
        await interaction.response.send_message(
            "🛑 Auto-attack stopped." if stopped
            else "No auto-attack running.", ephemeral=True)

    @guilded.ui.button(label="Status",
                       style=guilded.ButtonStyle.secondary, emoji="📊")
    async def status_button(self, interaction, button):
        await interaction.response.send_message(
            self.cog._autoattack_status(
                str(interaction.user.id)), ephemeral=True)


class MilitaryCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self.civ_manager = bot.civ_manager
        self.cooldowns = {}
        self.blockades = {}
        self._autoattacks = {}  # uid -> {task,state...}
        self._blockade_cleanup_task = None

    async def cog_load(self):
        self._blockade_cleanup_task = asyncio.create_task(self._cleanup_blockades())

    async def cog_unload(self):
        if self._blockade_cleanup_task:
            self._blockade_cleanup_task.cancel()
        for entry in list(self._autoattacks.values()):
            entry["task"].cancel()
        self._autoattacks.clear()

    async def _cleanup_blockades(self):
        await self.bot.wait_until_ready()
        while not self.bot.is_closed():
            await asyncio.sleep(60)
            try:
                now = utcnow()
                expired = [uid for uid, data in self.blockades.items() if data["expires"] <= now]
                for uid in expired:
                    del self.blockades[uid]
                    logger.info(f"Blockade against {uid} expired.")
            except Exception:
                logger.exception("blockade cleanup error")

    # ---- Firestore helpers ----
    def _get_navy(self, user_id: str) -> Dict[str, int]:
        return self.db.get_navy(user_id)

    def _update_navy(self, user_id: str, updates: Dict[str, int]) -> bool:
        return self.db.update_navy(user_id, updates)

    def _get_airforce(self, user_id: str) -> Dict[str, int]:
        return self.db.get_airforce(user_id)

    def _update_airforce(self, user_id: str, updates: Dict[str, int]) -> bool:
        return self.db.update_airforce(user_id, updates)

    def _get_military_tech(self, user_id: str) -> Dict[str, int]:
        return self.db.get_military_tech(user_id)

    def _update_military_tech(self, user_id: str, updates: Dict[str, int]) -> bool:
        return self.db.update_military_tech(user_id, updates)

    def _get_training(self, user_id: str) -> Dict[str, int]:
        return self.db.get_training(user_id)

    def _update_training(self, user_id: str, updates: Dict[str, int]) -> bool:
        return self.db.update_training(user_id, updates)

    def _get_border_info(self, user_id: str) -> Dict[str, Any]:
        doc = self.db.client.collection("borders").document(user_id).get()
        if doc.exists:
            data = doc.to_dict()
            return {
                "has_border": data.get("has_border", False),
                "border_strength": data.get("border_strength", 0),
                "border_soldiers": data.get("border_soldiers", 0),
            }
        return {"has_border": False, "border_strength": 0, "border_soldiers": 0}

    def _update_border(self, user_id: str, updates: Dict[str, Any]) -> bool:
        try:
            doc_ref = self.db.client.collection("borders").document(user_id)
            doc = doc_ref.get()
            if doc.exists:
                current = doc.to_dict()
                for k, v in updates.items():
                    current[k] = v
                doc_ref.set(current)
            else:
                doc_ref.set(updates)
            return True
        except Exception as e:
            logger.error(f"_update_border error for {user_id}: {e}")
            return False

    def _check_war(self, attacker_id: str, defender_id: str) -> bool:
        """At war = opposite sides of an ongoing war, counting
        coalition co-belligerents (bot/coalition.py)."""
        wars = self.db.get_wars(status="ongoing", resolve_names=False)
        for war in wars:
            a = str(war.get("attacker_id"))
            d = str(war.get("defender_id"))
            if (a == str(attacker_id) and d == str(defender_id)) or (a == str(defender_id) and d == str(attacker_id)):
                return True
        try:
            from bot import coalition as _coal
            return _coal.war_between(self.db, attacker_id,
                                     defender_id) is not None
        except Exception:
            logger.exception("coalition war check failed")
            return False

    def _territories_of(self, civ, user_id):
        """Owned provinces (union-wide), DB-authoritative."""
        provinces = set((civ or {}).get("owned_territories") or [])
        try:
            provinces |= set(self.db.get_player_territories(
                str(user_id)) or [])
        except Exception:
            pass
        for member in self._union_members(civ, user_id):
            if str(member) != str(user_id):
                try:
                    provinces |= set(self.db.get_player_territories(
                        str(member)) or [])
                except Exception:
                    pass
        return sorted(provinces)

    def _do_attackers_border_defender(self, attacker_id, defender_id):
        from bot import adjacency
        return adjacency.borders(
            self.db.get_player_territories(str(attacker_id)),
            self.db.get_player_territories(str(defender_id)))

    def _front_land(self, civ, target_civ, user_id, target_id):
        """(my_side_land, enemy_side_land) for range + capture.

        Coalition/pact front: the whole side's border counts, so
        an ally's front is a real front — range, province pick
        and the campaign strategy gate must all see the same
        land, or an alliance attack passes range then captures
        nothing (no bordering province of your own)."""
        mine = self._territories_of(civ, user_id)
        theirs = self._territories_of(target_civ, target_id)
        # Coalition front: a co-belligerent may attack along the
        # whole side's border (ally's front counts).
        try:
            from bot import coalition as _coal
            found = _coal.war_between(self.db, user_id, target_id)
            if found:
                war, coalitions = found
                principal = _coal.side_principal(
                    war, coalitions, user_id)
                sides = _coal.war_sides(war, coalitions)
                for member in sides.get(principal, []):
                    if str(member) != str(user_id):
                        mine = sorted(set(mine) | set(
                            self.db.get_player_territories(
                                str(member)) or []))
                enemy_principal = next(
                    (p for p in sides if p != principal), None)
                for member in sides.get(enemy_principal, []):
                    if str(member) != str(target_id):
                        theirs = sorted(set(theirs) | set(
                            self.db.get_player_territories(
                                str(member)) or []))
            # Pact front: whole pact sides count, including
            # members with no coalition doc (legacy/mid-war).
            from bot import alliance_wars as _aw
            rel = _aw.relation(self.db, user_id, target_id)
            if rel:
                aw, my_side = rel
                aw_sides = _aw.sides(self.db, aw)
                enemy_side = ("defender" if my_side == "attacker"
                              else "attacker")
                for member in aw_sides[my_side]:
                    if str(member) != str(user_id):
                        mine = sorted(set(mine) | set(
                            self.db.get_player_territories(
                                str(member)) or []))
                for member in aw_sides[enemy_side]:
                    if str(member) != str(target_id):
                        theirs = sorted(set(theirs) | set(
                            self.db.get_player_territories(
                                str(member)) or []))
        except Exception:
            pass
        return mine, theirs

    def _range_check(self, civ, target_civ, user_id, target_id, kind):
        """(ok, message) adjacency/range gate for hostile actions."""
        from bot import adjacency
        mine, theirs = self._front_land(
            civ, target_civ, user_id, target_id)
        has_navy = False
        try:
            has_navy = sum((self._get_navy(str(user_id))
                            or {}).values()) > 0
        except Exception:
            pass
        from bot.port import has_port as _has_port
        ok, _reason = adjacency.range_ok(
            kind, mine, theirs, has_navy=has_navy,
            has_port=_has_port(civ))
        if ok:
            return True, None
        name = target_civ.get("name", "them")
        step, path = adjacency.nearest_approach(mine, theirs)
        route = " → ".join(path[1:4]) if path and len(path) > 1 else ""
        hint = (f" Nearest approach: expand toward them"
                f"{' via **' + route + '**' if route else ''}"
                f"{' — start with `.expand ' + step + '`' if step else ''}."
                if kind in ("land", "declare") else
                " Get closer (expand toward them) or use a longer-"
                "range arm once in range.")
        if kind in ("naval", "blockade"):
            msg = (f"🚢 **{name}** is out of naval range — your fleet "
                   f"can't teleport across the map.{hint} "
                   f"Nothing was charged.")
        elif kind == "air":
            msg = (f"✈️ **{name}** is out of air range — planes can't "
                   f"reach that far.{hint} Nothing was charged.")
        else:
            if _reason == "sea crossing needs a navy":
                msg = (f"🚢 **{name}** is across the sea — overseas "
                       "capture needs a NAVY for a naval landing "
                       "(`.buildship frigate 1`, then "
                       f"`.attack {name} 5 naval`), or build a "
                       "⚓ port (`.buildport`, 5,000 gold one-time) "
                       "to attack overseas anywhere. Air force can "
                       "only kill soldiers, never capture land. "
                       "Nothing was charged.")
            else:
                msg = (f"🗺️ You don't land-border **{name}** — land "
                       "capture needs a shared land border; overseas "
                       "needs a navy + coastal target, or a ⚓ port "
                       "(`.buildport`, 5,000 gold one-time) to "
                       "attack anywhere."
                       f"{hint} Nothing was charged.")
        return False, msg

    def _has_completed_industrial(self, user_id: str) -> bool:
        data = self.db.get_industrial_revolution(user_id)
        return data and data.get("completed", False) == 1

    def _calculate_military_strength(self, civ: dict, navy_counts: dict = None,
                                     air_counts: dict = None, training: dict = None) -> float:
        tech = self._get_military_tech(civ['user_id'])
        ground_tech = tech.get("ground_tech", 1)
        naval_tech = tech.get("naval_tech", 1)
        air_tech = tech.get("air_tech", 1)

        if training is None:
            training = self._get_training(civ['user_id'])
        training_level = training.get("level", 0)
        multiplier = TRAINING_LEVELS[training_level] if training_level < len(TRAINING_LEVELS) else 1.0

        soldiers = civ['military']['soldiers']
        boosted_count = min(soldiers, MAX_BOOSTED_SOLDIERS)
        normal_count = soldiers - boosted_count
        effective_soldiers = normal_count + (boosted_count * multiplier)
        # Ground tech matters (+15%/level, shared with .tactics
        # sim + bot strength): it was fetched and ignored, so a
        # tech-1 and tech-10 army hit identically.
        from bot.battle_tactics import ground_tech_mult
        ground_power = effective_soldiers * 10 \
            * ground_tech_mult(ground_tech)

        spies = civ['military']['spies']
        spy_power = spies * 5

        if navy_counts is None:
            navy_counts = self._get_navy(civ['user_id'])
        navy_power = sum(count * SHIP_TYPES.get(st, {}).get("strength", 0) * naval_tech
                         for st, count in navy_counts.items())

        if air_counts is None:
            air_counts = self._get_airforce(civ['user_id'])
        air_power = sum(count * PLANE_TYPES.get(pt, {}).get("strength", 0) * air_tech
                        for pt, count in air_counts.items())

        territory_bonus = civ['territory']['land_size'] / 10000
        return ground_power + spy_power + navy_power + air_power + territory_bonus

    def _get_naval_strength(self, user_id: str) -> float:
        navy = self._get_navy(user_id)
        tech = self._get_military_tech(user_id)
        naval_tech = tech.get("naval_tech", 1)
        total = 0
        for ship_type, count in navy.items():
            stats = SHIP_TYPES.get(ship_type)
            if stats:
                total += count * stats["strength"] * naval_tech
        return total

    def _get_air_strength(self, user_id: str) -> float:
        air = self._get_airforce(user_id)
        tech = self._get_military_tech(user_id)
        air_tech = tech.get("air_tech", 1)
        total = 0
        for plane_type, count in air.items():
            stats = PLANE_TYPES.get(plane_type)
            if stats:
                total += count * stats["strength"] * air_tech
        return total

    def _extract_user_id(self, input_str: str) -> str:
        if not input_str:
            return None
        if input_str.startswith('<@') and input_str.endswith('>'):
            inner = input_str[2:-1].lstrip('!').strip()
            if inner:
                return inner
        if input_str.isalnum() and len(input_str) >= 6:
            return input_str
        m = re.search(r'[A-Za-z0-9]{6,}', input_str)
        return m.group(0) if m else None

    async def _get_member_from_mention(self, ctx, mention: str):
        if mention is None:
            return None
        if hasattr(mention, "id"):
            return mention
        try:
            if ctx.message.mentions:
                for m in ctx.message.mentions:
                    if str(m.id) == self._extract_user_id(mention):
                        return m
                return ctx.message.mentions[0]
        except Exception:
            pass
        try:
            converter = commands.MemberConverter()
            return await converter.convert(ctx, mention)
        except Exception:
            pass
        user_id = self._extract_user_id(mention)
        if user_id:
            try:
                return await ctx.guild.fetch_member(user_id)
            except Exception:
                pass
        return None

    def _check_cooldown(self, user_id: str, command: str, seconds: int) -> bool:
        key = f"{user_id}_{command}"
        now = utcnow()
        if key in self.cooldowns and now < self.cooldowns[key]:
            return False
        self.cooldowns[key] = now + timedelta(seconds=seconds)
        return True

    def _start_cooldown(self, user_id: str, command: str, seconds: int):
        if seconds > 0:
            self.cooldowns[f"{user_id}_{command}"] = (
                utcnow() + timedelta(seconds=seconds))

    async def _cooldown_blocked(self, ctx, user_id, command, label):
        """True (and messaged) if still cooling down. Checking never
        starts the cooldown — failed/invalid attempts used to burn it;
        commands call _start_cooldown only once the action proceeds."""
        remaining = self._get_cooldown_remaining(user_id, command)
        if remaining <= 0:
            return False
        wait = (f"{remaining // 60}m {remaining % 60}s"
                if remaining >= 60 else f"{remaining}s")
        await ctx.send(f"⏳ Please wait {wait} before {label} again!")
        return True

    def _attack_again_view(self, ctx, defender_civ, level, tactic_ctx):
        """Attack-again button for a battle result, or None when the
        target has fallen (no provinces left) / no tactic context."""
        if not tactic_ctx:
            return None
        captured = tactic_ctx.get("captured") or []
        def_land = tactic_ctx.get("def_land") or []
        if def_land and len(def_land) - len(captured) <= 0:
            return None  # target fallen — nothing to attack again
        return AttackAgainView(
            self, ctx.author.id, defender_civ.get("name"),
            level, tactic_ctx.get("tactic") or "frontal")

    @staticmethod
    def _union_members(civ, own_id):
        members = [str(m) for m in
                   ((civ or {}).get("union") or {}).get("members") or []]
        return (members if len(members) >= 2 and str(own_id) in members
                else [str(own_id)])

    def _same_union(self, civ, target_civ, user_id, target_id):
        return bool(set(self._union_members(civ, user_id))
                    & set(self._union_members(target_civ, target_id)))

    @staticmethod
    def _nation(civ, member=None):
        """'Name (@username)' when a username is known, else 'Name'.
        Bot countries get their 🤖 tier label."""
        from bot import bot_countries as _bc
        if _bc.is_bot(civ):
            return _bc.bot_label(civ)
        name = (civ or {}).get("name") or "Unknown"
        username = (getattr(member, "name", None)
                    or (civ or {}).get("discord_username"))
        return f"{name} (@{username})" if username else name

    async def _resolve_target(self, raw, for_user_id=None):
        """Member / <@id> / nation name -> (member_like, target_id).
        Bot countries have no Discord user, so they are targeted by
        nation name: .declare Kingdom of Prussia / .attack Kingdom of Prussia 5."""
        from bot import bot_countries as bc
        if raw is None:
            return None, None
        if hasattr(raw, "id"):
            return raw, str(raw.id)
        target_id, civ = await asyncio.to_thread(
            bc.resolve_target, self.db, raw,
            for_user_id=for_user_id)
        if not target_id:
            return None, None
        if civ is not None and bc.is_bot(civ):
            return bc._BotMember(civ), target_id
        member = None
        guild = getattr(self.bot, "get_user", None)
        if guild is not None and target_id.isdigit():
            member = self.bot.get_user(int(target_id))
        if member is None:
            civ = civ or await self.bot.aciv.get_civilization(target_id)
            if civ is not None:
                member = bc._BotMember(civ)
        return member, target_id

    def _resolve_province_target(self, query):
        """'central mexico' -> (province, owner_id) or (None,None).
        Exact bare/full name wins; unique fragment otherwise —
        ambiguous fragments never guess a province."""
        from bot import province_campaign as _pc
        from bot.regions import ALL_PROVINCES
        q = _pc.normalize_province_query(query)
        if not q:
            return None, None
        exact = [pr for pr in ALL_PROVINCES
                 if _pc.normalize_province_query(pr) == q
                 or _pc.normalize_province_query(
                     pr.rsplit(" (", 1)[0]) == q]
        if len(exact) == 1:
            province = exact[0]
        else:
            matches = [pr for pr in ALL_PROVINCES
                       if _pc.province_matches(pr, q)]
            if len(matches) != 1:
                return None, None
            province = matches[0]
        owner = None
        try:
            owner = self.db.get_territory_owner(province)
        except Exception:
            owner = None
        if not owner:
            for civ in self.db.get_all_civilizations() or []:
                if province in (civ.get("owned_territories")
                                or []):
                    owner = civ.get("user_id")
                    break
        return (province, str(owner)) if owner else (None, None)

    async def _hostile_guard(self, ctx, civ, target_civ, user_id,
                             target_id, verb, require_war=True,
                             range_kind="land"):
        """Union + ceasefire (+ war-state) guard shared by every hostile
        command. Self/no-civ checks stay at the call site (messages
        differ per command). Returns True when the action may proceed."""
        if self._same_union(civ, target_civ, user_id, target_id):
            await ctx.send(
                f"🤝 **{target_civ.get('name', 'They')}** is in your union "
                f"— you can't {verb} your own union partner. "
                f"`.leave` the union first if you really mean it.")
            return False
        # War state first: a pact war puts you at war with EVERY
        # enemy pact member, and that relation overrides bilateral
        # ally / truce / ceasefire blocks between individual
        # members (otherwise half the enemy pact is untouchable).
        at_war = await asyncio.to_thread(
            self._check_war, user_id, target_id)
        # No friendly fire: coalition co-belligerents and alliance
        # allies are off-limits (break the alliance / leave the
        # coalition first if you really mean it).
        try:
            from bot import coalition as _coal
            same_side, allied = await asyncio.to_thread(
                lambda: (_coal.same_side(self.db, user_id, target_id),
                         _coal.are_allies(self.db, user_id, target_id,
                                          civ)))
        except Exception:
            same_side, allied = False, False
        if same_side and not at_war:
            await ctx.send(
                f"🤝 **{target_civ.get('name', 'They')}** fights on "
                f"your side of this war (coalition) — no friendly "
                f"fire. `.coalition leave` first if you really mean it.")
            return False
        if allied and not at_war:
            await ctx.send(
                f"🤝 **{target_civ.get('name', 'They')}** is your "
                f"ally — you can't {verb} an ally. `.break` the "
                f"alliance first if you really mean it.")
            return False
        # Post-peace truce (bot/bot_diplomacy.py): recorded on both
        # civ docs, blocks redeclaring/attacking until it expires.
        try:
            from bot import bot_diplomacy as _bd
            truce_until = _bd.truce_active(
                dict(civ or {}, user_id=user_id),
                dict(target_civ or {}, user_id=target_id))
        except Exception:
            truce_until = None
        if truce_until and not at_war:
            await ctx.send(
                f"🕊️ A truce with **{target_civ.get('name')}** is "
                f"in effect — you can't {verb} them until it "
                f"expires <t:{int(truce_until.timestamp())}:R>.")
            return False
        try:
            ceasefire = await self.bot.adb.get_active_ceasefire(
                user_id, target_id)
        except Exception:
            ceasefire = None
        if ceasefire and not at_war:
            expires = parse_iso_utc(ceasefire.get("expires_at"))
            when = (f" It expires <t:{int(expires.timestamp())}:R>."
                    if expires else "")
            await ctx.send(
                f"🕊️ A ceasefire with **{target_civ.get('name')}** is "
                f"active — no hostilities until it ends.{when}")
            return False
        if require_war and not at_war:
            await ctx.send(
                f"❌ You're not at war with **{target_civ.get('name')}** "
                f"— justify + declare first: `.justify "
                f"{target_civ.get('name')}` then `.declare "
                f"{target_civ.get('name')}`.")
            return False
        if require_war is False and at_war:
            await ctx.send(
                f"❌ You're already at war with "
                f"**{target_civ.get('name')}**! Use `.attack @user <level>` "
                f"or `.wars` for peace options.")
            return False
        if range_kind:
            ok, msg = await asyncio.to_thread(
                self._range_check, civ, target_civ, user_id,
                target_id, range_kind)
            if not ok:
                await ctx.send(msg)
                return False
        return True

    def _invalidate(self, *user_ids):
        """Drop cached civ copies after direct writes (manager + bulk)."""
        manager = getattr(self.bot, "civ_manager", None)
        invalidate = getattr(manager, "_invalidate_civ", None)
        for uid in user_ids:
            if callable(invalidate):
                invalidate(str(uid))
        bulk = getattr(self.db, "invalidate_bulk_cache", None)
        if callable(bulk):
            bulk("civilizations", "territories")

    def _get_cooldown_remaining(self, user_id: str, command: str) -> int:
        key = f"{user_id}_{command}"
        now = utcnow()
        if key in self.cooldowns and now < self.cooldowns[key]:
            remaining = int((self.cooldowns[key] - now).total_seconds())
            # Attack-family cooldowns dropped from minutes to seconds:
            # a timer started under the old values must never lock a
            # player out for minutes — cap what's left at the new
            # duration.
            cap = config.COOLDOWNS_SECONDS.get(command)
            if cap is not None:
                remaining = min(remaining, cap)
            return remaining
        return 0

    # ---- UPDATED: matches new civ.py returns ----
    async def check_civil_war_and_proceed(self, ctx, user_id: str) -> bool:
        """Returns True if the command should proceed, False if blocked by civil war.

        Economy cog handles the AI news + image on outbreak. Military just blocks
        the action if a real civil war is now active. Single-territory warnings
        pass through silently to avoid duplicating the economy embed.
        """
        try:
            result = (await self.bot.aciv.check_civil_war_risk(user_id))
            if not result:
                # Already at war? Block military actions.
                state = (await self.bot.aciv.get_civil_war_state(user_id))
                if state:
                    embed = create_embed(
                        "💥 CIVIL WAR IN PROGRESS",
                        "You cannot take military actions while your nation is at war with itself.\n"
                        "Use `.reclaim <territory>` to fight the rebels.",
                        guilded.Color.red()
                    )
                    await ctx.send(embed=embed)
                    return False
                return True

            if result.get("single_territory"):
                # Just a warning — don't spam, no block, no AI news
                return True

            # Real civil war just started — block this action
            state = result.get("state", {})
            embed = create_embed(
                "💥 CIVIL WAR ERUPTS!",
                f"Rebels have seized **{len(state.get('rebel_territories', []))} territories**.\n"
                f"Your military is in disarray — the action has been cancelled.\n\n"
                f"Use `.reclaim <territory>` to fight back. **+30% offensive bonus** applies.",
                guilded.Color.red()
            )
            await ctx.send(embed=embed)
            return False
        except Exception as e:
            logger.error(f"Error checking civil war for {user_id}: {e}")
            return True

    # =================================================================
    # TRAIN / DECLARE / ATTACK
    # =================================================================

    @commands.hybrid_command(name='train')
    @app_commands.describe(unit_type="Type of unit to train", amount="How many units to train")
    @app_commands.choices(unit_type=[
        app_commands.Choice(name="soldiers", value="soldiers"),
        app_commands.Choice(name="spies", value="spies"),
    ])
    @_user_locked
    async def train_soldiers(self, ctx, unit_type: Optional[Literal["soldiers", "spies"]] = None, amount: int = None):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("train", 2) * 60
            if await self._cooldown_blocked(ctx, user_id, 'train', 'training'):
                return

            if not unit_type:
                embed = create_embed("⚔️ Military Training", "Train units to strengthen your army!", guilded.Color.blue())
                embed.add_field(name="Available Units",
                                value=f"`soldiers` - Basic infantry ({config.MILITARY['train_cost_soldier_gold']} gold, {config.MILITARY['train_cost_soldier_food']} food each)\n"
                                      f"`spies` - Intelligence operatives ({config.MILITARY['train_cost_spy_gold']} gold, {config.MILITARY['train_cost_spy_food']} food each)",
                                inline=False)
                embed.add_field(name="Usage", value="`.train <unit_type> <amount>` — e.g. `.train soldiers 50` "
                                f"(1–{MAX_TRAIN_AMOUNT:,} at a time)", inline=False)
                await ctx.send(embed=embed)
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            unit_type = unit_type.lower()
            if unit_type not in ['soldiers', 'spies']:
                await ctx.send("❌ Invalid unit type! Choose 'soldiers' or 'spies'.")
                return
            if amount is None or amount < 1 or amount > MAX_TRAIN_AMOUNT:
                await ctx.send(f"❌ Amount must be 1–{MAX_TRAIN_AMOUNT:,}. "
                               f"Usage: `.train {unit_type} 50`")
                return

            if unit_type == 'soldiers':
                gold_cost = amount * config.MILITARY['train_cost_soldier_gold']
                food_cost = amount * config.MILITARY['train_cost_soldier_food']
            else:
                gold_cost = amount * config.MILITARY['train_cost_spy_gold']
                food_cost = amount * config.MILITARY['train_cost_spy_food']

            costs = {"gold": gold_cost, "food": food_cost}
            if not (await self.bot.aciv.can_afford(user_id, costs)):
                res = civ.get("resources") or {}
                await ctx.send(
                    f"❌ Not enough resources to train {amount:,} {unit_type} "
                    f"— nothing was charged.\n"
                    f"Need 🪙 {gold_cost:,} gold (you have {res.get('gold', 0):,}) "
                    f"and 🌾 {food_cost:,} food (you have {res.get('food', 0):,}).")
                return

            training_modifier = (await self.bot.aciv.get_ideology_modifier(user_id, "soldier_training_speed"))
            bonus_units = 0
            penalty_units = 0
            if training_modifier > 1.0:
                bonus_chance = (training_modifier - 1.0) * 0.5
                if random.random() < bonus_chance:
                    bonus_units = max(1, amount // 10)
                    amount += bonus_units
            elif training_modifier < 1.0:
                penalty_chance = (1.0 - training_modifier) * 0.5
                if random.random() < penalty_chance:
                    penalty_units = max(1, amount // 10)
                    amount = max(1, amount - penalty_units)

            before = (civ.get("military") or {}).get(unit_type, 0)
            if not (await self.bot.aciv.spend_resources(user_id, costs)):
                await ctx.send("❌ Training failed — you were **not** charged. Try again.")
                return
            if not (await self.bot.aciv.update_military(user_id, {unit_type: amount})):
                await self.bot.aciv.update_resources(user_id, costs)  # refund
                await ctx.send("❌ Training failed — your payment was refunded.")
                return
            self._start_cooldown(user_id, 'train', cooldown_seconds)
            self._invalidate(user_id)

            embed = create_embed(f"⚔️ Training Complete", f"**{civ['name']}** trained {format_number(amount)} {unit_type}: "
                                 f"**{before:,} → {before + amount:,}**.", guilded.Color.green())
            embed.add_field(name="Cost", value=f"🪙 {format_number(gold_cost)} Gold\n🌾 {format_number(food_cost)} Food", inline=True)
            if bonus_units > 0:
                embed.add_field(name="Bonus Units", value=f"🎉 Ideology bonus added {bonus_units} extra units!", inline=True)
            if penalty_units > 0:
                embed.add_field(name="Training Issues", value=f"⚠️ Ideology penalty lost {penalty_units} units during training", inline=True)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in train command: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction, current)

    @commands.hybrid_command(name='declare')
    @app_commands.describe(
        target="Nation name or @user to declare war on")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def declare_war(self, ctx, *, target: Optional[str] = None):
        """Declare war on a nation (dot: .declare <nation/@user>)."""
        try:
            if not target:
                await ctx.send("⚔️ **Declaration of War**\nUsage: `.declare @user` or `.declare <nation name>` (bot countries: `.bots`)\nNote: War must be declared before attacking, and can't be declared on your union partner or during a ceasefire.")
                return
            _raw_target = target
            target, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if target is None:
                # Province form: .attack central mexico 10 naval
                _prov, _owner = await asyncio.to_thread(
                    self._resolve_province_target, _raw_target)
                if _prov and _owner:
                    _kw["campaign_province"] = _prov
                    target, _tid = await self._resolve_target(
                        _owner, for_user_id=str(ctx.author.id))
                    if target is not None:
                        await ctx.send(
                            f"🎯 Targeting province **{_prov}** "
                            f"({tactic}, level {level}).")
            if target is None:
                from bot import bot_countries as _bc
                _hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, str(_raw_target))
                await ctx.send("❌ No civilization by that name — check `.bots` / `.leaderboard`." + _hint)
                return

            user_id = str(ctx.author.id)
            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You cannot declare war on yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send("❌ Target user doesn't have a civilization!")
                return

            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "declare war on",
                                             require_war=False,
                                             range_kind="land"):
                return

            if str(civ.get("puppet_of") or "") == str(target_id):
                await ctx.send("🎭 They're your overlord — use "
                               "`.independence` to revolt.")
                return
            if str(target_civ.get("puppet_of") or "") == str(user_id):
                await ctx.send("🎭 They're your puppet — they pay "
                               "you tribute, no declaring on them.")
                return
            # War justification (2026-12-28): no instant declare.
            # Puppet vs overlord uses .independence instead.
            from bot import war_goals as _wg
            _state, _entry, _left = _wg.justification_status(
                civ, target_id)
            if _state != "ready":
                if _state == "pending":
                    await ctx.send(
                        f"📜 Justification vs **{target_civ['name']}** "
                        f"still brewing — ready in **{_left}s**. "
                        f"Then `.declare {target_civ['name']}`.")
                else:
                    await ctx.send(
                        f"📜 You must justify first! Run `.justify "
                        f"{target_civ['name']}` and pick a goal "
                        f"(conquest / liberation / puppet) — takes "
                        f"1 minute, then `.declare "
                        f"{target_civ['name']}`.")
                return
            _goal = (_entry or {}).get("goal") or "conquest"

            war_id = await self.bot.adb.declare_war(
                user_id, target_id, "declared")
            if war_id:
                # Consume justification, stamp goal on war doc.
                _just = dict(civ.get("war_justifications") or {})
                # Tombstone, not pop: dict updates deep-merge in
                # the Turso shim, a popped key would stay "ready".
                _just[str(target_id)] = {
                    "goal": _goal,
                    "expires_at": "1970-01-01T00:00:00+00:00"}
                await self.bot.adb.update_civilization(
                    user_id, {"war_justifications": _just})
                await self.bot.adb.update_document(
                    "wars", war_id, {"war_goal": _goal})
            if not war_id:
                await ctx.send("❌ Declaring war failed — no war was started. Try again.")
                return
            # Debt betrayal: declaring on your lender.
            from bot import loans as _loans
            _betrayal = await asyncio.to_thread(
                _loans.war_on_lender, self.db, user_id, target_id)
            war_doc = await self.bot.adb.get_war(war_id) or {}
            war_name = war_doc.get("war_name") or "The War"
            (await self.bot.adb.log_event(user_id, "war_declaration", "War Declared",
                              f"{civ['name']} has declared war on {target_civ['name']}!"))

            embed = create_embed(f"⚔️ {war_name}!", f"**{self._nation(civ, ctx.author)}** has officially declared war on **{self._nation(target_civ, target)}** — historians will call it **{war_name}**. Watch it with `.warpreview {war_name}`.", guilded.Color.red())
            embed.add_field(name="Next Steps", value="You can now use `.attack <target> <level>` (1-10).", inline=False)
            if _betrayal.get("status") == "betrayal":
                embed.add_field(name="💀 DEBT BETRAYAL", value=f"You declared war on your lender! Debt spiked to **{_betrayal['owed']:,}g**, happiness -10, credit ruined, they hold a grievance.", inline=False)
            await ctx.send(embed=embed)
            try:
                await ctx.send(f"{target.mention} ⚔️ **{war_name.upper()}!** {civ['name']} (led by {ctx.author.display_name}) has declared war on your civilization!")
            except Exception:
                await ctx.send(f"⚔️ **WAR DECLARED!** {civ['name']} (led by {ctx.author.display_name}) has declared war on **{target_civ['name']}**!")
        except Exception as e:
            logger.error(f"Error declaring war: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='attack')
    @app_commands.describe(
        target="Nation name or @user to attack",
        level="Attack intensity (1-10, default 5)",
        tactic="frontal/flank/siege/blitz/guerrilla/naval/air",
        campaign_province="Campaign target province (optional)",
        campaign_strategy="Campaign strategy (optional)")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def attack_civilization(
            self, ctx, *, target: Optional[str] = None,
            level: Optional[int] = None,
            tactic: Optional[str] = None,
            campaign_province: Optional[str] = None,
            campaign_strategy: Optional[str] = None):
        """Attack a nation (dot: .attack <nation> [level] [tactic])."""
        _perf_t0 = time.monotonic()
        # Prefix form: .attack Napoleonic France 5 flank — the
        # keyword-only target swallows the rest, trailing
        # level/tactic are parsed off the string.  Slash form
        # passes level/tactic as their own options.
        from bot import battle_tactics as _bt
        _kw = {"campaign_province": campaign_province,
               "campaign_strategy": campaign_strategy}
        tactic = _bt.normalize_tactic(tactic) or "frontal"
        if isinstance(level, str) and level.isdigit():
            level = int(level)
        if not isinstance(level, int):
            level = 5
        if isinstance(target, str):
            _tokens, _lvl, _tac = _bt.parse_attack_args(
                target.split())
            target = " ".join(_tokens)
            if _lvl and level == 5:
                level = _lvl
            if _tac and tactic == "frontal":
                tactic = _tac
        try:
            user_id = str(ctx.author.id)
            # Riding with rebels: .attack means rebel attack.
            _me = await self.bot.aciv.get_civilization(user_id)
            if (_me or {}).get("rebel_volunteer"):
                await ctx.send(
                    "🏴 You're with the rebels — attack as them: "
                    "`.rebels attack` (or `.return` home first, "
                    "then `.attack <nation>`)")
                return
            cooldown_seconds = config.cooldown_seconds("attack")
            if await self._cooldown_blocked(ctx, user_id, 'attack', 'attacking'):
                return

            if not target:
                await ctx.send("⚔️ **Direct Attack**\nUsage: `.attack <nation/@user> [level 1-10] [tactic]` — e.g. `.attack Kingdom of Prussia 5 flank`\nTactics: frontal, flank, siege, blitz, guerrilla, naval, air (matrix: `.tactics`). Winning captures ONE bordering province. War must be declared first!")
                return
            _raw_target = target
            target, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if target is None:
                # Province form: .attack central mexico 10 naval
                _prov, _owner = await asyncio.to_thread(
                    self._resolve_province_target, _raw_target)
                if _prov and _owner:
                    _kw["campaign_province"] = _prov
                    target, _tid = await self._resolve_target(
                        _owner, for_user_id=str(ctx.author.id))
                    if target is not None:
                        await ctx.send(
                            f"🎯 Targeting province **{_prov}** "
                            f"({tactic}, level {level}).")
            if target is None:
                from bot import bot_countries as _bc
                _hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, str(_raw_target))
                await ctx.send("❌ No civilization by that name — check `.bots` / `.leaderboard`." + _hint)
                return
            if level < 1 or level > 10:
                await ctx.send("❌ Attack level must be between 1 and 10!")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return
            if civ['military']['soldiers'] < 10:
                await ctx.send("❌ You need at least 10 soldiers to launch an attack!")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You cannot attack yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send("❌ Target user doesn't have a civilization!")
                return

            if not await self._hostile_guard(
                    ctx, civ, target_civ, user_id, target_id, "attack",
                    range_kind=("naval" if tactic == "naval" else
                                "air" if tactic == "air" else "land")):
                return

            # HyperItem flags (previously placebos — set by .luckystrike /
            # .fakeflag / .glitch_protocol but never read anywhere).
            # Consume them now that the attack is definitely launching;
            # effects are applied below / after resolution.
            lucky_crit = bool((civ.get('bonuses') or {})
                              .get('next_action_critical'))
            if lucky_crit:
                bonuses = dict(civ.get('bonuses') or {})
                bonuses['next_action_critical'] = False
                await self.bot.adb.update_civilization(
                    user_id, {"bonuses": bonuses})
            atk_flags = dict(civ.get('hyperitem_flags') or {})
            decoy_id = atk_flags.get('decoy_banner_attacker')
            decoy_name = atk_flags.get('decoy_banner_attacker_name')
            if decoy_id:
                atk_flags['decoy_banner_attacker'] = None
                atk_flags['decoy_banner_attacker_name'] = None
                await self.bot.adb.update_civilization(
                    user_id, {"hyperitem_flags": atk_flags})
            def_flags = dict(target_civ.get('hyperitem_flags') or {})
            glitch_active = bool(def_flags.get('glitch_protocol_active'))
            if glitch_active:
                def_flags['glitch_protocol_active'] = None
                await self.bot.adb.update_civilization(
                    target_id, {"hyperitem_flags": def_flags})
            if lucky_crit or decoy_id or glitch_active:
                self._invalidate(user_id, target_id)

            # Border check hits the DB (territory lookups) — it used to
            # run sync on the event loop, freezing every guild. Run it
            # and both strength calcs (each several DB reads)
            # concurrently instead of back-to-back.
            (shares_border, attacker_strength,
             defender_strength) = await asyncio.gather(
                asyncio.to_thread(self._do_attackers_border_defender,
                                  user_id, target_id),
                asyncio.to_thread(self._calculate_military_strength, civ),
                asyncio.to_thread(self._calculate_military_strength,
                                  target_civ))

            level_multiplier = 0.5 + (level - 1) * (1.5 / 9)
            attacker_strength *= level_multiplier

            # --- battle tactics: stance/terrain/traits/morale ---
            from bot import battle_tactics as _bt
            from bot import bot_countries as _bc_t
            from bot.port import has_port as _has_port
            _port = _has_port(civ)
            _ships = _planes = 0
            if tactic in ("naval", "air"):
                _fleet = await asyncio.to_thread(
                    self._get_navy if tactic == "naval"
                    else self._get_airforce, user_id)
                _count = sum((_fleet or {}).values())
                # A port's expedition fleet satisfies the naval
                # tactic even with 0 built ships.
                if not _count and not (tactic == "naval" and _port):
                    _need = ("ships (`.buildship`) or a port "
                             "(`.buildport`)"
                             if tactic == "naval"
                             else "planes (`.buildplane`)")
                    await ctx.send(
                        f"❌ {tactic.title()} tactic needs {_need}"
                        " — nothing was charged.")
                    return
                if tactic == "naval":
                    _ships = _count
                else:
                    _planes = _count
            _def_land = self._territories_of(target_civ, target_id)
            # Alliance front: ally land counts for the capture
            # province + strategy gate, same as range — else a
            # pact-war attack through an ally's border captures
            # nothing (no province of your own borders them).
            _my_land, _front_theirs = await asyncio.to_thread(
                self._front_land, civ, target_civ, user_id,
                target_id)
            from bot import adjacency as _adj_t
            _bordering = [pr for pr in _def_land
                          if (_adj_t.borders(_my_land, [pr])
                              if tactic == "naval" else
                              _adj_t.land_borders(_my_land, [pr]))]
            from bot import province_campaign as _pc
            _camp_province = _kw.get("campaign_province")
            _camp_strategy = _pc.normalize_strategy(
                _kw.get("campaign_strategy")) or \
                _pc.TACTIC_STRATEGY.get(tactic)
            _camp_province = _pc.resolve_province_query(
                _def_land, _camp_province) or _camp_province
            if _camp_province and _camp_province in _def_land:
                _province = _camp_province
                if _province not in _bordering:
                    _bordering = _bordering + [_province]
            elif _bordering:
                # Continue the most-advanced campaign first.
                def _best_province():
                    scored = []
                    for pr in _bordering:
                        camp = _pc.load_campaign(
                            self.db, user_id, target_id, pr)
                        scored.append((float(camp.get("progress")
                                             or 0), pr))
                    scored.sort(reverse=True)
                    if scored and scored[0][0] > 0:
                        return scored[0][1]
                    return _bt.pick_capture_province(
                        _def_land, _bordering,
                        capital=_bt.capital_of(target_civ))
                _province = await asyncio.to_thread(_best_province)
            elif _port and tactic != "air" and _def_land:
                # Port expedition: land anywhere — coastal province
                # first, capital last. Same beachhead every attack
                # so the capture campaign keeps advancing.
                _province = _adj_t.port_landing_province(
                    _def_land,
                    capital=target_civ.get("capital_province"))
                if _province:
                    _bordering = [_province]
            else:
                _province = None
            if _bc_t.is_bot(target_civ):
                stance = _bt.choose_bot_stance(
                    _bc_t.tier_of(target_civ),
                    (target_civ.get("last_faced_tactic") or {}).get(
                        str(user_id)),
                    terrain=_bt.terrain_of(_province)
                    if _province else None)
            else:
                stance = _bt.normalize_tactic(
                    target_civ.get("defense_stance")) or "frontal"
            _ratio = attacker_strength / max(1, defender_strength)
            _atk_mult, _def_mult, tactic_lines = _bt.battle_modifiers(
                civ, target_civ, tactic, stance, province=_province,
                attacker_ships=_ships, attacker_planes=_planes,
                strength_ratio=_ratio)
            # Morale (defender) + attack-spam fatigue (attacker).
            _def_mult *= _bt.morale_mult(target_civ)
            import time as _time
            _now_ts = _time.time()
            _history = [t for t in (civ.get("attack_history") or [])
                        if _now_ts - t < 3600]
            _fatigue = _bt.fatigue_mult(len(_history))
            if _fatigue < 1:
                tactic_lines.append(
                    f"🥵 Attack fatigue ({len(_history)} attacks this "
                    f"hour): {int(round((_fatigue - 1) * 100))}%")
            attacker_strength *= _atk_mult * _fatigue
            defender_strength *= _def_mult
            tactic_ctx = {"tactic": tactic, "stance": stance,
                          "province": _province,
                          "lines": tactic_lines,
                          "bordering": _bordering,
                          "def_land": _def_land,
                          "history": _history,
                          "strategy": _camp_strategy,
                          "perf": {"setup_ms": int(
                              (time.monotonic() - _perf_t0) * 1000)}}
            # Direct-strategy gate: wrong plan for THIS province
            # will not work — blocked before anything is charged.
            if _province and tactic != "air":
                _fleet_all, _air_all = await asyncio.gather(
                    asyncio.to_thread(self._get_navy, user_id),
                    asyncio.to_thread(self._get_airforce, user_id))
                _tcog = self.bot.get_cog("TerritoryCog")
                _profile = _pc.province_profile(
                    _province, _my_land, _def_land,
                    area=(_tcog.province_areas.get(_province, 1000)
                          if _tcog else 1000),
                    ships=sum((_fleet_all or {}).values()),
                    planes=sum((_air_all or {}).values()),
                    soldiers=civ['military']['soldiers'],
                    defender_soldiers=target_civ['military'][
                        'soldiers'], stance=stance,
                    has_port=_port)
                tactic_ctx["profile"] = _profile
                _ok, _gate_msg = _pc.strategy_gate(
                    _profile, _camp_strategy)
                if not _ok:
                    await ctx.send(_gate_msg + "\nNothing was "
                                   "charged. Plan it properly in "
                                   "`.tactics` (province + strategy "
                                   "menu).")
                    return

            _var = _bt.TACTICS[tactic]["variance"]
            attacker_roll = random.uniform(*_var)
            defender_roll = random.uniform(*_bt.DEFENDER_ROLL)

            # Border is enforced in _hostile_guard; shares_border is
            # kept for battle flavour/sea-crossing detection.
            # Ideology + underdog: shared helpers in battle_tactics
            # so .tactics/.bots odds mirror this EXACTLY. Underdog
            # spirit proc removed; bonus capped at +10%.
            _ideo_atk, _ideo_def = _bt.ideology_roll_mults(
                civ, target_civ)
            attacker_roll *= _ideo_atk
            defender_roll *= _ideo_def
            strength_ratio = defender_strength / max(
                1, attacker_strength)
            defender_roll *= _bt.underdog_mult(strength_ratio)

            if lucky_crit:
                attacker_roll *= 1.5
                await ctx.send("🍀 **LUCKY CHARM CRIT!** Your attack "
                               "critically succeeds (+50% attack roll).")

            # Coalition coordination buff: +5% per participant on your
            # side beyond the principal, capped +20% (bot/coalition.py).
            try:
                from bot import coalition as _coal
                _buff, _coal_doc = await asyncio.to_thread(
                    _coal.coordination_buff, self.db, user_id, target_id)
            except Exception:
                _buff, _coal_doc = 0.0, None
            if _buff > 0:
                attacker_roll *= (1 + _buff)
                await ctx.send(
                    f"⚔️ **COALITION COORDINATION!** "
                    f"+{int(round(_buff * 100))}% attack power — your "
                    f"allies fight beside you in this war.")

            final_attacker = attacker_strength * attacker_roll
            final_defender = defender_strength * defender_roll

            soldier_cost_multiplier = 1 + (level - 1) * 0.1
            gold_cost_multiplier = 1 + (level - 1) * 0.15
            soldier_cost = int(10 * soldier_cost_multiplier)
            gold_cost = int(200 * gold_cost_multiplier)

            if civ['military']['soldiers'] < soldier_cost:
                await ctx.send(f"❌ You need at least {soldier_cost} soldiers for a level {level} attack "
                               f"(you have {civ['military']['soldiers']:,}) — nothing was charged.")
                return
            if civ['resources']['gold'] < gold_cost:
                await ctx.send(f"❌ You need at least {gold_cost:,} gold for a level {level} attack "
                               f"(you have {civ['resources']['gold']:,}) — nothing was charged.")
                return

            # Charge once, up front, and only proceed if both debits land;
            # refund the gold if the soldier debit fails (no charge-then-fail).
            if not (await self.bot.aciv.spend_resources(user_id, {"gold": gold_cost})):
                await ctx.send("❌ Attack failed — you were **not** charged. Try again.")
                return
            if not (await self.bot.aciv.update_military(user_id, {"soldiers": -soldier_cost})):
                await self.bot.aciv.update_resources(user_id, {"gold": gold_cost})
                await ctx.send("❌ Attack failed — your gold was refunded.")
                return
            self._start_cooldown(user_id, 'attack', cooldown_seconds)
            try:
                await self.bot.adb.update_civilization(user_id, {
                    "attack_history": tactic_ctx["history"]
                    + [_now_ts]})
                _faced = dict(target_civ.get("last_faced_tactic")
                              or {})
                _faced[str(user_id)] = tactic
                _tc = dict(target_civ.get("tactic_counts") or {})
                _mine = dict(_tc.get(str(user_id)) or {})
                _mine[tactic] = _mine.get(tactic, 0) + 1
                _tc[str(user_id)] = _mine
                await self.bot.adb.update_civilization(target_id, {
                    "last_faced_tactic": _faced,
                    "tactic_counts": _tc})
            except Exception:
                logger.exception("tactic state persist failed")
            civ['military']['soldiers'] -= soldier_cost
            civ['resources']['gold'] -= gold_cost

            if decoy_id and decoy_name:
                # The defender is told the decoy nation attacked them.
                try:
                    await target.send(
                        f"⚔️ **{decoy_name}** has attacked "
                        f"**{target_civ['name']}**! Check `.status` / "
                        f"`.wars` for the damage.")
                except Exception:
                    pass
                try:
                    await self.bot.adb.log_event(
                        target_id, "attacked", "Attacked",
                        f"Attacked by {decoy_name} (level {level}).")
                except Exception:
                    pass

            if glitch_active:
                roll = random.random()
                if roll < 0.5:
                    await ctx.send(
                        "💀 **GLITCH PROTOCOL!** The attack dissolved "
                        "into pure chaos and failed harmlessly — no "
                        "damage either side (attack costs still paid).")
                    return
                if roll < 0.8:
                    await ctx.send(
                        "💀 **GLITCH PROTOCOL!** The attack backfired "
                        "on the attacker!")
                    defeat_margin = max(
                        1.0, final_defender / max(1, final_attacker))
                    await self._process_attack_defeat(
                        ctx, user_id, target_id, civ, target_civ,
                        defeat_margin, level)
                    return
                await ctx.send(
                    "💀 **GLITCH PROTOCOL** flickered… but the attack "
                    "succeeded in resolving normally.")

            if final_attacker > final_defender:
                victory_margin = final_attacker / max(1, final_defender)
                # Province campaign: a won battle advances the
                # 0/25/50/75/100 capture meter for ONE province
                # (direct strategy gated above).  Transfer only
                # at 100% — minimum four won offensives.
                from bot import battle_tactics as _bt2
                from bot import province_campaign as _pc2
                _broken = dict(target_civ.get(
                    "fortification_broken") or {})
                captured = []
                _camp_result = None
                territory_cog = self.bot.get_cog("TerritoryCog")
                if _province and tactic != "air":
                    _score = ((tactic_ctx.get("profile") or {})
                              .get("strategies", {})
                              .get(_camp_strategy, {})
                              .get("score", 0.8))
                    _camp_result = await asyncio.to_thread(
                        _pc2.record_offensive, self.db, user_id,
                        target_id, _province, won=True,
                        margin=victory_margin, level=level,
                        strategy=_camp_strategy,
                        strategy_score=_score,
                        attacker_name=civ.get("name", "Attacker"),
                        defender_name=target_civ.get(
                            "name", "Defender"))
                    tactic_ctx["campaign"] = _camp_result
                    if _camp_result["captured"]:
                        if await asyncio.to_thread(
                                _pc2.resolve_capture, self.db,
                                user_id, target_id, _province):
                            captured.append(_province)
                            _area = (
                                territory_cog.province_areas.get(
                                    _province, 1000)
                                if territory_cog else 1000)
                            await self.bot.aciv.update_territory(
                                user_id, {"land_size": _area})
                            await self.bot.aciv.update_territory(
                                target_id, {"land_size": -_area})
                tactic_ctx["captured"] = captured
                if tactic == "air" and not captured:
                    tactic_ctx["lines"].append(
                        "✈️ Air strike: soldiers/morale damaged, "
                        "no territory captured (air never captures).")
                if tactic == "siege" and not captured:
                    _broken[str(user_id)] = True
                    await self.bot.adb.update_civilization(
                        target_id,
                        {"fortification_broken": _broken})
                    tactic_ctx["lines"].append(
                        "🏰 Fortifications broken — siege grinds "
                        "the capture meter faster.")
                if captured:
                    from bot import bot_countries as _bc2
                    if _bc2.is_bot(target_civ):
                        _kills = dict(target_civ.get(
                            "bot_kills_by") or {})
                        _kills[str(user_id)] = _kills.get(
                            str(user_id), 0) + len(captured)
                        await self.bot.adb.update_civilization(
                            target_id, {"bot_kills_by": _kills})
                    self._invalidate(user_id, target_id)
                _camp_task = (
                    self._campaign_render_task(
                        _camp_result, _province,
                        civ.get("name", "Attacker"),
                        target_civ.get("name", "Defender"),
                        _camp_strategy)
                    if _camp_result is not None else None)
                _t_battle = time.monotonic()
                await self._process_attack_victory(
                    ctx, user_id, target_id, civ, target_civ,
                    victory_margin, level, tactic_ctx=tactic_ctx)
                tactic_ctx["perf"]["battle_ms"] = int(
                    (time.monotonic() - _t_battle) * 1000)
                if _camp_result is not None:
                    _t_camp = time.monotonic()
                    await self._send_campaign_render(
                        ctx, _camp_result, _province,
                        civ.get("name", "Attacker"),
                        target_civ.get("name", "Defender"),
                        _camp_strategy, render_task=_camp_task)
                    tactic_ctx["perf"]["campaign_ms"] = int(
                        (time.monotonic() - _t_camp) * 1000)
                if captured:
                    _left = len([pr for pr in tactic_ctx["def_land"]
                                 if pr not in captured])
                    await ctx.send(embed=create_embed(
                        "🏴 TERRITORY CAPTURED!",
                        f"Your forces captured "
                        f"**{', '.join(captured)}** from "
                        f"**{target_civ['name']}**! "
                        + (f"{_left} province(s) left — each one "
                           "needs its own direct strategy and a "
                           "full 0→100% campaign."
                           if _left else
                           f"**{target_civ['name']} has fallen!**"),
                        guilded.Color.gold()))
                    for _prov in captured:
                        try:
                            from bot import war_score as _ws
                            await asyncio.to_thread(
                                _ws.record_territory_capture,
                                self.db, user_id, target_id, _prov)
                        except Exception:
                            logger.exception(
                                "war score capture hook failed")
                    # Real capital only — no owned[0] fallback
                    # (arbitrary border province != capital).
                    _capital = target_civ.get("capital_province")
                    if _capital not in tactic_ctx["def_land"]:
                        _capital = None
                    if _left and _capital in captured:
                        # CAPITAL FALLEN: nation crumbles —
                        # winner takes all, big empires split
                        # into successors, puppets go free,
                        # player defenders keep a remnant.
                        from bot import capital_fall as _cf
                        _summary = await asyncio.to_thread(
                            _cf.crumble_db, self.db, user_id,
                            target_id)
                        if _summary:
                            await ctx.send(_summary["message"])
                        asyncio.create_task(
                            self._send_war_end_preview(
                                ctx, user_id, target_id))
                    elif not _left:
                        # War over: auto warpreview (not war film —
                        # .warfilm stays manual-only). Background
                        # task: render takes ~60s, don't block.
                        asyncio.create_task(
                            self._send_war_end_preview(
                                ctx, user_id, target_id))
                    if _left and _bt2.capitulation_due(
                            target_civ, _left):
                        await ctx.send(
                            f"🏳️ **{target_civ['name']}** is beaten "
                            "down (last province, morale broken) — "
                            "offer terms with `.peace` or finish it "
                            "with one more won battle.")
            else:
                defeat_margin = final_defender / max(1, final_attacker)
                if _province and tactic != "air":
                    from bot import province_campaign as _pc3
                    _camp_result = await asyncio.to_thread(
                        _pc3.record_offensive, self.db, user_id,
                        target_id, _province, won=False,
                        margin=defeat_margin, level=level,
                        strategy=_camp_strategy,
                        attacker_name=civ.get("name", "Attacker"),
                        defender_name=target_civ.get(
                            "name", "Defender"))
                    tactic_ctx["campaign"] = _camp_result
                _camp_task = (
                    self._campaign_render_task(
                        tactic_ctx["campaign"], _province,
                        civ.get("name", "Attacker"),
                        target_civ.get("name", "Defender"),
                        _camp_strategy)
                    if _province and tactic != "air"
                    and tactic_ctx.get("campaign") else None)
                _t_battle = time.monotonic()
                await self._process_attack_defeat(
                    ctx, user_id, target_id, civ, target_civ,
                    defeat_margin, level, tactic_ctx=tactic_ctx)
                tactic_ctx["perf"]["battle_ms"] = int(
                    (time.monotonic() - _t_battle) * 1000)
                if _camp_task is not None:
                    _t_camp = time.monotonic()
                    await self._send_campaign_render(
                        ctx, tactic_ctx["campaign"], _province,
                        civ.get("name", "Attacker"),
                        target_civ.get("name", "Defender"),
                        _camp_strategy, render_task=_camp_task)
                    tactic_ctx["perf"]["campaign_ms"] = int(
                        (time.monotonic() - _t_camp) * 1000)
            # Phase breakdown so a slow .attack log paste pinpoints
            # setup vs battle DB writes vs report render vs Discord
            # send/upload vs campaign render (db_trips alone didn't).
            _perf = tactic_ctx.get("perf") or {}
            logger.info(
                "cmd.attack phases setup=%dms battle=%dms "
                "report=%dms send=%dms campaign=%dms total=%dms",
                _perf.get("setup_ms", -1),
                _perf.get("battle_ms", -1),
                _perf.get("report_ms", -1),
                _perf.get("send_ms", -1),
                _perf.get("campaign_ms", -1),
                int((time.monotonic() - _perf_t0) * 1000))
        except Exception as e:
            logger.error(f"Error in attack command: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")


    # ---- auto-attack: capped repeat of the real .attack ----
    def _stop_autoattack(self, uid):
        entry = self._autoattacks.pop(str(uid), None)
        if not entry:
            return False
        entry["stopped"] = True
        task = entry.get("task")
        if task is not None and not task.done():
            task.cancel()
        return True

    def _autoattack_status(self, uid):
        entry = self._autoattacks.get(str(uid))
        if not entry:
            return "🤖 No auto-attack running. Start: `.autoattack <nation/province> [level] [tactic]`"
        return (f"🤖 Auto-attack vs **{entry['target']}** "
                f"(level {entry['level']}, {entry['tactic']}): "
                f"{entry['done']}/{entry['max']} attacks, "
                f"every {AUTOATTACK_INTERVAL_SECONDS}s. "
                "Stop: `.autoattack stop`")

    async def _autoattack_loop(self, uid, author, channel, guild,
                               target, level, tactic, province,
                               max_attacks):
        entry = self._autoattacks.get(uid)
        try:
            for i in range(max_attacks):
                if entry is None or entry.get("stopped"):
                    break
                ctx = _AutoAttackCtx(author, channel, guild)
                await self.attack_civilization.callback(
                    self, ctx, target=target, level=level,
                    tactic=tactic, campaign_province=province)
                entry["done"] = i + 1
                joined = "\n".join(ctx.messages)
                # Real guards refused (war ended/truce/no soldiers):
                # stop instead of spamming refusals.
                if any(k in joined for k in (
                        "not at war", "ceasefire", "truce",
                        "at least 10 soldiers", "No civilization",
                        "cannot attack yourself", "your ally",
                        "your union")):
                    if channel is not None:
                        await channel.send(
                            "🛑 Auto-attack stopped — target no "
                            "longer attackable (see above).")
                    break
                if i + 1 < max_attacks:
                    await asyncio.sleep(
                        AUTOATTACK_INTERVAL_SECONDS)
            else:
                if channel is not None:
                    await channel.send(
                        f"✅ Auto-attack finished "
                        f"({max_attacks} attacks vs {target}). "
                        "Run `.autoattack` again to continue.")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("autoattack loop failed")
        finally:
            if self._autoattacks.get(uid) is entry:
                self._autoattacks.pop(uid, None)

    @commands.hybrid_command(name='autoattack')
    @app_commands.describe(
        target="Nation/province, or stop/status",
        level="Attack intensity (1-10, default 5)",
        tactic="frontal/flank/siege/blitz/guerrilla/naval/air")
    async def autoattack(self, ctx, *, target: Optional[str] = None,
                         level: Optional[int] = None,
                         tactic: Optional[str] = None):
        """Auto-attack a nation/province (capped repeats)."""
        uid = str(ctx.author.id)
        raw = str(target or "").strip()
        if raw.lower() in ("stop", "cancel", "off"):
            await ctx.send("🛑 Auto-attack stopped."
                           if self._stop_autoattack(uid)
                           else "No auto-attack running.")
            return
        if raw.lower() in ("status", ""):
            await ctx.send(
                self._autoattack_status(uid)
                + ("\nUsage: `.autoattack <nation/province> "
                   "[level] [tactic] [attacks=N]` — e.g. "
                   "`.autoattack central mexico 10 naval`. "
                   f"Max {AUTOATTACK_MAX_ATTACKS} attacks, one "
                   f"every {AUTOATTACK_INTERVAL_SECONDS}s, real "
                   "war/truce/cooldown guards every cycle."
                   if not raw else ""))
            return
        if uid in self._autoattacks:
            await ctx.send("🤖 Auto-attack already running — "
                           "`.autoattack stop` first.")
            return
        from bot import battle_tactics as _bt
        max_attacks = AUTOATTACK_MAX_ATTACKS
        m = re.search(r"attacks=(\d+)", raw)
        if m:
            max_attacks = max(1, min(AUTOATTACK_MAX_ATTACKS,
                                     int(m.group(1))))
            raw = re.sub(r"attacks=\d+", "", raw).strip()
        province = None
        m = re.search(r"province=([\w\- ]+)$", raw)
        if m:
            province = m.group(1).strip().replace("_", " ")
            raw = raw[:m.start()].strip()
        tokens, lvl, tac = _bt.parse_attack_args(raw.split())
        name = " ".join(tokens)
        level = lvl or (level if isinstance(level, int) else 5)
        tactic = tac or _bt.normalize_tactic(tactic) or "frontal"
        if not name:
            await ctx.send("Usage: `.autoattack <nation/province> "
                           "[level] [tactic]`")
            return
        entry = {"target": name, "level": level,
                 "tactic": tactic, "done": 0,
                 "max": max_attacks, "stopped": False,
                 "task": None}
        self._autoattacks[uid] = entry
        entry["task"] = asyncio.create_task(self._autoattack_loop(
            uid, ctx.author, getattr(ctx, "channel", None),
            getattr(ctx, "guild", None), name, level, tactic,
            province, max_attacks))
        await ctx.send(
            f"🤖 **Auto-attack started** vs **{name}** "
            f"(level {level}, {tactic}) — up to {max_attacks} "
            f"attacks, one every {AUTOATTACK_INTERVAL_SECONDS}s. "
            "Stops on peace/truce/refusal. "
            "`.autoattack stop` anytime.",
            view=AutoAttackView(self, ctx.author.id))

    async def _process_attack_victory(self, ctx, attacker_id, defender_id, attacker_civ, defender_civ, margin, level, tactic_ctx=None):
        try:
            damage_multiplier = 0.5 + (level - 1) * (1.5 / 9)
            from bot import battle_tactics as _bt
            _cas = _bt.TACTICS[(tactic_ctx or {}).get(
                "tactic", "frontal")]["casualty_mult"]
            attacker_losses = min(
                attacker_civ['military']['soldiers'],
                max(1, int(defender_civ['military']['soldiers']
                           * random.uniform(0.04, 0.10) * _cas
                           / max(0.7, margin ** 0.5))))
            defender_losses = min(
                defender_civ['military']['soldiers'],
                max(1, int(defender_civ['military']['soldiers']
                           * random.uniform(0.15, 0.35)
                           * min(1.5, margin))))

            # Spoils nerfed + hard-capped (battle_tactics):
            # 3% gold / 2% goods, max 2,500g — no more funding
            # a 20k army off a rich bot. Bot tier anti-farm
            # multiplier still applies inside the caps.
            from bot import bot_countries as _bc
            _mult = 1.0
            if _bc.is_bot(defender_civ):
                _kills = (defender_civ.get("bot_kills_by") or {}).get(
                    str(attacker_id), 0)
                _mult = _bc.loot_multiplier(defender_civ, _kills)
            spoils = _bt.spoils_of_war(defender_civ, level, _mult)
            territory_gained = min(int(defender_civ['territory']['land_size'] * 0.05 * damage_multiplier), defender_civ['territory']['land_size'])

            (await self.bot.aciv.update_military(attacker_id, {"soldiers": -attacker_losses}))
            (await self.bot.aciv.update_military(defender_id, {"soldiers": -defender_losses}))
            try:
                await self.bot.adb.update_civilization(defender_id, {
                    "war_morale": max(0, _bt.morale_of(defender_civ)
                                      - 12)})
                await self.bot.adb.update_civilization(attacker_id, {
                    "war_morale": min(100, _bt.morale_of(attacker_civ)
                                      + 3)})
            except Exception:
                pass
            (await self.bot.aciv.update_resources(attacker_id, spoils))
            (await self.bot.aciv.update_resources(defender_id, {r: -a for r, a in spoils.items()}))
            (await self.bot.aciv.update_territory(attacker_id, {"land_size": territory_gained}))
            (await self.bot.aciv.update_territory(defender_id, {"land_size": -territory_gained}))

            embed = create_embed("⚔️ Victory!", f"**{attacker_civ['name']}** defeated **{defender_civ['name']}**! (Level {level})", guilded.Color.green())
            embed.add_field(name="Battle Results",
                            value=(f"Your Losses: {attacker_losses} soldiers "
                                   f"({attacker_civ['military']['soldiers']:,} → "
                                   f"{attacker_civ['military']['soldiers'] - attacker_losses:,})\n"
                                   f"Enemy Losses: {defender_losses} soldiers "
                                   f"({defender_civ['military']['soldiers']:,} → "
                                   f"{defender_civ['military']['soldiers'] - defender_losses:,})"),
                            inline=True)
            spoils_text = "\n".join([f"{'🪙' if r == 'gold' else '🌾' if r == 'food' else '🪨' if r == 'stone' else '🪵'} {format_number(a)} {r.capitalize()}" for r, a in spoils.items() if a > 0])
            embed.add_field(name="Spoils of War", value=spoils_text or "None", inline=True)
            embed.add_field(name="Territory Gained", value=f"🏞️ {format_number(territory_gained)} km²", inline=True)

            if attacker_civ.get('ideology') == 'destruction':
                extra = min(int(defender_civ['resources']['gold'] * 0.05 * damage_multiplier), defender_civ['resources']['gold'])
                (await self.bot.aciv.update_resources(defender_id, {"gold": -extra}))
                embed.add_field(name="Destruction Bonus", value=f"Extra damage! (-{format_number(extra)} enemy gold)", inline=False)

            if tactic_ctx:
                _t = tactic_ctx["tactic"]
                embed.add_field(
                    name="Tactics",
                    value=(f"{_bt.TACTICS[_t]['emoji']} "
                           f"{_bt.TACTICS[_t]['label']} vs "
                           f"{_bt.TACTICS[tactic_ctx['stance']]['label']} stance"
                           + ("\n" + "\n".join(tactic_ctx["lines"])
                              if tactic_ctx["lines"] else "")),
                    inline=False)
            _again = self._attack_again_view(
                ctx, defender_civ, level, tactic_ctx)
            try:
                from bot import war_score as _ws
                from bot.battle_report import battle_report_file
                _rec = await asyncio.to_thread(
                    _ws.record_battle, self.db, attacker_id, defender_id,
                    winner_id=attacker_id,
                    attacker_forces=attacker_civ['military']['soldiers'],
                    defender_forces=defender_civ['military']['soldiers'],
                    attacker_losses=attacker_losses,
                    defender_losses=defender_losses,
                    attacker_name=attacker_civ['name'],
                    defender_name=defender_civ['name'],
                    territory=f"{territory_gained:,} km²" if territory_gained else None,
                    battle_kind="Direct Attack", level=level, spoils=spoils,
                    tactic=(tactic_ctx or {}).get("tactic"),
                    province_captured=", ".join((tactic_ctx or {}).get("captured") or []) or None)
                _delta = None
                if _rec:
                    _d = _rec["delta"]
                    _delta = {"attacker": _d.get(attacker_id, 0),
                              "defender": _d.get(defender_id, 0)}
                _t_report = time.monotonic()
                _file = await asyncio.to_thread(
                    battle_report_file,
                    attacker_name=attacker_civ['name'],
                    defender_name=defender_civ['name'],
                    attacker_forces=attacker_civ['military']['soldiers'],
                    defender_forces=defender_civ['military']['soldiers'],
                    attacker_losses=attacker_losses,
                    defender_losses=defender_losses, outcome="attacker",
                    territory=f"{territory_gained:,} km²" if territory_gained else None,
                    war_score_delta=_delta, spoils=spoils,
                    battle_kind="Direct Attack", level=level,
                    tactic=(tactic_ctx or {}).get("tactic"),
                    province_captured=", ".join((tactic_ctx or {}).get("captured") or []) or None,
                    war_name=(_rec or {}).get("war_name"))
                if tactic_ctx is not None:
                    tactic_ctx.setdefault("perf", {})["report_ms"] = int(
                        (time.monotonic() - _t_report) * 1000)
                embed.set_image(url="attachment://battle_report.png")
                _t_send = time.monotonic()
                _msg = await ctx.send(embed=embed, file=_file,
                                      view=_again)
                if tactic_ctx is not None:
                    tactic_ctx.setdefault("perf", {})["send_ms"] = int(
                        (time.monotonic() - _t_send) * 1000)
                if _again is not None:
                    _again.message = _msg
            except Exception:
                logger.exception("battle report hook failed")
                _msg = await ctx.send(embed=embed, view=_again)
                if _again is not None:
                    _again.message = _msg
            (await self.bot.adb.log_event(attacker_id, "victory", "Battle Victory", f"Defeated {defender_civ['name']} (Level {level})!"))
            (await self.bot.adb.log_event(defender_id, "defeat", "Battle Defeat", f"Defeated by {attacker_civ['name']} (Level {level})."))
        except Exception as e:
            logger.error(f"Error processing attack victory: {e}", exc_info=True)

    async def _process_attack_defeat(self, ctx, attacker_id, defender_id, attacker_civ, defender_civ, margin, level, tactic_ctx=None):
        try:
            damage_multiplier = 0.5 + (level - 1) * (1.5 / 9)
            from bot import battle_tactics as _bt
            _cas = _bt.TACTICS[(tactic_ctx or {}).get(
                "tactic", "frontal")]["casualty_mult"]
            attacker_losses = min(
                attacker_civ['military']['soldiers'],
                max(1, int(attacker_civ['military']['soldiers']
                           * random.uniform(0.08, 0.20) * _cas
                           * min(1.5, margin))))
            defender_losses = min(
                defender_civ['military']['soldiers'],
                max(1, int(defender_civ['military']['soldiers']
                           * random.uniform(0.02, 0.06))))

            (await self.bot.aciv.update_military(attacker_id, {"soldiers": -attacker_losses}))
            (await self.bot.aciv.update_military(defender_id, {"soldiers": -defender_losses}))
            try:
                await self.bot.adb.update_civilization(attacker_id, {
                    "war_morale": max(0, _bt.morale_of(attacker_civ)
                                      - 6)})
                await self.bot.adb.update_civilization(defender_id, {
                    "war_morale": min(100, _bt.morale_of(defender_civ)
                                      + 5)})
            except Exception:
                pass

            strength_ratio = defender_civ['military']['soldiers'] / max(1, attacker_civ['military']['soldiers'])
            if strength_ratio < 0.5:
                bonus_gold = min(int(attacker_civ['resources']['gold'] * 0.1), attacker_civ['resources']['gold'])
                bonus_morale = 20
                (await self.bot.aciv.update_resources(defender_id, {"gold": bonus_gold}))
                (await self.bot.aciv.update_population(defender_id, {"happiness": bonus_morale}))
                await ctx.send(f"🏆 **UNDERDOG VICTORY!** {defender_civ['name']} gains {format_number(bonus_gold)} gold and +{bonus_morale} happiness!")

            (await self.bot.aciv.update_population(attacker_id, {"happiness": -10}))

            embed = create_embed("⚔️ Defeat!", f"**{attacker_civ['name']}** was defeated by **{defender_civ['name']}**! (Level {level})", guilded.Color.red())
            embed.add_field(name="Battle Results",
                            value=(f"Your Losses: {attacker_losses} soldiers "
                                   f"({attacker_civ['military']['soldiers']:,} → "
                                   f"{attacker_civ['military']['soldiers'] - attacker_losses:,})\n"
                                   f"Enemy Losses: {defender_losses} soldiers "
                                   f"({defender_civ['military']['soldiers']:,} → "
                                   f"{defender_civ['military']['soldiers'] - defender_losses:,})"),
                            inline=True)
            embed.add_field(name="Consequences", value="Your people are demoralized! (-10 happiness)", inline=False)
            if defender_civ.get('ideology') == 'pacifist':
                if random.random() > 0.7:
                    embed.add_field(name="Pacifist Appeal", value="The defenders offer peace! Use `.peace @user`.", inline=False)
            if tactic_ctx:
                _t = tactic_ctx["tactic"]
                embed.add_field(
                    name="Tactics",
                    value=(f"{_bt.TACTICS[_t]['emoji']} "
                           f"{_bt.TACTICS[_t]['label']} vs "
                           f"{_bt.TACTICS[tactic_ctx['stance']]['label']} stance"
                           + ("\n" + "\n".join(tactic_ctx["lines"])
                              if tactic_ctx["lines"] else "")),
                    inline=False)
            _again = self._attack_again_view(
                ctx, defender_civ, level, tactic_ctx)
            try:
                from bot import war_score as _ws
                from bot.battle_report import battle_report_file
                _rec = await asyncio.to_thread(
                    _ws.record_battle, self.db, attacker_id, defender_id,
                    winner_id=defender_id,
                    attacker_forces=attacker_civ['military']['soldiers'],
                    defender_forces=defender_civ['military']['soldiers'],
                    attacker_losses=attacker_losses,
                    defender_losses=defender_losses,
                    attacker_name=attacker_civ['name'],
                    defender_name=defender_civ['name'],
                    battle_kind="Direct Attack", level=level,
                    tactic=(tactic_ctx or {}).get("tactic"))
                _delta = None
                if _rec:
                    _d = _rec["delta"]
                    _delta = {"attacker": _d.get(attacker_id, 0),
                              "defender": _d.get(defender_id, 0)}
                _t_report = time.monotonic()
                _file = await asyncio.to_thread(
                    battle_report_file,
                    attacker_name=attacker_civ['name'],
                    defender_name=defender_civ['name'],
                    attacker_forces=attacker_civ['military']['soldiers'],
                    defender_forces=defender_civ['military']['soldiers'],
                    attacker_losses=attacker_losses,
                    defender_losses=defender_losses, outcome="defender",
                    war_score_delta=_delta,
                    battle_kind="Direct Attack", level=level,
                    tactic=(tactic_ctx or {}).get("tactic"),
                    war_name=(_rec or {}).get("war_name"))
                if tactic_ctx is not None:
                    tactic_ctx.setdefault("perf", {})["report_ms"] = int(
                        (time.monotonic() - _t_report) * 1000)
                embed.set_image(url="attachment://battle_report.png")
                _t_send = time.monotonic()
                _msg = await ctx.send(embed=embed, file=_file,
                                      view=_again)
                if tactic_ctx is not None:
                    tactic_ctx.setdefault("perf", {})["send_ms"] = int(
                        (time.monotonic() - _t_send) * 1000)
                if _again is not None:
                    _again.message = _msg
            except Exception:
                logger.exception("battle report hook failed")
                _msg = await ctx.send(embed=embed, view=_again)
                if _again is not None:
                    _again.message = _msg
            (await self.bot.adb.log_event(attacker_id, "defeat", "Battle Defeat", f"Defeated by {defender_civ['name']} (Level {level})."))
            (await self.bot.adb.log_event(defender_id, "victory", "Battle Victory", f"Defended against {attacker_civ['name']} (Level {level})!"))
        except Exception as e:
            logger.error(f"Error processing attack defeat: {e}", exc_info=True)

    # =================================================================
    # AI TACTICS — simulated offense preparation
    # =================================================================

    @commands.hybrid_command(name='stance')
    @app_commands.describe(tactic="Defensive stance")
    @app_commands.choices(tactic=[
        app_commands.Choice(name=t, value=t) for t in (
            "frontal", "flank", "siege", "blitz", "guerrilla",
            "naval", "air")])
    async def set_stance(self, ctx, tactic: Optional[str] = None):
        """Your defensive stance vs attackers: .stance flank"""
        from bot import battle_tactics as _bt
        user_id = str(ctx.author.id)
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start`")
            return
        if not tactic:
            current = _bt.normalize_tactic(
                civ.get("defense_stance")) or "frontal"
            await ctx.send(
                f"🛡️ Your stance: **{_bt.TACTICS[current]['label']}** "
                f"({_bt.TACTICS[current]['desc']})\nSet with "
                "`.stance frontal|flank|siege|blitz|guerrilla|naval|air` "
                "— matrix in `.tactics`.")
            return
        chosen = _bt.normalize_tactic(tactic)
        if not chosen:
            await ctx.send("❌ Unknown tactic. Pick: frontal, flank, "
                           "siege, blitz, guerrilla, naval, air.")
            return
        await self.bot.adb.update_civilization(
            user_id, {"defense_stance": chosen})
        await ctx.send(
            f"🛡️ Stance set: **{_bt.TACTICS[chosen]['emoji']} "
            f"{_bt.TACTICS[chosen]['label']}** — "
            f"{_bt.TACTICS[chosen]['desc']}")


    # ---- tactics helpers -------------------------------------------
    async def _tactics_data(self, user_id, target_id, civ, target_civ):
        territory_cog = self.bot.get_cog("TerritoryCog")

        def _provinces(uid, civ_dict):
            if territory_cog is not None:
                try:
                    return territory_cog._get_owned_provinces(uid)
                except Exception:
                    pass
            return civ_dict.get("owned_territories") or []

        keys = ("atk_navy atk_air atk_tech atk_training def_navy "
                "def_air def_tech def_training attacker_provinces "
                "defender_provinces defender_border at_war").split()
        values = await asyncio.gather(
            asyncio.to_thread(self._get_navy, user_id),
            asyncio.to_thread(self._get_airforce, user_id),
            asyncio.to_thread(self._get_military_tech, user_id),
            asyncio.to_thread(self._get_training, user_id),
            asyncio.to_thread(self._get_navy, target_id),
            asyncio.to_thread(self._get_airforce, target_id),
            asyncio.to_thread(self._get_military_tech, target_id),
            asyncio.to_thread(self._get_training, target_id),
            asyncio.to_thread(_provinces, user_id, civ),
            asyncio.to_thread(_provinces, target_id, target_civ),
            asyncio.to_thread(self._get_border_info, target_id),
            asyncio.to_thread(self._check_war, user_id, target_id))
        data = dict(zip(keys, values))
        # Bot fleets/tech live on the civ doc mirror (tick also
        # writes navy/airforce/military_tech collections); fall
        # back so seeded bots show real ships/planes in tactics.
        from bot import bot_countries as _bc_m
        for _prefix, _c in (("atk", civ), ("def", target_civ)):
            if _c and _bc_m.is_bot(_c):
                if not any((data[_prefix + "_navy"] or {}).values()):
                    data[_prefix + "_navy"] = _bc_m.bot_navy(_c)
                if not any((data[_prefix + "_air"] or {}).values()):
                    data[_prefix + "_air"] = _bc_m.bot_airforce(_c)
                _mt = _bc_m.bot_military_tech(_c)
                if max(_mt.values()) > max(
                        (data[_prefix + "_tech"] or {}).values(),
                        default=1):
                    data[_prefix + "_tech"] = _mt
        return data


    def _campaign_context(self, user_id, target_id, civ, target_civ,
                          data, plan, state):
        """Province picker + direct-strategy gate + meter for menu."""
        from bot import province_campaign as pc
        atk_land = data.get("attacker_provinces") or []
        def_land = data.get("defender_provinces") or []
        # Alliance front counts in the picker/gate too (ally's
        # border = a capturable front province).
        try:
            _front, _theirs = self._front_land(
                civ, target_civ, user_id, target_id)
            atk_land = sorted(set(atk_land) | set(_front))
        except Exception:
            pass
        forces = plan.get("forces") or {}
        territory_cog = self.bot.get_cog("TerritoryCog")
        areas = (territory_cog.province_areas
                 if territory_cog else {})
        stance = target_civ.get("defense_stance") or "frontal"
        from bot.port import has_port as _has_port
        _port = _has_port(civ)
        profiles = {}
        for prov in def_land:
            profiles[prov] = pc.province_profile(
                prov, atk_land, def_land,
                area=areas.get(prov, 1000),
                ships=forces.get("ships", 0),
                planes=forces.get("planes", 0),
                soldiers=forces.get("atk_soldiers", 0),
                defender_soldiers=forces.get("def_soldiers", 0),
                stance=stance, has_port=_port)
        bordering = [pr for pr in def_land
                     if profiles[pr]["bordering"]]
        campaigns = {pr: pc.load_campaign(self.db, user_id,
                                          target_id, pr)
                     for pr in def_land}
        # Huge nations (200+ provinces): picker order is fronts
        # first, then capital/coastal — never raw land order, and
        # every province stays reachable via paging/search.
        entries = [{
            "province": pr,
            "progress": float(campaigns[pr].get("progress") or 0),
            "bordering": bool(profiles[pr]["bordering"]),
            "capital": bool(profiles[pr]["capital"]),
            "coastal": bool(profiles[pr]["coastal"]),
            "fronts": len(profiles[pr].get("fronts") or []),
            "terrain": profiles[pr]["terrain"],
            "hint": (f"{profiles[pr]['terrain']}"
                     + (" · 👑 capital" if profiles[pr]["capital"]
                        else "")
                     + (" · ⚓ coastal" if profiles[pr]["coastal"]
                        else "")
                     + (" · borders you"
                        if profiles[pr]["bordering"]
                        else " · ⚓ port reach" if _port
                        else " · NO border yet")),
        } for pr in def_land]
        entries = pc.sort_province_entries(entries)
        ordered = [e["province"] for e in entries]
        # province= accepts a partial fragment (province=mosc).
        selected = state.get("province")
        if selected not in profiles:
            selected = pc.resolve_province_query(def_land, selected)
        if selected not in profiles:
            pool = [pr for pr in bordering
                    if not profiles[pr]["capital"]] or bordering
            if not pool and _port and ordered:
                # Port expedition default beachhead: coastal first,
                # capital last (same pick as .attack).
                from bot import adjacency as _adj
                _landing = _adj.port_landing_province(
                    def_land,
                    capital=target_civ.get("capital_province"))
                pool = [_landing] if _landing else ordered
            pool = pool or ordered
            selected = (max(pool, key=lambda pr: float(
                campaigns[pr].get("progress") or 0)) if pool else None)
        if not selected:
            return {"provinces": [], "strategies": [],
                    "gate_ok": False,
                    "gate_msg": "⛔ Defender holds no provinces."}
        profile = profiles[selected]
        strategy = pc.normalize_strategy(state.get("strategy")) \
            or profile.get("recommended")
        gate_ok, gate_msg = pc.strategy_gate(profile, strategy)
        state["province"], state["strategy"] = selected, strategy
        return {
            "provinces": entries,
            "province_total": len(entries),
            "strategies": profile["ranked"],
            "profile": profile, "province": selected,
            "strategy": strategy, "gate_ok": gate_ok,
            "gate_msg": gate_msg,
            "progress": float(campaigns[selected].get(
                "progress") or 0),
            "campaign": campaigns[selected],
            "meter": pc.meter_bar(campaigns[selected].get(
                "progress") or 0),
        }

    def _campaign_render_task(self, result, province, attacker_name,
                              defender_name, strategy):
        """Start the campaign PNG render in a worker thread NOW so
        it overlaps the battle-report render/upload instead of
        queueing after it (attack latency on slow hosts)."""
        from bot import province_campaign as pc
        return asyncio.create_task(asyncio.to_thread(
            pc.render_province_png, province, attacker_name,
            defender_name, result["after"], strategy=strategy,
            story=result["story"], stage=result["stage_after"]))

    async def _send_campaign_render(self, ctx, result, province,
                                    attacker_name, defender_name,
                                    strategy, render_task=None):
        """Stage render image + story; text fallback on failure."""
        try:
            if render_task is not None:
                png = await render_task
            else:
                png = await self._campaign_render_task(
                    result, province, attacker_name, defender_name,
                    strategy)
            await ctx.send(
                content=(f"{result['story']}\n"
                         f"Capture meter **{province}**: "
                         f"{result['meter']} "
                         f"({result['delta']:+.0f} this offensive)"),
                file=guilded.File(io.BytesIO(png),
                                  filename="province_campaign.png"))
        except Exception:
            logger.exception("campaign render failed")
            await ctx.send(f"{result['story']}\nCapture meter "
                           f"**{province}**: {result['meter']}")


    async def _send_war_end_preview(self, ctx, user_id, target_id):
        """War ended by annexation: send warpreview GIF for the
        finished war between the pair (manual .warfilm unchanged)."""
        try:
            from bot import war_preview
            wars = await asyncio.to_thread(
                war_preview.list_wars, self.db, 100)
            pair = {str(user_id), str(target_id)}
            war = next(
                (w for w in wars
                 if {str(w.get("attacker_id")),
                     str(w.get("defender_id"))} == pair), None)
            cog = self.bot.get_cog("WarDepthCog")
            if war is None or cog is None:
                await ctx.send(
                    "🎬 War over! Replay it with `.warpreview`.")
                return
            await cog._send_warpreview(
                ctx, war=war, user_id=str(user_id))
        except Exception:
            logger.exception("war-end warpreview failed")

    async def _send_war_film(self, ctx, user_id, target_id,
                             attacker_name, defender_name):
        from bot import province_campaign as pc
        def _load():
            camps = []
            try:
                docs = self.db.client.collection(
                    "province_campaigns").where(
                        "attacker_id", "==", str(user_id)).stream()
                for doc in docs:
                    d = doc.to_dict() or {}
                    if str(d.get("defender_id")) == str(target_id):
                        camps.append(d)
            except Exception:
                logger.exception("war film campaign load failed")
            return camps
        camps = await asyncio.to_thread(_load)
        if not camps:
            await ctx.send("🎬 No province campaigns against them "
                           "yet — start one with `.tactics`.")
            return
        status = await ctx.send("🎬 Rendering the war film…")
        try:
            data, filename, _kind = await asyncio.wait_for(
                asyncio.to_thread(
                    pc.render_war_film, camps,
                    attacker=attacker_name, defender=defender_name),
                timeout=120)
            await status.edit(content="🎬 **The war film is ready.**")
            await ctx.send(file=guilded.File(io.BytesIO(data),
                                             filename=filename))
        except Exception:
            logger.exception("war film failed")
            await status.edit(
                content="🎬 War film render failed — campaign "
                        "story is safe in `.campaign`.")

    def _tactics_embed(self, civ, target_civ, plan, state,
                       staff_note=None):
        geo, forces = plan["geography"], plan["forces"]
        atk_s, def_s = (plan["attacker_strength"],
                        plan["defender_strength"])
        chosen = plan.get("chosen_formation") or {}
        rec = plan.get("recommended_formation") or {}
        delta = plan.get("formation_delta") or {}
        prob = chosen.get("probability")
        _bot_line = ""
        try:
            from bot import bot_countries as _bc0
            if _bc0.is_bot(target_civ):
                _bot_line = (f"{_bc0.bot_label(target_civ)} · "
                             f"{_bc0.ideology_label(target_civ)}"
                             f"\n")
        except Exception:
            pass
        embed = create_embed(
            f"🧠 AI Offense Plan: {civ.get('name')} → "
            f"{target_civ.get('name')}",
            f"{_bot_line}{plan['verdict']}\n**Your pick:** "
            f"{state.get('domain')} / {chosen.get('name', '—')} "
            f"level {plan['level']}"
            + (f" — **{prob:.0%}** simulated win chance"
               if prob is not None else " — ⛔ impossible")
            + (f"\n**AI recommends:** {rec.get('domain')} / "
               f"{rec.get('name')} "
               f"({(rec.get('probability') or 0):.0%})"
               + ("" if delta.get("is_recommended") else
                  f" — your pick is {delta.get('win_points', 0):+.1f} "
                  f"win points, {delta.get('own_loss_units', 0):+.1f} "
                  f"expected own losses vs AI pick")
               if rec else ""),
            guilded.Color.dark_red())
        embed.add_field(
            name="⚖️ Forces (ground/sea/air = total)",
            value=(f"You: {atk_s['ground']:.0f}/{atk_s['sea']:.0f}/"
                   f"{atk_s['air']:.0f} = **{atk_s['total']:.0f}** "
                   f"({forces['atk_soldiers']:,} soldiers, "
                   f"{forces['ships']} ships, {forces['planes']} "
                   f"planes, {forces['spies']} spies)\n"
                   f"Them: {def_s['ground']:.0f}/{def_s['sea']:.0f}/"
                   f"{def_s['air']:.0f} = **{def_s['total']:.0f}** "
                   f"({forces['def_soldiers']:,} soldiers, "
                   f"{forces['def_ships']} ships, "
                   f"{forces['def_planes']} planes)\n"
                   f"Tech (ground/naval/air): "
                   f"{plan['tech']['attacker'].get('ground_tech',1)}/"
                   f"{plan['tech']['attacker'].get('naval_tech',1)}/"
                   f"{plan['tech']['attacker'].get('air_tech',1)} vs "
                   f"{plan['tech']['defender'].get('ground_tech',1)}/"
                   f"{plan['tech']['defender'].get('naval_tech',1)}/"
                   f"{plan['tech']['defender'].get('air_tech',1)}"),
            inline=False)
        realism = plan["realism"]
        embed.add_field(
            name="🗺️ Geography, logistics & superiority",
            value=(f"{', '.join(geo['attacker_subregions']) or '?'}"
                   f" → {', '.join(geo['defender_subregions']) or '?'}"
                   f" | {geo['distance_hops'] if geo['distance_hops'] is not None else '?'} hop(s)"
                   f" | border fronts: {len(geo['border_pairs'])}"
                   f" | overseas: {'yes' if geo['overseas'] else 'no'}"
                   f" | at war: {'yes' if plan['at_war'] else 'NO'}\n"
                   f"Force ratio {realism['force_ratio']:.2f} · "
                   f"naval superiority "
                   f"{realism['naval_superiority']:.2f} · air "
                   f"superiority {realism['air_superiority']:.2f} "
                   f"(AA {realism['aa_strength']:.0f})\n"
                   f"Logistics: {realism['logistics']}\n"
                   f"Combined arms: {realism['combined_arms']}\n"
                   f"Readiness: {realism['readiness']}\n"
                   f"{realism['defender_advantage']} · "
                   f"{realism['intensity']}"),
            inline=False)
        if chosen.get("feasible"):
            embed.add_field(
                name=f"🎖️ {chosen['name']} ({chosen['domain']})",
                value=(f"{chosen['summary']}\n"
                       f"Allocation: {chosen['allocation']}\n"
                       f"Effects (modelled): {chosen['effects']}\n"
                       f"Expected losses: you "
                       f"{chosen['own_losses']}, them "
                       f"{chosen['enemy_losses']}"),
                inline=False)
        else:
            embed.add_field(name=f"⛔ {chosen.get('name', 'Formation')}",
                            value=chosen.get("reason") or "Impossible.",
                            inline=False)
        if state.get("compare"):
            ranked = sorted(
                [f for f in plan["formation_options"] if f["feasible"]],
                key=lambda f: -f["score"])[:10]
            embed.add_field(
                name="📊 Formation comparison (feasible, best first)",
                value="\n".join(
                    f"{f['name']} [{f['domain']}] "
                    f"{f['probability']:.0%} · you {f['own_losses']}"
                    for f in ranked) or "None feasible.",
                inline=False)
        else:
            for route in plan["routes"]:
                rp = (f"{route['probability']:.0%}"
                      if route["probability"] is not None else "n/a")
                embed.add_field(
                    name=f"{route['name']} — {rp}",
                    value=(f"Expected losses: you "
                           f"{route['own_losses']}, them "
                           f"{route['enemy_losses']}\n{route['note']}"),
                    inline=False)
        if plan["risks"]:
            embed.add_field(name="⚠️ Risks / counters",
                            value="\n".join("• " + r
                                            for r in plan["risks"]),
                            inline=False)
        if plan["build_up"]:
            embed.add_field(name="🔨 Build-up to flip the odds",
                            value="\n".join("• " + b
                                            for b in plan["build_up"]),
                            inline=False)
        try:
            from bot import battle_tactics as _bt
            from bot import bot_countries as _bc
            _stance = (_bt.choose_bot_stance(_bc.tier_of(target_civ))
                       if _bc.is_bot(target_civ) else
                       _bt.normalize_tactic(
                           target_civ.get("defense_stance"))
                       or "frontal")
            _rec_bt = _bt.recommended_tactic(
                target_civ, stance_hint=_stance,
                has_ships=forces["ships"] > 0,
                has_planes=forces["planes"] > 0,
                strength_ratio=(forces["atk_soldiers"]
                                / max(1, forces["def_soldiers"])))
            embed.add_field(
                name="⚔️ Battle tactic (province capture)",
                value=(f"Recommended **{_bt.TACTICS[_rec_bt]['emoji']} "
                       f"{_bt.TACTICS[_rec_bt]['label']}** vs their "
                       f"likely {_bt.TACTICS[_stance]['label']} stance "
                       f"— `.attack <nation> {plan['level']} "
                       f"{_rec_bt}`; defence via `.stance`."),
                inline=False)
        except Exception:
            logger.debug("battle tactic hint skipped", exc_info=True)
        campaign = plan.get("campaign") or {}
        if campaign.get("province"):
            prof = campaign.get("profile") or {}
            embed.add_field(
                name=(f"🗺️ Province campaign: "
                      f"{campaign['province']}"),
                value=(f"Capture meter: {campaign['meter']}\n"
                       f"Terrain {prof.get('terrain')} · "
                       f"{'capital · ' if prof.get('capital') else ''}"
                       f"{'coastal · ' if prof.get('coastal') else ''}"
                       f"fronts {len(prof.get('fronts') or [])} · "
                       f"{prof.get('supply')}\n"
                       + (campaign["gate_msg"] if not campaign.get(
                           "gate_ok") else
                          "✅ Direct strategy fits this province. "
                          "Minimum 4 won offensives; final stage "
                          "is hardest.")),
                inline=False)
        if staff_note:
            embed.add_field(name="🧠 AI chief of staff",
                            value=staff_note, inline=False)
        embed.set_footer(
            text="Change domain/formation/level below — simulation "
                 "recalculates live. Formation effects modelled; "
                 "game resolution unchanged. "
                 + " ".join(plan["data_gaps"]))
        return embed

    async def _execute_tactics_launch(self, ctx, target, target_civ,
                                      plan, state):
        chosen = plan.get("chosen_formation") or {}
        domain, key = state.get("domain"), chosen.get("key")
        forces = plan["forces"]
        campaign = plan.get("campaign") or {}
        province, strategy = (state.get("province"),
                              state.get("strategy"))
        if province and not campaign.get("gate_ok", True):
            await ctx.send(campaign.get("gate_msg")
                           or "⛔ Strategy will not work here.")
            return
        await ctx.send(
            f"🚀 **Launching the attack** — {domain} / "
            f"{chosen.get('name', 'AI formation')}"
            + (f" · {strategy} on **{province}**"
               if province else "")
            + f" against **{target_civ.get('name')}**…")
        from bot import province_campaign as _pc
        tactic = state.get("battle_tactic") or (
            _pc.STRATEGIES[strategy][2]
            if strategy in _pc.STRATEGIES else "frontal")
        camp_kw = {"campaign_province": province,
                   "campaign_strategy": strategy}
        if key == "blockade" and domain == "sea" \
                and strategy != "naval_landing":
            await self.naval_blockade.callback(self, ctx, target)
            await ctx.send("🚢 Blockade softens them but advances "
                           "no capture meter — land the army with "
                           "naval landing / combined arms to take "
                           "the province.")
        elif domain == "air" and strategy == "air_suppression":
            await self.air_attack.callback(self, ctx, target)
        elif domain == "combined" or key == "amphibious" \
                or strategy == "combined_arms":
            if forces["planes"] >= 1:
                await self.air_attack.callback(self, ctx, target)
            if forces["ships"] >= 5:
                await self.naval_blockade.callback(self, ctx, target)
            elif forces["ships"] >= 1:
                await self.naval_attack.callback(self, ctx, target)
            await self.attack_civilization.callback(
                self, ctx, target=target, level=plan["level"], tactic=tactic,
                **camp_kw)
        elif domain == "sea" or strategy == "naval_landing":
            await self.attack_civilization.callback(
                self, ctx, target=target, level=plan["level"], tactic="naval",
                **camp_kw)
        else:
            await self.attack_civilization.callback(
                self, ctx, target=target, level=plan["level"], tactic=tactic,
                **camp_kw)

    async def _open_tactics_menu(self, ctx, target, parsed,
                                 status=None):
        from bot.tactics import ai_prompt, plan_offense
        from bot.tactics_menu import TacticsMenuView
        user_id, target_id = str(ctx.author.id), str(target.id)
        civ, target_civ = await asyncio.gather(
            self.bot.aciv.get_civilization(user_id),
            self.bot.aciv.get_civilization(target_id))
        if not civ or not target_civ:
            msg = "❌ Both sides need a civilization first! Use `.start`"
            if status is not None:
                await status.edit(content=msg, embed=None, view=None)
            else:
                await ctx.send(msg)
            return
        data = await self._tactics_data(user_id, target_id, civ,
                                        target_civ)
        state = {"domain": parsed.get("domain"),
                 "formation": parsed.get("formation"),
                 "level": parsed.get("level") or 0,
                 "province": parsed.get("province"),
                 "strategy": parsed.get("strategy"),
                 "compare": False, "confirming": False,
                 "battle_tactic": parsed.get("battle_tactic")}

        def make_plan(st, d):
            pl = plan_offense(
                civ, target_civ, level=st.get("level") or None,
                domain=st.get("domain"),
                formation=st.get("formation"), **d)
            try:
                pl["campaign"] = self._campaign_context(
                    user_id, target_id, civ, target_civ, d, pl, st)
            except Exception:
                logger.exception("campaign context failed")
                pl["campaign"] = {}
            return pl

        plan = make_plan(state, data)
        chosen = plan.get("chosen_formation") or {}
        state.update(domain=chosen.get("domain") or state["domain"],
                     formation=chosen.get("key"),
                     level=plan["level"])

        # Optional LLM staff note over computed numbers, 8s cap.
        staff_note = None
        basic_cog = self.bot.get_cog("BasicCommands")
        if basic_cog is not None:
            try:
                note = await asyncio.wait_for(
                    basic_cog.generate_ai_response(
                        [{"role": "system", "content": ai_prompt(
                            civ.get("name", "Attacker"),
                            target_civ.get("name", "Defender"), plan)}]),
                    timeout=8)
                if note and "unavailable" not in note.lower():
                    staff_note = note.strip()[:600]
            except Exception:
                logger.debug("tactics AI note skipped", exc_info=True)

        async def plan_fn(st, refetch):
            nonlocal data
            if refetch:
                data = await self._tactics_data(
                    user_id, target_id, civ, target_civ)
            return make_plan(st, data)

        def embed_fn(pl, st):
            return self._tactics_embed(civ, target_civ, pl, st,
                                       staff_note=staff_note)

        async def launch_fn(interaction, st, pl):
            await self._execute_tactics_launch(ctx, target,
                                               target_civ, pl, st)

        if parsed.get("launch"):
            if not chosen.get("feasible"):
                await ctx.send(f"⛔ Cannot launch: "
                               f"{chosen.get('reason')}")
                return
            await ctx.send(embed=embed_fn(plan, state))
            await self._execute_tactics_launch(ctx, target,
                                               target_civ, plan, state)
            return

        view = TacticsMenuView(ctx.author.id, state, plan, plan_fn,
                               embed_fn, launch_fn)
        if status is not None:
            await status.edit(content=None,
                              embed=embed_fn(plan, state), view=view)
            view.message = status
        else:
            view.message = await ctx.send(
                embed=embed_fn(plan, state), view=view)

    @commands.hybrid_command(name='formations')
    async def formations_list(self, ctx):
        """List every selectable military formation/tactic."""
        from bot.tactics import formation_catalogue
        await ctx.send("🎖️ **Military formations** — pick in the "
                       "`.tactics` menu or as text, e.g. "
                       "`.tactics @rival sea blockade`\n"
                       + formation_catalogue())


    @commands.hybrid_command(name='campaign')
    @app_commands.describe(
        target="Nation/@user whose provinces you are capturing")
    async def campaign_status(self, ctx, *, target: str = None):
        """Province capture meters + direct strategy needed."""
        from bot import province_campaign as pc
        if not target:
            await ctx.send("🗺️ Usage: `.campaign <nation/@user>` — "
                           "capture meters, stage story, and the "
                           "direct strategy each province needs.")
            return
        resolved, target_id = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
        if resolved is None:
            await ctx.send("❌ No civilization by that name.")
            return
        user_id = str(ctx.author.id)
        civ, target_civ = await asyncio.gather(
            self.bot.aciv.get_civilization(user_id),
            self.bot.aciv.get_civilization(target_id))
        if not civ or not target_civ:
            await ctx.send("❌ Both sides need a civilization.")
            return
        data = await self._tactics_data(user_id, target_id, civ,
                                        target_civ)
        # Minimal plan shell for forces used by campaign context.
        from bot.tactics import plan_offense
        plan = plan_offense(civ, target_civ, **data)
        state = {}
        ctxd = await asyncio.to_thread(
            self._campaign_context, user_id, target_id, civ,
            target_civ, data, plan, state)
        lines = []
        for pr in ctxd.get("provinces", [])[:15]:
            lines.append(
                f"**{pr['province']}** "
                f"{pc.meter_bar(pr['progress'])} · {pr['hint']}")
        embed = create_embed(
            f"🗺️ Campaign: {civ.get('name')} → "
            f"{target_civ.get('name')}",
            "\n".join(lines) or "No provinces.",
            guilded.Color.dark_red())
        if ctxd.get("province"):
            prof = ctxd["profile"]
            _strat = pc.STRATEGIES.get(ctxd.get('strategy'))
            embed.add_field(
                name=f"🎯 Next: {ctxd['province']}",
                value=(f"Direct strategy: **"
                       f"{_strat[0] if _strat else 'none viable yet — ' + (ctxd.get('gate_msg') or 'build up / take the bordering province first')}** "
                       f"({prof['terrain']}, fronts "
                       f"{len(prof['fronts'])})\n"
                       "Wrong strategy = blocked, nothing charged. "
                       "Meter: min 4 won offensives, defeats "
                       "regress, repeat plans get adapted to."),
                inline=False)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='warfilm')
    @app_commands.describe(
        target="Nation/@user the war film is about")
    async def war_film(self, ctx, *, target: str = None):
        """Render the whole-war recap video from campaign story."""
        if not target:
            await ctx.send("🎬 Usage: `.warfilm <nation/@user>`")
            return
        resolved, target_id = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
        if resolved is None:
            await ctx.send("❌ No civilization by that name.")
            return
        user_id = str(ctx.author.id)
        civ, target_civ = await asyncio.gather(
            self.bot.aciv.get_civilization(user_id),
            self.bot.aciv.get_civilization(target_id))
        await self._send_war_film(
            ctx, user_id, target_id,
            (civ or {}).get("name", "Attacker"),
            (target_civ or {}).get("name", "Defender"))

    @commands.hybrid_command(name='tactics',
                             aliases=['offense', 'planattack'])
    @app_commands.describe(
        target="Nation to plan against — @user, human nation or "
               "bot nation name (optional: menu lets you pick)",
        options="e.g. 'sea blockade', 'land pincer', 'combined "
                "echelon 7', 'formations', '7 launch'")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def tactics(self, ctx,
                      target: Optional[str] = None,
                      *, options: str = ""):
        """Open the AI tactics menu: domain/formation/level buttons
        with live land/sea/air/combined simulation and launch.

        Not @_user_locked: planning is read-only, launch calls the
        attack commands which take the per-user lock themselves."""
        from bot.tactics import parse_tactics_options
        # '.tactics formations' arrives as a failed member lookup in
        # some clients; the word in options covers '.tactics @x
        # formations' and /tactics options:formations.
        parsed = parse_tactics_options(options)
        if parsed["error"]:
            await ctx.send(f"❌ {parsed['error']}")
            return
        if parsed["list_formations"]:
            await self.formations_list.callback(self, ctx)
            return
        if parsed["level"] and not 1 <= parsed["level"] <= 10:
            await ctx.send("❌ Attack level must be between 1 and 10!")
            return
        # Nation names work too (bot countries): .tactics Kingdom
        # of Prussia — prefix form splits target="Kingdom",
        # options="of Prussia ...", so recombine by longest
        # matching nation name before resolving (resolving the
        # first word alone used to pick the wrong nation).
        if isinstance(target, str) and target.strip() and options:
            from bot import bot_countries as _bc
            _civ, _rest = await asyncio.to_thread(
                _bc.match_name_prefix, self.db,
                f"{target} {options}")
            if _civ is not None:
                target = _civ.get("name")
                options = _rest
                parsed = parse_tactics_options(options)
                if parsed["error"]:
                    await ctx.send(f"❌ {parsed['error']}")
                    return
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                from bot import bot_countries as _bc
                _hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, target)
                await ctx.send(
                    "❌ No civilization by that name." + _hint)
                return
            target = _resolved
        if target is not None and str(target.id) == str(ctx.author.id):
            await ctx.send("❌ Your staff refuses to plan against "
                           "yourself!")
            return
        status = await ctx.send("🧠 AI staff preparing offense…")
        try:
            if target is not None:
                await self._open_tactics_menu(ctx, target, parsed,
                                              status=status)
                return
            # No target: rival picker menu.
            from bot.tactics_menu import TacticsTargetView
            civs = await self.bot.adb.get_all_civilizations()
            from bot import bot_countries as _bc
            rivals = []
            for civ in civs or []:
                uid = str(civ.get("user_id") or civ.get("owner_id")
                          or civ.get("id") or "")
                if not uid or uid == str(ctx.author.id):
                    continue
                soldiers = (civ.get("military") or {}).get(
                    "soldiers", 0)
                if _bc.is_bot(civ):
                    desc = (f"{soldiers:,} soldiers · "
                            f"{_bc.tier_of(civ).upper()} · "
                            f"{_bc.ideology_label(civ)}")
                    rivals.append((uid, _bc.bot_label(civ), desc,
                                   "bot"))
                else:
                    rivals.append((uid, civ.get("name", uid),
                                   f"{soldiers:,} soldiers",
                                   "human"))
            # Bots first (the common target), then humans; the
            # picker paginates + filters so all 36+ bots and
            # every human stay reachable past Discord's 25 cap.
            rivals.sort(key=lambda r: (r[3] != "bot",
                                       r[1].lower()))
            if not rivals:
                await status.edit(
                    content="🧠 **AI Tactics** — mention a target: "
                            "`.tactics @rival` opens the planning "
                            "menu (domain/formation/level buttons, "
                            "live simulation, launch). "
                            "`.formations` lists tactics.")
                return

            async def on_pick(interaction, uid):
                member = None
                if interaction.guild is not None and uid.isdigit():
                    member = interaction.guild.get_member(int(uid))
                if member is None:
                    member, _ = await self._resolve_target(uid)
                if member is None:
                    await interaction.response.edit_message(
                        content="❌ That civilization vanished "
                                "— use `.tactics @rival`.",
                        embed=None, view=None)
                    return
                await interaction.response.edit_message(
                    content="🧠 AI staff preparing offense…",
                    embed=None, view=None)
                await self._open_tactics_menu(ctx, member, parsed,
                                              status=status)

            view = TacticsTargetView(ctx.author.id, rivals, on_pick)
            embed = create_embed(
                "🧠 AI Tactics — choose target",
                "Pick a rival civilization — 🤖 bot nations "
                "included — to open the planning menu: domain, "
                "formation, intensity, live simulation, launch. "
                "Use All/Bots/Humans + Prev/Next to browse every "
                "nation, or type `.tactics <nation name>`.",
                guilded.Color.dark_red())
            await status.edit(content=None, embed=embed, view=view)
            view.message = status
        except Exception as e:
            logger.error(f"Error in tactics: {e}", exc_info=True)
            try:
                await status.edit(
                    content="❌ Staff planning failed — try again.",
                    embed=None, view=None)
            except Exception:
                await ctx.send("❌ Staff planning failed — try again.")


    # =================================================================
    # STEALTH / SIEGE / FIND / PEACE
    # =================================================================

    @commands.hybrid_command(name='stealthbattle')
    @app_commands.describe(target="Civilization leader to target")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def stealth_battle(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.cooldown_seconds("stealthbattle")
            if await self._cooldown_blocked(ctx, user_id, 'stealthbattle', 'using stealth battle'):
                return

            if not target:
                await ctx.send("🕵️ **Stealth Battle**\nUsage: `.stealthbattle @user` — e.g. `.stealthbattle @rival`\nUses spies instead of soldiers (needs 3+ spies; no war declaration needed).")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return
            if civ['military']['spies'] < 3:
                await ctx.send(f"❌ You need at least 3 spies (you have {civ['military']['spies']})! "
                               f"Train more with `.train spies 5`.")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You can't run a stealth operation on yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send(f"❌ {target.mention} doesn't have a civilization yet!")
                return
            # No war needed for stealth, but union partners and ceasefires
            # are off-limits (same_union pattern as espionage).
            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "spy on",
                                             require_war=None,
                                             range_kind="land"):
                return

            tech, target_tech = await asyncio.gather(
                asyncio.to_thread(self._get_military_tech, user_id),
                asyncio.to_thread(self._get_military_tech, target_id))
            attacker_spy_power = civ['military']['spies'] * tech.get("ground_tech", 1)
            defender_spy_power = target_civ['military']['spies'] * target_tech.get("ground_tech", 1)

            success_chance = 0.6 + (attacker_spy_power - defender_spy_power) / 100
            success_chance = max(0.2, min(0.9, success_chance))

            if civ.get('ideology') == 'anarchy':
                success_chance *= 0.8
            elif civ.get('ideology') == 'destruction':
                success_chance *= 1.2
                if random.random() < 0.1:
                    success_chance += 0.15
            if target_civ.get('ideology') == 'fascism':
                success_chance *= 0.9
            elif target_civ.get('ideology') == 'pacifist':
                success_chance *= 1.1

            self._start_cooldown(user_id, 'stealthbattle', cooldown_seconds)
            if random.random() < success_chance:
                spy_losses = min(random.randint(0, 2), civ['military']['spies'])
                operation_type = random.choice(['sabotage', 'theft', 'intel'])
                result_text = ""
                if operation_type == 'sabotage':
                    tres = target_civ.get("resources") or {}
                    damage = {"stone": -min(random.randint(50, 200), tres.get("stone", 0)),
                              "wood": -min(random.randint(30, 150), tres.get("wood", 0))}
                    (await self.bot.aciv.update_resources(target_id, damage))
                    result_text = (f"Your spies sabotaged **{target_civ['name']}**'s infrastructure: "
                                   f"−{abs(damage['stone']):,} stone, −{abs(damage['wood']):,} wood!")
                    if civ.get('ideology') == 'destruction':
                        extra = {"gold": -min(random.randint(20, 100), tres.get("gold", 0)),
                                 "food": -min(random.randint(30, 120), tres.get("food", 0))}
                        (await self.bot.aciv.update_resources(target_id, extra))
                        result_text += (f" Extra chaos: −{abs(extra['gold']):,} gold, "
                                        f"−{abs(extra['food']):,} food!")
                elif operation_type == 'theft':
                    stolen = min(int(target_civ['resources']['gold'] * random.uniform(0.05, 0.15)), target_civ['resources']['gold'])
                    (await self.bot.aciv.update_resources(target_id, {"gold": -stolen}))
                    (await self.bot.aciv.update_resources(user_id, {"gold": stolen}))
                    result_text = f"Your spies stole {format_number(stolen)} gold!"
                else:
                    tech_gain = 1 if random.random() < 0.3 else 0
                    if tech_gain:
                        (await asyncio.to_thread(self._update_military_tech, user_id, {"ground_tech": tech_gain}))
                    result_text = "Your spies gathered intelligence!" + (f" (+{tech_gain} ground tech)" if tech_gain else "")

                if spy_losses > 0:
                    (await self.bot.aciv.update_military(user_id, {"spies": -spy_losses}))

                embed = create_embed("🕵️ Stealth Operation Success!", result_text, guilded.Color.purple())
                embed.add_field(name="Spies", value=f"{civ['military']['spies']} → "
                                f"{civ['military']['spies'] - spy_losses}", inline=False)
                await ctx.send(embed=embed)
                try:
                    await ctx.send(f"{target.mention} 🕵️ Your civ was hit by a stealth operation from **{civ['name']}**!")
                except Exception:
                    await ctx.send(f"🕵️ **{target_civ['name']}** was hit by a stealth operation from **{civ['name']}**!")
            else:
                spy_losses = min(random.randint(1, 4), civ['military']['spies'])
                (await self.bot.aciv.update_military(user_id, {"spies": -spy_losses}))
                embed = create_embed("🕵️ Stealth Operation Failed!",
                                     f"Detected by **{target_civ['name']}**! Lost {spy_losses} spies "
                                     f"({civ['military']['spies']} → {civ['military']['spies'] - spy_losses}).",
                                     guilded.Color.red())
                await ctx.send(embed=embed)
                try:
                    await ctx.send(f"{target.mention} 🔍 Your network detected and thwarted a stealth attack from **{civ['name']}**!")
                except Exception:
                    await ctx.send(f"🔍 **{target_civ['name']}** detected and thwarted a stealth attack from **{civ['name']}**!")
        except Exception as e:
            logger.error(f"Error in stealthbattle: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='siege')
    @app_commands.describe(target="Civilization leader to siege")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def siege_city(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.cooldown_seconds("siege")
            if await self._cooldown_blocked(ctx, user_id, 'siege', 'sieging'):
                return

            if not target:
                await ctx.send("🏰 **Siege Warfare**\nUsage: `.siege @user` — e.g. `.siege @rival`\nNeeds 50+ soldiers and a declared war; drains enemy resources, costs upkeep.")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return
            if civ['military']['soldiers'] < 50:
                await ctx.send(f"❌ You need at least 50 soldiers to lay siege "
                               f"(you have {civ['military']['soldiers']:,})! Train with `.train soldiers 50`.")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You can't besiege yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send(f"❌ {target.mention} doesn't have a civilization yet!")
                return
            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "besiege"):
                return

            tech = (await asyncio.to_thread(self._get_military_tech, user_id))
            siege_power = civ['military']['soldiers'] + tech.get("ground_tech", 1) * 10
            defender_resistance = target_civ['military']['soldiers'] + target_civ['territory']['land_size'] / 100
            siege_effectiveness = siege_power / (siege_power + defender_resistance)

            strength_ratio = target_civ['military']['soldiers'] / max(1, civ['military']['soldiers'])
            if strength_ratio < 0.5:
                underdog_resistance = (0.5 - strength_ratio) * 0.15
                siege_effectiveness *= (1 - underdog_resistance)
                await ctx.send("🛡️ **UNDERDOG DEFENSE!** The defenders resist the siege more effectively!")

            resource_drain = {
                "gold": min(int(target_civ['resources']['gold'] * siege_effectiveness * 0.1), target_civ['resources']['gold']),
                "food": min(int(target_civ['resources']['food'] * siege_effectiveness * 0.2), target_civ['resources']['food']),
                "wood": min(int(target_civ['resources']['wood'] * siege_effectiveness * 0.15), target_civ['resources']['wood']),
                "stone": min(int(target_civ['resources']['stone'] * siege_effectiveness * 0.15), target_civ['resources']['stone'])
            }

            maintenance_cost = {"gold": civ['military']['soldiers'] * 2, "food": civ['military']['soldiers'] * 3}
            if not (await self.bot.aciv.can_afford(user_id, maintenance_cost)):
                res = civ.get("resources") or {}
                await ctx.send(
                    f"❌ You can't afford the siege upkeep — nothing was charged.\n"
                    f"Need 🪙 {maintenance_cost['gold']:,} gold (you have {res.get('gold', 0):,}) "
                    f"and 🌾 {maintenance_cost['food']:,} food (you have {res.get('food', 0):,}).")
                return

            if not (await self.bot.aciv.spend_resources(user_id, maintenance_cost)):
                await ctx.send("❌ Siege failed — you were **not** charged. Try again.")
                return
            self._start_cooldown(user_id, 'siege', cooldown_seconds)
            (await self.bot.aciv.update_resources(target_id, {r: -a for r, a in resource_drain.items()}))
            (await self.bot.aciv.update_population(target_id, {"happiness": -15}))
            (await self.bot.aciv.update_population(user_id, {"happiness": -5}))

            embed = create_embed("🏰 Siege in Progress", f"**{self._nation(civ, ctx.author)}** has laid siege to **{self._nation(target_civ, target)}**!", guilded.Color.orange())
            drain_text = "\n".join([f"{'🪙' if r == 'gold' else '🌾' if r == 'food' else '🪨' if r == 'stone' else '🪵'} {format_number(a)} {r.capitalize()}" for r, a in resource_drain.items() if a > 0])
            embed.add_field(name="Enemy Resources Drained", value=drain_text or "None", inline=True)
            embed.add_field(name="Maintenance Cost", value=f"🪙 {format_number(maintenance_cost['gold'])} Gold\n🌾 {format_number(maintenance_cost['food'])} Food", inline=True)

            if civ.get('ideology') == 'destruction':
                extra = {
                    "gold": min(int(target_civ['resources']['gold'] * 0.05), target_civ['resources']['gold']),
                    "food": min(int(target_civ['resources']['food'] * 0.05), target_civ['resources']['food'])
                }
                (await self.bot.aciv.update_resources(target_id, {k: -v for k, v in extra.items()}))
                embed.add_field(name="Destruction Bonus", value=f"Extra damage!\n🪙 {format_number(extra['gold'])} Gold\n🌾 {format_number(extra['food'])} Food", inline=False)

            await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "siege", "Siege Initiated", f"Laying siege to {target_civ['name']}"))
            (await self.bot.adb.log_event(target_id, "besieged", "Under Siege", f"Being sieged by {civ['name']}"))
            try:
                await ctx.send(f"{target.mention} 🏰 Your civilization is under siege by **{civ['name']}**!")
            except Exception:
                await ctx.send(f"🏰 **{target_civ['name']}** is under siege by **{civ['name']}**!")
        except Exception as e:
            logger.error(f"Error in siege: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='find')
    @_user_locked
    async def find_soldiers(self, ctx):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("find", 1) * 60
            if await self._cooldown_blocked(ctx, user_id, 'find', 'searching'):
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            base_chance = 0.5
            min_soldiers = 5
            max_soldiers = 20
            if civ.get('ideology') == 'pacifist':
                base_chance *= 1.9
                max_soldiers = 15
            elif civ.get('ideology') == 'destruction':
                base_chance *= 0.75
                max_soldiers = 30
                min_soldiers = 10

            happiness_mod = 1 + (civ['population']['happiness'] / 100)
            final_chance = min(0.9, base_chance * happiness_mod)

            self._start_cooldown(user_id, 'find', cooldown_seconds)
            if random.random() < final_chance:
                soldiers_found = random.randint(min_soldiers, max_soldiers)
                bonus = 0
                if civ.get('ideology') == 'destruction' and random.random() < 0.2:
                    bonus = soldiers_found // 2
                    soldiers_found += bonus
                (await self.bot.aciv.update_military(user_id, {"soldiers": soldiers_found}))
                before = civ['military']['soldiers']
                embed = create_embed("🔍 Soldiers Found!", f"You've discovered {soldiers_found} wandering soldiers who joined **{civ['name']}** "
                                     f"({before:,} → {before + soldiers_found:,} soldiers)!" +
                                     (f" (including {bonus} coerced)" if bonus else ""), guilded.Color.green())
                if civ.get('ideology') == 'pacifist':
                    embed.add_field(name="Pacifist Note", value="Joined reluctantly, drawn by peaceful ideals.", inline=False)
            else:
                embed = create_embed("🔍 Search Unsuccessful", f"No willing soldiers found — **{civ['name']}** still has {civ['military']['soldiers']:,} soldiers. Try again after the cooldown.", guilded.Color.blue())
                if civ.get('ideology') == 'destruction':
                    embed.add_field(name="Destruction Backfire", value="Your reputation scared away recruits.", inline=False)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in find: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    # Peace semantics (military channel): `.peace @user` sends a plain
    # no-terms offer; the recipient accepts/declines with the buttons,
    # `.accept_peace` (no argument = latest incoming offer), or `.wars`.
    # Diplomacy's `.simplepeace`/`.peacedraft`/`.acceptpeace <id>` and
    # war-depth tribute offers share the peace_offers collection — an
    # offer carrying terms is NOT decidable here, so terms can't be
    # bypassed by accepting through the military path.
    @staticmethod
    def _offer_has_terms(offer):
        terms = offer.get("terms") or {}
        if (offer.get("war_depth") or {}).get("amount"):
            return True
        if offer.get("type") not in (None, "peace"):
            return True
        return any(terms.get(k) for k in
                   ("gold", "annex_territories", "ceasefire_hours",
                    "resources"))

    def _offer_expired(self, offer):
        offered = parse_iso_utc(offer.get("offered_at"))
        return bool(offered and utcnow() - offered
                    > timedelta(hours=PEACE_OFFER_TTL_HOURS))

    def _war_name_for_pair(self, user_a, user_b):
        from bot import war_names
        for war in war_names.ensure_war_names(self.db):
            if {str(war.get("attacker_id")),
                    str(war.get("defender_id"))} == \
                    {str(user_a), str(user_b)} and \
                    war.get("result") == "ongoing":
                return war.get("war_name") or "The War"
        return "The War"

    def _war_points_pair(self, user_id, target_id):
        """(target_points, user_points) for the pair's ongoing war,
        or None — feeds bot peace odds (bot_reactions)."""
        try:
            for war in self.db.get_wars(status="ongoing",
                                        resolve_names=False):
                if {str(war.get("attacker_id")),
                        str(war.get("defender_id"))} == \
                        {str(user_id), str(target_id)}:
                    pts = ((war.get("war_score") or {})
                           .get("points") or {})
                    return (pts.get(str(target_id), 0),
                            pts.get(str(user_id), 0))
        except Exception:
            logger.exception("war points lookup failed")
        return None

    async def _decide_peace(self, offer_id, receiver_id, accept):
        """Shared by buttons + .accept_peace. Returns result text.
        Re-reads the offer/war at decision time (stale-button safe)."""
        offers = await self.bot.adb.get_peace_offers(receiver_id)
        offer = next((o for o in offers if o.get("id") == offer_id), None)
        if not offer:
            return "❌ That peace offer no longer exists (already decided or expired)."
        if str(offer.get("receiver_id")) != str(receiver_id):
            return "❌ That peace offer isn't addressed to you."
        if self._offer_has_terms(offer):
            return ("🕊️ This offer has terms — decide it with its buttons, "
                    "`.wars`, or `.acceptpeace <id>`.")
        offerer_id = str(offer.get("offerer_id"))
        if self._offer_expired(offer):
            await self.bot.adb.update_peace_offer(offer_id, "expired")
            return (f"⌛ That peace offer expired "
                    f"({PEACE_OFFER_TTL_HOURS}h limit). Ask them to send "
                    f"a fresh `.peace`.")
        if not accept:
            await self.bot.adb.update_peace_offer(offer_id, "rejected")
            return "❌ **Peace offer declined.** The war continues."
        if not await asyncio.to_thread(self._check_war, receiver_id,
                                       offerer_id):
            await self.bot.adb.update_peace_offer(offer_id, "expired")
            return "❌ You're no longer at war with them — nothing changed."
        war_name = await asyncio.to_thread(
            self._war_name_for_pair, receiver_id, offerer_id)
        if not await self.bot.adb.end_war(receiver_id, offerer_id, "peace"):
            return "❌ Ending the war failed — the offer stays open. Try again."
        await self.bot.adb.update_peace_offer(offer_id, "accepted")
        await self.bot.aciv.update_population(receiver_id, {"happiness": 15})
        await self.bot.aciv.update_population(offerer_id, {"happiness": 15})
        self._invalidate(receiver_id, offerer_id)
        civ = await self.bot.aciv.get_civilization(receiver_id)
        offerer_civ = await self.bot.aciv.get_civilization(offerer_id)
        await self.bot.adb.log_event(
            receiver_id, "peace_accepted", "Peace Accepted",
            f"Accepted peace with {(offerer_civ or {}).get('name')}")
        await self.bot.adb.log_event(
            offerer_id, "peace_accepted", "Peace Accepted",
            f"Peace accepted by {(civ or {}).get('name')}")
        return (f"🕊️ **Peace achieved!** **{war_name}** is over — "
                f"**{(civ or {}).get('name')}** and "
                f"**{(offerer_civ or {}).get('name')}** are no longer at "
                f"war. Both nations gain +15 happiness.")

    @commands.hybrid_command(name='peace')
    @app_commands.describe(target="Civilization leader to offer peace to")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def make_peace(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            if not target:
                await ctx.send("🕊️ **Peace Offering**\nUsage: `.peace @user` — e.g. `.peace @rival`\n"
                               "They accept/decline with the buttons or `.accept_peace`. "
                               "For tribute/terms use `.wars` or `.peacedraft`.")
                return
            user_id = str(ctx.author.id)
            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return
            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You're already at peace with yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send(f"❌ {target.mention} doesn't have a civilization yet!")
                return
            if self._same_union(civ, target_civ, user_id, target_id):
                await ctx.send("🤝 They're in your union — you're not at war "
                               "with your own partner.")
                return
            if not (await asyncio.to_thread(self._check_war, user_id, target_id)):
                await ctx.send(f"❌ You're not at war with **{target_civ['name']}** — "
                               f"there's no war to end. (`.wars` lists your wars.)")
                return
            from bot import coalition as _coal
            if not await asyncio.to_thread(
                    _coal.is_principal_pair, self.db, user_id, target_id):
                await ctx.send(
                    "⚔️ You're in this war as a coalition "
                    "co-belligerent — only the two nations who "
                    "started it can end the whole war. Your "
                    "separate peace is `.coalition leave`.")
                return
            from bot import bot_countries as _bc_peace
            _target_is_bot = _bc_peace.is_bot(target_civ)
            if _target_is_bot:
                from bot import ally_calls as _ac_cd
                _left = _ac_cd.peace_cooldown_left(civ, target_id)
                if _left:
                    await ctx.send(
                        f"🤖 {_bc_peace.bot_label(target_civ)} "
                        "recently rejected peace — they'll "
                        f"reconsider in {_left}. (`.forcepeace` "
                        "still works if you're winning big.)")
                    return
            offers = (await self.bot.adb.get_peace_offers(user_id))
            _pending_bot_offer = None
            for offer in offers:
                pair = {str(offer.get("offerer_id")),
                        str(offer.get("receiver_id"))}
                if pair == {user_id, target_id} and not self._offer_expired(offer):
                    if str(offer.get("offerer_id")) == user_id:
                        if _target_is_bot and not self._offer_has_terms(offer):
                            # A bot can't answer buttons — and an
                            # offer left pending by the old
                            # ProposalView(int('bot:...')) crash
                            # would block .peace for 24h. Reuse it
                            # and roll the bot's decision now.
                            _pending_bot_offer = offer.get("id")
                            break
                        await ctx.send("⏳ You already have a pending peace offer to them — "
                                       "wait for their answer (expires in 24h).")
                    else:
                        await ctx.send("📥 They already offered you peace — accept with "
                                       "`.accept_peace` or the buttons on their offer.")
                    return

            offer_id = _pending_bot_offer or (
                await self.bot.adb.create_peace_offer(user_id, target_id))
            if not offer_id:
                await ctx.send("❌ Sending the peace offer failed — nothing was sent. Try again.")
                return
            if _target_is_bot:
                # Bots decide instantly (same odds/factors as
                # .simplepeace) — no ProposalView, no DM, no
                # int('bot:...') crash.
                from bot import ally_calls as _ac
                from bot import bot_reactions as _br
                _points = await asyncio.to_thread(
                    self._war_points_pair, user_id, target_id)
                chance, factors = _br.peace_accept_chance(
                    target_civ, civ, {}, "peace", _points)
                accept = random.random() < chance
                if not accept:
                    await asyncio.to_thread(
                        _ac.set_peace_cooldown, self.db,
                        user_id, target_id)
                text = await self._decide_peace(
                    offer_id, target_id, accept)
                await ctx.send(
                    f"🤖 {_bc_peace.bot_label(target_civ)} "
                    f"{'accepted' if accept else 'rejected'} your "
                    f"peace offer (**{chance:.0%}** chance).\n"
                    f"{_ac.format_factors(factors)}\n{text}")
                return
            embed = create_embed(
                "🕊️ Peace Offer",
                f"**{self._nation(civ, ctx.author)}** offers peace to "
                f"**{self._nation(target_civ, target)}**.\n"
                f"Accepting ends the war; both nations gain +15 happiness. "
                f"No payment or terms.\n"
                f"{target.mention}, use the buttons or `.accept_peace`. "
                f"Expires in {PEACE_OFFER_TTL_HOURS} hours.",
                guilded.Color.green())

            async def on_accept(_interaction):
                return await self._decide_peace(offer_id, target_id, True)

            async def on_decline(_interaction):
                return await self._decide_peace(offer_id, target_id, False)

            view = ProposalView(int(target_id), on_accept, on_decline,
                                timeout=PEACE_OFFER_TTL_HOURS * 3600)
            view.message = await ctx.send(
                f"{target.mention} 🕊️ **Peace offer received!**",
                embed=embed, view=view)
            try:
                await target.send(
                    f"🕊️ **{civ['name']}** offered peace to "
                    f"**{target_civ['name']}** in "
                    f"{getattr(ctx.guild, 'name', 'the server')}. "
                    f"Accept with the buttons there or `.accept_peace` "
                    f"(expires in {PEACE_OFFER_TTL_HOURS}h).")
            except Exception:
                pass  # DMs closed: the channel ping above still lands.
        except Exception as e:
            logger.error(f"Error in peace: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong sending the peace offer. Try again.")

    @commands.hybrid_command(name='accept_peace')
    @app_commands.describe(target="Who offered peace (optional — defaults to your latest incoming offer)")
    @_user_locked
    async def accept_peace(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return
            if target is not None and str(target.id) == user_id:
                await ctx.send("❌ You can't accept your own peace offer!")
                return
            offers = (await self.bot.adb.get_peace_offers(user_id))
            incoming = [o for o in offers
                        if str(o.get("receiver_id")) == user_id
                        and not self._offer_expired(o)]
            if target is not None:
                incoming = [o for o in incoming
                            if str(o.get("offerer_id")) == str(target.id)]
            if not incoming:
                who = f" from {target.mention}" if target else ""
                await ctx.send(f"📭 No pending peace offer{who}. "
                               f"Offer one yourself with `.peace @user`, "
                               f"or check `.wars`.")
                return
            if len(incoming) > 1 and target is None:
                lines = "\n".join(
                    f"• **{o.get('offerer_name', 'Unknown')}** — "
                    f"`.accept_peace <@{o.get('offerer_id')}>`"
                    for o in incoming)
                await ctx.send(f"You have {len(incoming)} pending peace "
                               f"offers:\n{lines}")
                return
            offer = incoming[-1]
            text = await self._decide_peace(offer.get("id"), user_id, True)
            await ctx.send(text)
            if text.startswith("🕊️"):
                offerer_id = str(offer.get("offerer_id"))
                try:
                    await ctx.send(f"<@{offerer_id}> 🕊️ **Peace accepted!** The war is over.")
                except Exception:
                    pass
        except Exception as e:
            logger.error(f"Error in accept_peace: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong accepting peace. Try again.")

    # =================================================================
    # CARDS
    # =================================================================
    @commands.hybrid_command(name='cards')
    @_user_locked
    async def manage_cards(self, ctx, action: str = None, *, card_name: str = None):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start`")
            return

        if action is None or action.lower() == 'view':
            purchased = civ.get('purchased_cards', [])
            if not purchased:
                await ctx.send("📭 You have no cards. Buy one with `.buycard`!")
                return
            embed = create_embed("🎴 Your Cards", f"**{civ['name']}** holds {len(purchased)} card(s). "
                                 "Using a card consumes it.", guilded.Color.blue())
            for i, card in enumerate(purchased[:25], 1):
                embed.add_field(name=f"{i}. {card.get('name', 'Unknown card')}",
                                value=f"Type: {card.get('type', '?')}\n{card.get('description', '')}\nUse: `.cards use \"{card.get('name', '')}\"`",
                                inline=False)
            if len(purchased) > 25:
                embed.set_footer(text=f"…and {len(purchased) - 25} more")
            await ctx.send(embed=embed)
        elif action.lower() == 'use':
            if not card_name:
                await ctx.send("❌ Please specify a card name: `.cards use \"Card Name\"`")
                return
            purchased = list(civ.get('purchased_cards', []))
            card = next((c for c in purchased
                         if str(c.get('name', '')).lower() == card_name.strip().strip('"').lower()), None)
            if not card:
                names = ", ".join(c.get('name', '?') for c in purchased[:10]) or "none"
                await ctx.send(f"❌ You don't have a card named '{card_name}'. Your cards: {names}. "
                               f"See `.cards view`.")
                return
            effect = card.get('effect') or {}
            if card['type'] == 'bonus':
                bonuses = civ.get('bonuses', {})
                for key, value in effect.items():
                    bonuses[key] = bonuses.get(key, 0) + value
                (await self.bot.adb.update_civilization(user_id, {"bonuses": bonuses}))
            else:
                for res in ["gold", "food", "stone", "wood"]:
                    if res in effect:
                        (await self.bot.aciv.update_resources(user_id, {res: effect[res]}))
                for mil in ["soldiers", "spies", "tech_level"]:
                    if mil in effect:
                        (await self.bot.aciv.update_military(user_id, {mil: effect[mil]}))
                for pop in ["citizens", "happiness"]:
                    if pop in effect:
                        (await self.bot.aciv.update_population(user_id, {pop: effect[pop]}))
            purchased.remove(card)
            if not (await self.bot.adb.update_civilization(user_id, {"purchased_cards": purchased})):
                await ctx.send(f"⚠️ **{card.get('name')}**'s effect applied, but removing it "
                               f"from your hand failed — tell an admin before reusing it.")
                return
            self._invalidate(user_id)
            effect_text = ", ".join(f"{'+' if isinstance(v, (int, float)) and v >= 0 else ''}{v} {k}"
                                    for k, v in effect.items()) or "no numeric effect"
            await ctx.send(f"✅ Used **{card.get('name')}** ({effect_text})! "
                           f"Cards left: {len(purchased)}.")
        else:
            await ctx.send("❌ Invalid action. Usage: `.cards view` or `.cards use \"Card Name\"` — e.g. `.cards use \"War Bonds\"`.")

    # =================================================================
    # BORDERS
    # =================================================================

    @commands.hybrid_command(name='addborder')
    @_user_locked
    async def add_border(self, ctx):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("addborder", 5) * 60
            if await self._cooldown_blocked(ctx, user_id, 'addborder', 'adding another border'):
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            border_info = (await asyncio.to_thread(self._get_border_info, user_id))
            if border_info.get("has_border", False):
                await ctx.send(f"❌ **{civ['name']}** already has a border "
                               f"(strength {border_info.get('border_strength', 0)}, "
                               f"{border_info.get('border_soldiers', 0)} soldiers). "
                               f"Use `.borderinfo`, or `.removeborder` first.")
                return
            border_cost = config.MILITARY["border_cost"]
            if not (await self.bot.aciv.can_afford(user_id, border_cost)):
                res = civ.get("resources") or {}
                await ctx.send(
                    f"❌ Not enough resources — nothing was charged. Need "
                    f"🪙 {border_cost['gold']:,} gold (have {res.get('gold', 0):,}), "
                    f"🪨 {border_cost['stone']:,} stone (have {res.get('stone', 0):,}), "
                    f"🪵 {border_cost['wood']:,} wood (have {res.get('wood', 0):,}).")
                return

            if not (await self.bot.aciv.spend_resources(user_id, border_cost)):
                await ctx.send("❌ Building the border failed — you were **not** charged.")
                return
            if not (await asyncio.to_thread(self._update_border, user_id, {"has_border": True, "border_strength": 100, "border_soldiers": 0})):
                await self.bot.aciv.update_resources(user_id, border_cost)  # refund
                await ctx.send("❌ Building the border failed — your payment was refunded.")
                return
            self._start_cooldown(user_id, 'addborder', cooldown_seconds)
            self._invalidate(user_id)

            embed = create_embed("🛡️ Border Established!", f"**{civ['name']}** built a defensive border!", guilded.Color.green())
            embed.add_field(name="Border Strength", value="100/100", inline=True)
            embed.add_field(name="Cost", value=f"🪙 {format_number(border_cost['gold'])} Gold\n🪨 {format_number(border_cost['stone'])} Stone\n🪵 {format_number(border_cost['wood'])} Wood", inline=True)
            embed.add_field(name="Next Steps", value="Use `.rectract <percentage>` to assign soldiers to your border!", inline=False)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in addborder: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='removeborder')
    @_user_locked
    async def remove_border(self, ctx):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("removeborder", 2) * 60
            if await self._cooldown_blocked(ctx, user_id, 'removeborder', 'removing your border'):
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            border_info = (await asyncio.to_thread(self._get_border_info, user_id))
            if not border_info.get("has_border", False):
                await ctx.send("❌ You don't have a border to remove!")
                return

            soldiers_to_return = border_info.get("border_soldiers", 0)
            # Clear the border first: if that write fails, soldiers stay
            # on the border instead of being duplicated into the army.
            if not (await asyncio.to_thread(self._update_border, user_id, {"has_border": False, "border_strength": 0, "border_soldiers": 0})):
                await ctx.send("❌ Removing the border failed — nothing changed.")
                return
            if soldiers_to_return > 0:
                await self.bot.aciv.update_military(user_id, {"soldiers": soldiers_to_return})
            self._start_cooldown(user_id, 'removeborder', cooldown_seconds)
            self._invalidate(user_id)
            before = civ['military']['soldiers']
            embed = create_embed("🛡️ Border Removed!", f"**{civ['name']}** dismantled their defensive border "
                                 f"(strength {border_info.get('border_strength', 0)} → 0; "
                                 f"rebuilding costs the full `.addborder` price again).", guilded.Color.blue())
            embed.add_field(name="Soldiers Returned",
                            value=f"⚔️ {format_number(soldiers_to_return)} soldiers "
                                  f"(main army {before:,} → {before + soldiers_to_return:,})",
                            inline=False)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in removeborder: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='rectract', aliases=['retract'])
    @_user_locked
    async def rectract_soldiers(self, ctx, percentage: int = None):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("rectract", 1) * 60
            if await self._cooldown_blocked(ctx, user_id, 'rectract', 'assigning soldiers'):
                return

            if percentage is None or percentage < 1 or percentage > 100:
                await ctx.send("❌ Percentage must be 1–100. Usage: `.rectract <percentage>` — e.g. `.rectract 50` assigns half your army to the border (alias: `.retract`).")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            border_info = (await asyncio.to_thread(self._get_border_info, user_id))
            if not border_info.get("has_border", False):
                await ctx.send("❌ You need to build a border first! Use `.addborder`")
                return

            current_border_strength = border_info.get("border_strength", 0)
            current_border_soldiers = border_info.get("border_soldiers", 0)
            available_soldiers = civ['military']['soldiers']

            if available_soldiers == 0:
                await ctx.send("❌ You don't have any soldiers!")
                return

            soldiers_to_assign = min((available_soldiers * percentage) // 100, available_soldiers)
            if soldiers_to_assign == 0:
                await ctx.send("❌ That percentage would assign 0 soldiers.")
                return

            new_border_soldiers = current_border_soldiers + soldiers_to_assign
            border_strength_increase = soldiers_to_assign * 2

            # Debit the army first; roll back if the border write fails
            # so soldiers can't exist in both places.
            if not (await self.bot.aciv.update_military(user_id, {"soldiers": -soldiers_to_assign})):
                await ctx.send("❌ Assigning soldiers failed — nothing changed.")
                return
            if not (await asyncio.to_thread(self._update_border, user_id, {
                    "border_soldiers": new_border_soldiers,
                    "border_strength": current_border_strength + border_strength_increase})):
                await self.bot.aciv.update_military(user_id, {"soldiers": soldiers_to_assign})
                await ctx.send("❌ Assigning soldiers failed — they stayed in your main army.")
                return
            self._start_cooldown(user_id, 'rectract', cooldown_seconds)
            self._invalidate(user_id)
            embed = create_embed("🛡️ Soldiers Assigned!", f"**{civ['name']}** assigned {format_number(soldiers_to_assign)} soldiers to the border.", guilded.Color.green())
            embed.add_field(name="Border Soldiers", value=f"⚔️ {current_border_soldiers:,} → {new_border_soldiers:,}", inline=True)
            embed.add_field(name="Border Strength", value=f"🛡️ {current_border_strength:,} → {current_border_strength + border_strength_increase:,}", inline=True)
            embed.add_field(name="Main Army", value=f"⚔️ {available_soldiers:,} → {available_soldiers - soldiers_to_assign:,}", inline=True)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in rectract: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='retrieve')
    @_user_locked
    async def retrieve_soldiers(self, ctx, percentage: int = None):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("retrieve", 1) * 60
            if await self._cooldown_blocked(ctx, user_id, 'retrieve', 'retrieving soldiers'):
                return

            if percentage is None or percentage < 1 or percentage > 100:
                await ctx.send("❌ Percentage must be 1–100. Usage: `.retrieve <percentage>` — e.g. `.retrieve 50` brings half the border soldiers back.")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            border_info = (await asyncio.to_thread(self._get_border_info, user_id))
            if not border_info.get("has_border", False):
                await ctx.send("❌ You need to build a border first! Use `.addborder`")
                return

            current_border_strength = border_info.get("border_strength", 0)
            current_border_soldiers = border_info.get("border_soldiers", 0)

            if current_border_soldiers == 0:
                await ctx.send("❌ No soldiers assigned to your border!")
                return

            soldiers_to_retrieve = min((current_border_soldiers * percentage) // 100, current_border_soldiers)
            if soldiers_to_retrieve == 0:
                await ctx.send(f"❌ {percentage}% of {current_border_soldiers} border soldiers "
                               f"rounds to 0 — use a bigger percentage.")
                return
            strength_loss = (current_border_strength * soldiers_to_retrieve) // current_border_soldiers
            new_border_strength = max(1, current_border_strength - strength_loss)
            new_border_soldiers = current_border_soldiers - soldiers_to_retrieve

            if not (await asyncio.to_thread(self._update_border, user_id, {
                    "border_soldiers": new_border_soldiers,
                    "border_strength": new_border_strength})):
                await ctx.send("❌ Retrieving soldiers failed — nothing changed.")
                return
            if not (await self.bot.aciv.update_military(user_id, {"soldiers": soldiers_to_retrieve})):
                await asyncio.to_thread(self._update_border, user_id, {
                    "border_soldiers": current_border_soldiers,
                    "border_strength": current_border_strength})
                await ctx.send("❌ Retrieving soldiers failed — they stayed on the border.")
                return
            self._start_cooldown(user_id, 'retrieve', cooldown_seconds)
            self._invalidate(user_id)
            before = civ['military']['soldiers']
            embed = create_embed("🛡️ Soldiers Retrieved!", f"**{civ['name']}** retrieved {format_number(soldiers_to_retrieve)} soldiers.", guilded.Color.blue())
            embed.add_field(name="Border Soldiers", value=f"⚔️ {current_border_soldiers:,} → {new_border_soldiers:,}", inline=True)
            embed.add_field(name="Border Strength", value=f"🛡️ {current_border_strength:,} → {new_border_strength:,}", inline=True)
            embed.add_field(name="Main Army", value=f"⚔️ {before:,} → {before + soldiers_to_retrieve:,}", inline=True)
            if new_border_strength < 50:
                embed.add_field(name="⚠️ Warning", value="Border strength is low!", inline=False)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in retrieve: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='borderinfo')
    async def border_info(self, ctx):
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("borderinfo", 1) * 60
            if await self._cooldown_blocked(ctx, user_id, 'borderinfo', 'checking your border'):
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            border_info = (await asyncio.to_thread(self._get_border_info, user_id))
            if not border_info.get("has_border", False):
                embed = create_embed("🛡️ Border Status", "You don't have a defensive border yet!", guilded.Color.blue())
                embed.add_field(name="How to Build", value="Use `.addborder` to build a defensive border.", inline=False)
            else:
                strength = border_info.get("border_strength", 0)
                soldiers = border_info.get("border_soldiers", 0)
                embed = create_embed("🛡️ Border Status", f"**{civ['name']}**'s defensive border", guilded.Color.green())
                embed.add_field(name="Border Strength", value=f"🛡️ {format_number(strength)}", inline=True)
                embed.add_field(name="Border Soldiers", value=f"⚔️ {format_number(soldiers)}", inline=True)
                embed.add_field(name="Main Army", value=f"⚔️ {format_number(civ['military']['soldiers'])}", inline=True)
                defense_bonus = min(50, strength // 10)
                embed.add_field(name="Defense Bonus", value=f"🛡️ +{defense_bonus}% in defensive battles", inline=False)
                embed.add_field(name="Management", value="Use `.rectract <percentage>` to assign\nUse `.retrieve <percentage>` to retrieve", inline=False)
            self._start_cooldown(user_id, 'borderinfo', cooldown_seconds)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in borderinfo: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong reading your border. Try again.")

    # =================================================================
    # NAVY / AIRFORCE / TECH / TRAINING
    # =================================================================

    async def _build_port(self, user_id):
        """Charge-once port build. Returns (status, message) where
        status is 'built' | 'already' | 'poor' | 'nociv' | 'failed'.
        Re-checks ownership + funds on a fresh civ read, so a double
        click / double invoke can never charge twice."""
        from bot.port import PORT_COST_GOLD, has_port
        civ = await self.bot.aciv.get_civilization(user_id)
        if not civ:
            return "nociv", ("❌ You need to start a civilization "
                             "first! Use `.start`")
        if has_port(civ):
            return "already", (
                "⚓ You already have a **port** — it's a one-time "
                "build, so nothing was charged. Attack overseas "
                "anywhere: `.declare <nation>` then "
                "`.attack <nation> 5 naval`.")
        gold = (civ.get("resources") or {}).get("gold", 0)
        if gold < PORT_COST_GOLD:
            return "poor", (
                f"❌ A port costs **{PORT_COST_GOLD:,} gold** "
                f"(one-time) — you have {gold:,}, need "
                f"{PORT_COST_GOLD - gold:,} more. Nothing was "
                "charged.")
        if not (await self.bot.aciv.spend_resources(
                user_id, {"gold": PORT_COST_GOLD})):
            return "failed", ("❌ Building the port failed — you "
                              "were **not** charged. Try again.")
        ok = await self.bot.adb.update_civilization(user_id, {
            "has_port": True,
            "port_built_at": utcnow().isoformat()})
        if not ok:
            await self.bot.aciv.update_resources(
                user_id, {"gold": PORT_COST_GOLD})
            return "failed", ("❌ Building the port failed — your "
                              f"{PORT_COST_GOLD:,} gold was refunded.")
        self._invalidate(user_id)
        return "built", (
            f"⚓ **Port built for {civ.get('name', 'your nation')}!** "
            f"−{PORT_COST_GOLD:,} gold "
            f"({gold:,} → {gold - PORT_COST_GOLD:,}). One-time, "
            "permanent. You can now declare war and attack "
            "**overseas on ANY country** — no border, no navy ships "
            "needed — and `.expand` into unclaimed land anywhere. "
            "Try `.declare <far nation>` then "
            "`.attack <far nation> 5 naval`.")

    @commands.hybrid_command(name='buildport', aliases=['port'])
    @app_commands.describe(
        confirm="Type 'confirm' to build without the button")
    @_user_locked
    async def build_port(self, ctx, confirm: str = None):
        """⚓ Build a port (5,000 gold, one-time): attack overseas anywhere."""
        from bot.port import PORT_COST_GOLD, has_port, status_line
        try:
            user_id = str(ctx.author.id)
            civ = await self.bot.aciv.get_civilization(user_id)
            if not civ:
                await ctx.send("❌ You need to start a civilization "
                               "first! Use `.start`")
                return
            if has_port(civ):
                _status, msg = await self._build_port(user_id)
                await ctx.send(msg)
                return
            gold = (civ.get("resources") or {}).get("gold", 0)
            if str(confirm or "").lower() in ("confirm", "yes",
                                               "build"):
                _status, msg = await self._build_port(user_id)
                await ctx.send(msg)
                return
            embed = create_embed(
                "⚓ Build a Port?",
                "One-time long-term investment: your expedition "
                "fleet can reach **any country overseas** — declare "
                "war and attack anywhere, no shared border and no "
                "navy ships needed. Also `.expand` into unclaimed "
                "land anywhere. Permanent; built once, never "
                "charged again.",
                guilded.Color.blue())
            embed.add_field(
                name="Cost",
                value=(f"🪙 {PORT_COST_GOLD:,} gold "
                       f"(you have {gold:,} → "
                       f"{gold - PORT_COST_GOLD:,} after)"),
                inline=True)
            embed.add_field(name="Status", value=status_line(civ),
                            inline=False)
            if gold < PORT_COST_GOLD:
                embed.add_field(
                    name="Not yet",
                    value=(f"You need {PORT_COST_GOLD - gold:,} "
                           "more gold — nothing was charged."),
                    inline=False)
                await ctx.send(embed=embed)
                return
            view = ConfirmView(
                ctx.author.id, timeout=60,
                confirm_label=f"Build port — {PORT_COST_GOLD:,} gold",
                cancel_label="Not yet")
            view.message = await ctx.send(embed=embed, view=view)
            await view.wait()
            if not view.confirmed:
                await ctx.send("⚓ Port not built — nothing was "
                               "charged.")
                return
            _status, msg = await self._build_port(user_id)
            await ctx.send(msg)
        except Exception as e:
            logger.error(f"Error in buildport: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were "
                           "charged, check `.status` / `.port`; "
                           "otherwise just try again.")

    @commands.hybrid_command(name='buildship')
    @app_commands.describe(ship_type="Type of ship", amount="How many")
    @app_commands.choices(ship_type=[
        app_commands.Choice(name="frigate", value="frigate"),
        app_commands.Choice(name="destroyer", value="destroyer"),
        app_commands.Choice(name="battleship", value="battleship"),
        app_commands.Choice(name="aircraft_carrier", value="aircraft_carrier"),
        app_commands.Choice(name="submarine", value="submarine"),
    ])
    @_user_locked
    async def build_ship(self, ctx, ship_type: Optional[Literal["frigate", "destroyer", "battleship", "aircraft_carrier", "submarine"]] = None, amount: int = 1):
        try:
            user_id = str(ctx.author.id)
            if not ship_type:
                embed = create_embed("🚢 Build Ships", "Build navy ships!", guilded.Color.blue())
                ship_list = []
                for key, data in SHIP_TYPES.items():
                    ship_list.append(f"**{data['name']}** (`{key}`) – 🪙{data['cost_gold']} 🪵{data['cost_wood']} 🪨{data['cost_stone']}\n{data['description']}")
                embed.add_field(name="Available Ships", value="\n\n".join(ship_list), inline=False)
                embed.add_field(name="Usage", value=f"`.buildship <type> <amount>` — e.g. `.buildship frigate 3` (1–{MAX_BUILD_AMOUNT:,})", inline=False)
                await ctx.send(embed=embed)
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            ship_type = ship_type.lower()
            if ship_type not in SHIP_TYPES:
                await ctx.send(f"❌ Invalid ship type `{ship_type}`! Choose from: {', '.join(SHIP_TYPES.keys())} — e.g. `.buildship frigate 3`.")
                return
            if amount < 1 or amount > MAX_BUILD_AMOUNT:
                await ctx.send(f"❌ Amount must be 1–{MAX_BUILD_AMOUNT:,}. Usage: `.buildship {ship_type} 3`")
                return

            ship_data = SHIP_TYPES[ship_type]
            total_cost = {
                "gold": ship_data["cost_gold"] * amount,
                "wood": ship_data["cost_wood"] * amount,
                "stone": ship_data["cost_stone"] * amount
            }
            if not (await self.bot.aciv.can_afford(user_id, total_cost)):
                res = civ.get("resources") or {}
                await ctx.send(
                    f"❌ Not enough resources for {amount}× {ship_data['name']} — nothing was charged.\n"
                    f"Need 🪙 {total_cost['gold']:,} gold (have {res.get('gold', 0):,}), "
                    f"🪵 {total_cost['wood']:,} wood (have {res.get('wood', 0):,}), "
                    f"🪨 {total_cost['stone']:,} stone (have {res.get('stone', 0):,}).")
                return
            before = (await asyncio.to_thread(self._get_navy, user_id)).get(ship_type, 0)
            if not (await self.bot.aciv.spend_resources(user_id, total_cost)):
                await ctx.send("❌ Building failed — you were **not** charged.")
                return
            if not (await asyncio.to_thread(self._update_navy, user_id, {ship_type: amount})):
                await self.bot.aciv.update_resources(user_id, total_cost)  # refund
                await ctx.send("❌ Building failed — your payment was refunded.")
                return
            self._invalidate(user_id)
            embed = create_embed("🚢 Ship Build Complete!", f"Built **{amount} {ship_data['name']}(s)** for **{civ['name']}**: "
                                 f"{ship_data['name']}s **{before} → {before + amount}**.", guilded.Color.green())
            embed.add_field(name="Cost", value=f"🪙 {format_number(total_cost['gold'])} Gold\n🪵 {format_number(total_cost['wood'])} Wood\n🪨 {format_number(total_cost['stone'])} Stone", inline=True)
            embed.add_field(name="Fleet", value="See the whole fleet with `.navy`", inline=True)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in buildship: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='buildplane')
    @app_commands.describe(plane_type="Type of plane", amount="How many")
    @app_commands.choices(plane_type=[
        app_commands.Choice(name="fighter", value="fighter"),
        app_commands.Choice(name="attacker", value="attacker"),
        app_commands.Choice(name="bomber", value="bomber"),
    ])
    @_user_locked
    async def build_plane(self, ctx, plane_type: Optional[Literal["fighter", "attacker", "bomber"]] = None, amount: int = 1):
        try:
            user_id = str(ctx.author.id)
            if not plane_type:
                embed = create_embed("✈️ Build Planes", "Build airforce planes!", guilded.Color.blue())
                plane_list = []
                for key, data in PLANE_TYPES.items():
                    reqs = ""
                    if key in ["attacker", "bomber"]:
                        reqs = " (Requires Industrial Revolution + Air Tech 3)"
                    plane_list.append(f"**{data['name']}** (`{key}`) – 🪙{data['cost_gold']} 🪵{data['cost_wood']} 🪨{data['cost_stone']}\nRange: {data['range']} subregions{reqs}\n{data['description']}")
                embed.add_field(name="Available Planes", value="\n\n".join(plane_list), inline=False)
                embed.add_field(name="Usage", value=f"`.buildplane <type> <amount>` — e.g. `.buildplane fighter 3` (1–{MAX_BUILD_AMOUNT:,})", inline=False)
                await ctx.send(embed=embed)
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            plane_type = plane_type.lower()
            if plane_type not in PLANE_TYPES:
                await ctx.send(f"❌ Invalid plane type `{plane_type}`! Choose from: {', '.join(PLANE_TYPES.keys())} — e.g. `.buildplane fighter 3`.")
                return
            if amount < 1 or amount > MAX_BUILD_AMOUNT:
                await ctx.send(f"❌ Amount must be 1–{MAX_BUILD_AMOUNT:,}. Usage: `.buildplane {plane_type} 3`")
                return

            if plane_type in ["attacker", "bomber"]:
                if not (await asyncio.to_thread(self._has_completed_industrial, user_id)):
                    await ctx.send("❌ You must complete the Industrial Revolution before building attackers or bombers!")
                    return
                tech = (await asyncio.to_thread(self._get_military_tech, user_id))
                if tech.get("air_tech", 1) < 3:
                    await ctx.send("❌ You need Air Tech level 3 or higher to build attackers or bombers!")
                    return

            plane_data = PLANE_TYPES[plane_type]
            total_cost = {
                "gold": plane_data["cost_gold"] * amount,
                "wood": plane_data["cost_wood"] * amount,
                "stone": plane_data["cost_stone"] * amount
            }
            if not (await self.bot.aciv.can_afford(user_id, total_cost)):
                res = civ.get("resources") or {}
                await ctx.send(
                    f"❌ Not enough resources for {amount}× {plane_data['name']} — nothing was charged.\n"
                    f"Need 🪙 {total_cost['gold']:,} gold (have {res.get('gold', 0):,}), "
                    f"🪵 {total_cost['wood']:,} wood (have {res.get('wood', 0):,}), "
                    f"🪨 {total_cost['stone']:,} stone (have {res.get('stone', 0):,}).")
                return
            before = (await asyncio.to_thread(self._get_airforce, user_id)).get(plane_type, 0)
            if not (await self.bot.aciv.spend_resources(user_id, total_cost)):
                await ctx.send("❌ Building failed — you were **not** charged.")
                return
            if not (await asyncio.to_thread(self._update_airforce, user_id, {plane_type: amount})):
                await self.bot.aciv.update_resources(user_id, total_cost)  # refund
                await ctx.send("❌ Building failed — your payment was refunded.")
                return
            self._invalidate(user_id)
            embed = create_embed("✈️ Plane Build Complete!", f"Built **{amount} {plane_data['name']}(s)** for **{civ['name']}**: "
                                 f"{plane_data['name']}s **{before} → {before + amount}**.", guilded.Color.green())
            embed.add_field(name="Cost", value=f"🪙 {format_number(total_cost['gold'])} Gold\n🪵 {format_number(total_cost['wood'])} Wood\n🪨 {format_number(total_cost['stone'])} Stone", inline=True)
            embed.add_field(name="Fleet", value="See the whole fleet with `.airforce`", inline=True)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in buildplane: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='tech')
    @app_commands.describe(branch="Tech branch", amount="How many levels (default 1)")
    @app_commands.choices(branch=[
        app_commands.Choice(name="ground", value="ground"),
        app_commands.Choice(name="naval", value="naval"),
        app_commands.Choice(name="air", value="air"),
        app_commands.Choice(name="status", value="status"),
    ])
    @_user_locked
    async def upgrade_tech(self, ctx, branch: Optional[Literal["ground", "naval", "air", "status"]] = None, amount: int = 1):
        try:
            user_id = str(ctx.author.id)
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            if not branch:
                embed = create_embed("🔬 Military Tech Upgrade", f"Upgrade for {config.MILITARY['tech_upgrade_cost']} gold per level.", guilded.Color.blue())
                embed.add_field(name="Branches", value="`ground` – soldiers\n`naval` – ships\n`air` – planes\n`status` – view current tech", inline=False)
                embed.add_field(name="Usage", value="`.tech <branch> [amount]` — e.g. `.tech ground 2` (max level 10)", inline=False)
                await ctx.send(embed=embed)
                return

            if branch == "status":
                tech = (await asyncio.to_thread(self._get_military_tech, user_id))
                embed = create_embed("🔬 Current Military Tech", f"**{civ['name']}**'s technology levels:", guilded.Color.blue())
                embed.add_field(name="Ground Tech", value=f"Level {tech.get('ground_tech', 1)}", inline=True)
                embed.add_field(name="Naval Tech", value=f"Level {tech.get('naval_tech', 1)}", inline=True)
                embed.add_field(name="Air Tech", value=f"Level {tech.get('air_tech', 1)}", inline=True)
                await ctx.send(embed=embed)
                return

            branch = branch.lower()
            if branch not in ["ground", "naval", "air"]:
                await ctx.send(f"❌ Invalid branch `{branch}`! Choose `ground`, `naval`, `air` or `status` — e.g. `.tech ground 2`.")
                return
            if amount < 1 or amount > 9:
                await ctx.send("❌ Amount must be 1–9 levels (tech caps at level 10). Usage: `.tech ground 2`")
                return

            tech = (await asyncio.to_thread(self._get_military_tech, user_id))
            current_level = tech.get(f"{branch}_tech", 1)
            if current_level + amount > 10:
                await ctx.send(f"❌ {branch.capitalize()} Tech caps at level 10 — you're at "
                               f"{current_level}, so you can buy at most {10 - current_level} more. "
                               f"Nothing was charged.")
                return

            cost = config.MILITARY['tech_upgrade_cost'] * amount
            if not (await self.bot.aciv.can_afford(user_id, {"gold": cost})):
                await ctx.send(f"❌ Not enough gold — nothing was charged. Need 🪙 {cost:,} "
                               f"(you have {(civ.get('resources') or {}).get('gold', 0):,}).")
                return
            if not (await self.bot.aciv.spend_resources(user_id, {"gold": cost})):
                await ctx.send("❌ Tech upgrade failed — you were **not** charged.")
                return
            if not (await asyncio.to_thread(self._update_military_tech, user_id, {f"{branch}_tech": amount})):
                await self.bot.aciv.update_resources(user_id, {"gold": cost})
                await ctx.send("❌ Tech upgrade failed — your gold was refunded.")
                return
            self._invalidate(user_id)

            new_level = current_level + amount
            embed = create_embed("🔬 Tech Upgrade Complete!", f"**{branch.capitalize()} Tech** increased from **{current_level}** to **{new_level}**!", guilded.Color.green())
            embed.add_field(name="Cost", value=f"🪙 {format_number(cost)} Gold", inline=True)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in tech: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='trainboost')
    @app_commands.describe(amount="How many training levels (default 1)")
    @_user_locked
    async def train_boost(self, ctx, amount: int = 1):
        try:
            user_id = str(ctx.author.id)
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            training = (await asyncio.to_thread(self._get_training, user_id))
            current_level = training.get("level", 0)
            if current_level >= 3:
                await ctx.send("❌ Training level is already at maximum (level 3)!")
                return
            if amount < 1 or amount > 3:
                await ctx.send(f"❌ Amount must be 1–3 (training caps at level 3; you're at "
                               f"{current_level}). Usage: `.trainboost 1`")
                return

            new_level = min(current_level + amount, 3)
            actual_increase = new_level - current_level
            if actual_increase == 0:
                await ctx.send("❌ Already at max level!")
                return

            cost = config.MILITARY['tech_upgrade_cost'] * actual_increase
            if not (await self.bot.aciv.can_afford(user_id, {"gold": cost})):
                await ctx.send(f"❌ Not enough gold — nothing was charged. Need 🪙 {cost:,} "
                               f"(you have {(civ.get('resources') or {}).get('gold', 0):,}).")
                return
            if not (await self.bot.aciv.spend_resources(user_id, {"gold": cost})):
                await ctx.send("❌ Training upgrade failed — you were **not** charged.")
                return
            if not (await asyncio.to_thread(self._update_training, user_id, {"level": actual_increase})):
                await self.bot.aciv.update_resources(user_id, {"gold": cost})
                await ctx.send("❌ Training upgrade failed — your gold was refunded.")
                return
            self._invalidate(user_id)

            embed = create_embed("⚔️ Training Level Up!",
                                 f"Training level increased from **{current_level}** to **{new_level}**!\n"
                                 f"Multiplier: {TRAINING_LEVELS[current_level]}x → {TRAINING_LEVELS[new_level]}x (up to {MAX_BOOSTED_SOLDIERS} soldiers)",
                                 guilded.Color.gold())
            embed.add_field(name="Cost", value=f"🪙 {format_number(cost)} Gold", inline=True)
            if actual_increase < amount:
                embed.add_field(name="Note", value=f"You asked for +{amount} but level 3 is the cap, "
                                f"so you were only charged for +{actual_increase}.", inline=False)
            await ctx.send(embed=embed)
        except Exception as e:
            logger.error(f"Error in trainboost: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong with trainboost. Try again.")

    @commands.hybrid_command(name='navy')
    async def show_navy(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start`")
            return

        navy, tech = await asyncio.gather(
            asyncio.to_thread(self._get_navy, user_id),
            asyncio.to_thread(self._get_military_tech, user_id))
        naval_tech = tech.get("naval_tech", 1)

        embed = create_embed("🚢 Navy Fleet", f"**{civ['name']}**'s naval forces (Naval Tech: {naval_tech})", guilded.Color.blue())
        total_ships = 0
        total_strength = 0
        for ship_type, count in navy.items():
            if count > 0:
                ship_data = SHIP_TYPES.get(ship_type)
                if not ship_data:
                    continue
                strength = count * ship_data["strength"] * naval_tech
                total_ships += count
                total_strength += strength
                embed.add_field(name=ship_data["name"], value=f"Count: {count}\nStrength: {format_number(strength)}", inline=True)
        if total_ships == 0:
            embed.description += "\n\n**No ships built yet!** Use `.buildship`."
        else:
            embed.add_field(name="Total Ships", value=format_number(total_ships), inline=True)
            embed.add_field(name="Total Naval Strength", value=format_number(total_strength), inline=True)
        await ctx.send(embed=embed)

    @commands.hybrid_command(name='airforce')
    async def show_airforce(self, ctx):
        user_id = str(ctx.author.id)
        civ = (await self.bot.aciv.get_civilization(user_id))
        if not civ:
            await ctx.send("❌ You need to start a civilization first! Use `.start`")
            return

        air, tech = await asyncio.gather(
            asyncio.to_thread(self._get_airforce, user_id),
            asyncio.to_thread(self._get_military_tech, user_id))
        air_tech = tech.get("air_tech", 1)

        embed = create_embed("✈️ Airforce Fleet", f"**{civ['name']}**'s air forces (Air Tech: {air_tech})", guilded.Color.blue())
        total_planes = 0
        total_strength = 0
        for plane_type, count in air.items():
            if count > 0:
                plane_data = PLANE_TYPES.get(plane_type)
                if not plane_data:
                    continue
                strength = count * plane_data["strength"] * air_tech
                total_planes += count
                total_strength += strength
                embed.add_field(name=plane_data["name"],
                                value=f"Count: {count}\nStrength: {format_number(strength)}\nRange: {plane_data['range']} subregion(s)",
                                inline=True)
        if total_planes == 0:
            embed.description += "\n\n**No planes built yet!** Use `.buildplane`."
        else:
            embed.add_field(name="Total Planes", value=format_number(total_planes), inline=True)
            embed.add_field(name="Total Air Strength", value=format_number(total_strength), inline=True)
        await ctx.send(embed=embed)

    # =================================================================
    # NAVAL/AIR ATTACKS
    # =================================================================

    @commands.hybrid_command(name='navalattack')
    @app_commands.describe(target="Civilization leader")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def naval_attack(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.cooldown_seconds("navalattack")
            if await self._cooldown_blocked(ctx, user_id, 'navalattack', 'launching a naval attack'):
                return

            if not target:
                await ctx.send("🚢 **Naval Attack**\nUsage: `.navalattack @user` — e.g. `.navalattack @rival`\nRequires a declared war and 1+ ships (`.buildship`). Fleet battle only; to capture a coastal province use `.attack <nation> 5 naval`.")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You cannot attack yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send("❌ Target user doesn't have a civilization!")
                return

            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "navally attack",
                                             range_kind="naval"):
                return

            my_navy = (await asyncio.to_thread(self._get_navy, user_id))
            total_ships = sum(my_navy.values())
            if total_ships < 1:
                await ctx.send("❌ You need at least 1 ship! Build one with `.buildship frigate 1`.")
                return
            their_ships = sum((await asyncio.to_thread(self._get_navy, target_id)).values())
            self._start_cooldown(user_id, 'navalattack', cooldown_seconds)

            attacker_strength, defender_strength = await asyncio.gather(
                asyncio.to_thread(self._get_naval_strength, user_id),
                asyncio.to_thread(self._get_naval_strength, target_id))

            from bot.battle_tactics import DEFENDER_ROLL as _DR
            att_roll = random.uniform(*_DR)
            def_roll = random.uniform(*_DR)
            att_final = attacker_strength * att_roll
            def_final = defender_strength * def_roll

            if att_final > def_final:
                margin = att_final / max(1, def_final)
                defender_losses = min(int(total_ships * 0.3 * margin), their_ships)
                attacker_losses = min(int(total_ships * 0.1), total_ships)
                gold_stolen = min(int(target_civ['resources']['gold'] * 0.1 * margin), target_civ['resources']['gold'])
                food_stolen = min(int(target_civ['resources']['food'] * 0.05 * margin), target_civ['resources']['food'])
                (await self.bot.aciv.update_resources(user_id, {"gold": gold_stolen, "food": food_stolen}))
                (await self.bot.aciv.update_resources(target_id, {"gold": -gold_stolen, "food": -food_stolen}))
                attacker_losses = (await asyncio.to_thread(self._reduce_navy, user_id, attacker_losses))
                defender_losses = (await asyncio.to_thread(self._reduce_navy, target_id, defender_losses))
                embed = create_embed("🚢 Naval Victory!", f"**{self._nation(civ, ctx.author)}**'s fleet defeated **{self._nation(target_civ, target)}**'s navy!", guilded.Color.green())
                embed.add_field(name="Spoils", value=f"🪙 {format_number(gold_stolen)} gold\n🌾 {format_number(food_stolen)} food", inline=True)
                embed.add_field(name="Your Losses", value=f"{attacker_losses} ships ({total_ships} → {total_ships - attacker_losses})", inline=True)
                embed.add_field(name="Enemy Losses", value=f"{defender_losses} ships ({their_ships} → {their_ships - defender_losses})", inline=True)
                await ctx.send(embed=embed)
            else:
                margin = def_final / max(1, att_final)
                attacker_losses = min(int(total_ships * 0.4 * margin), total_ships)
                defender_losses = min(int(total_ships * 0.1), their_ships)
                attacker_losses = (await asyncio.to_thread(self._reduce_navy, user_id, attacker_losses))
                defender_losses = (await asyncio.to_thread(self._reduce_navy, target_id, defender_losses))
                embed = create_embed("🚢 Naval Defeat!", f"**{self._nation(civ, ctx.author)}**'s fleet was defeated by **{self._nation(target_civ, target)}**!", guilded.Color.red())
                embed.add_field(name="Your Losses", value=f"{attacker_losses} ships ({total_ships} → {total_ships - attacker_losses})", inline=True)
                embed.add_field(name="Enemy Losses", value=f"{defender_losses} ships ({their_ships} → {their_ships - defender_losses})", inline=True)
                await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "naval_attack", "Naval Attack", f"Attacked {target_civ['name']} with navy"))
        except Exception as e:
            logger.error(f"Error in navalattack: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    def _reduce_navy(self, user_id: str, losses: int) -> int:
        """Remove up to `losses` ships (cheapest first); returns actual
        removed. update_navy takes DELTAS — this used to pass the new
        absolute counts, so every 'loss' ADDED that many ships."""
        if losses <= 0:
            return 0
        navy = self._get_navy(user_id)
        deltas, remaining = {}, losses
        for ship in ["frigate", "destroyer", "battleship",
                     "aircraft_carrier", "submarine"]:
            if remaining <= 0:
                break
            remove = min(max(0, navy.get(ship, 0)), remaining)
            if remove:
                deltas[ship] = -remove
                remaining -= remove
        if deltas:
            self._update_navy(user_id, deltas)
        return losses - remaining

    def _reduce_airforce(self, user_id: str, losses: int) -> int:
        """Remove up to `losses` planes; returns actual removed.
        (Same delta bug as _reduce_navy — losses used to add planes.)"""
        if losses <= 0:
            return 0
        air = self._get_airforce(user_id)
        deltas, remaining = {}, losses
        for plane in ["fighter", "attacker", "bomber"]:
            if remaining <= 0:
                break
            remove = min(max(0, air.get(plane, 0)), remaining)
            if remove:
                deltas[plane] = -remove
                remaining -= remove
        if deltas:
            self._update_airforce(user_id, deltas)
        return losses - remaining

    @commands.hybrid_command(name='airattack')
    @app_commands.describe(target="Civilization leader")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def air_attack(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.cooldown_seconds("airattack")
            if await self._cooldown_blocked(ctx, user_id, 'airattack', 'launching an air attack'):
                return

            if not target:
                await ctx.send("✈️ **Air Attack**\nUsage: `.airattack @user` — e.g. `.airattack @rival`\nRequires a declared war and 1+ planes (`.buildplane`). Air kills soldiers/morale only — it never captures territory.")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You cannot attack yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send("❌ Target user doesn't have a civilization!")
                return

            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "air-strike",
                                             range_kind="air"):
                return

            my_air = (await asyncio.to_thread(self._get_airforce, user_id))
            total_planes = sum(my_air.values())
            if total_planes < 1:
                await ctx.send("❌ You need at least 1 plane! Build one with `.buildplane fighter 1`.")
                return
            their_planes = sum((await asyncio.to_thread(self._get_airforce, target_id)).values())
            self._start_cooldown(user_id, 'airattack', cooldown_seconds)

            attacker_strength, defender_air_strength = (
                await asyncio.gather(
                    asyncio.to_thread(self._get_air_strength, user_id),
                    asyncio.to_thread(self._get_air_strength, target_id)))
            ground_defense = target_civ['military']['soldiers'] * 0.1
            defender_strength = defender_air_strength + ground_defense

            from bot.battle_tactics import DEFENDER_ROLL as _DR
            att_final = attacker_strength * random.uniform(*_DR)
            def_final = defender_strength * random.uniform(*_DR)

            if att_final > def_final:
                margin = att_final / max(1, def_final)
                soldier_loss = min(int(target_civ['military']['soldiers'] * 0.1 * margin), target_civ['military']['soldiers'])
                gold_stolen = min(int(target_civ['resources']['gold'] * 0.05 * margin), target_civ['resources']['gold'])
                wood_stolen = min(int(target_civ['resources']['wood'] * 0.1 * margin), target_civ['resources']['wood'])
                stone_stolen = min(int(target_civ['resources']['stone'] * 0.1 * margin), target_civ['resources']['stone'])
                attacker_losses = min(int(total_planes * 0.15), total_planes)
                defender_losses = min(int(total_planes * 0.1), their_planes)
                attacker_losses = (await asyncio.to_thread(self._reduce_airforce, user_id, attacker_losses))
                defender_losses = (await asyncio.to_thread(self._reduce_airforce, target_id, defender_losses))
                (await self.bot.aciv.update_military(target_id, {"soldiers": -soldier_loss}))
                (await self.bot.aciv.update_resources(user_id, {"gold": gold_stolen, "wood": wood_stolen, "stone": stone_stolen}))
                (await self.bot.aciv.update_resources(target_id, {"gold": -gold_stolen, "wood": -wood_stolen, "stone": -stone_stolen}))
                embed = create_embed("✈️ Air Strike Victory!", f"**{self._nation(civ, ctx.author)}**'s airforce devastated **{self._nation(target_civ, target)}**!", guilded.Color.green())
                embed.add_field(name="Spoils", value=f"🪙 {format_number(gold_stolen)} gold\n🪵 {format_number(wood_stolen)} wood\n🪨 {format_number(stone_stolen)} stone", inline=True)
                embed.add_field(name="Territory", value="None captured — air force only kills soldiers/morale, never takes land.", inline=False)
                embed.add_field(name="Soldiers Killed", value=f"{format_number(soldier_loss)} ({target_civ['military']['soldiers']:,} → {target_civ['military']['soldiers'] - soldier_loss:,})", inline=True)
                embed.add_field(name="Plane Losses", value=f"You: {attacker_losses} ({total_planes} → {total_planes - attacker_losses})\nThem: {defender_losses} ({their_planes} → {their_planes - defender_losses})", inline=True)
                await ctx.send(embed=embed)
            else:
                margin = def_final / max(1, att_final)
                attacker_losses = min(int(total_planes * 0.3 * margin), total_planes)
                attacker_losses = (await asyncio.to_thread(self._reduce_airforce, user_id, attacker_losses))
                embed = create_embed("✈️ Air Strike Defeat!", f"**{self._nation(civ, ctx.author)}**'s airforce was repelled by **{self._nation(target_civ, target)}**!", guilded.Color.red())
                embed.add_field(name="Plane Losses", value=f"{attacker_losses} ({total_planes} → {total_planes - attacker_losses})", inline=True)
                await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "air_attack", "Air Attack", f"Attacked {target_civ['name']} with airforce"))
        except Exception as e:
            logger.error(f"Error in airattack: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")

    @commands.hybrid_command(name='navalblockade')
    @app_commands.describe(target="Civilization leader")
    @app_commands.autocomplete(target=_nation_autocomplete)
    @_user_locked
    async def naval_blockade(self, ctx, *, target: str = None):
        if isinstance(target, str) and target.strip():
            _resolved, _tid = await self._resolve_target(
                target, for_user_id=str(ctx.author.id))
            if _resolved is None:
                await ctx.send('❌ No civilization by that name — check `.bots`.')
                return
            target = _resolved
        try:
            user_id = str(ctx.author.id)
            cooldown_seconds = config.COOLDOWNS.get("navalblockade", 20) * 60
            if await self._cooldown_blocked(ctx, user_id, 'navalblockade', 'imposing a blockade'):
                return

            if not target:
                await ctx.send("🚢 **Naval Blockade**\nUsage: `.navalblockade @user` — e.g. `.navalblockade @rival`\nRequires a declared war and 5+ ships; reduces enemy income by 30% for 2 hours.")
                return

            if not await self.check_civil_war_and_proceed(ctx, user_id):
                return
            civ = (await self.bot.aciv.get_civilization(user_id))
            if not civ:
                await ctx.send("❌ You need to start a civilization first! Use `.start`")
                return

            target_id = str(target.id)
            if target_id == user_id:
                await ctx.send("❌ You cannot blockade yourself!")
                return
            target_civ = (await self.bot.aciv.get_civilization(target_id))
            if not target_civ:
                await ctx.send("❌ Target user doesn't have a civilization!")
                return

            if not await self._hostile_guard(ctx, civ, target_civ, user_id,
                                             target_id, "blockade",
                                             range_kind="naval"):
                return

            existing = self.blockades.get(target_id)
            if existing and existing["expires"] > utcnow():
                await ctx.send(f"❌ **{target_civ['name']}** is already under blockade "
                               f"(ends <t:{int(existing['expires'].timestamp())}:R>).")
                return

            my_navy = (await asyncio.to_thread(self._get_navy, user_id))
            total_ships = sum(my_navy.values())
            if total_ships < 5:
                await ctx.send(f"❌ You need at least 5 ships to impose a blockade "
                               f"(you have {total_ships})! Build more with `.buildship`.")
                return
            self._start_cooldown(user_id, 'navalblockade', cooldown_seconds)

            duration_minutes = 120
            expires = utcnow() + timedelta(minutes=duration_minutes)
            self.blockades[target_id] = {"attacker": user_id, "expires": expires}

            blockade_loss = max(1, int(total_ships * 0.2))
            blockade_loss = (await asyncio.to_thread(self._reduce_navy, user_id, blockade_loss))

            embed = create_embed("🚢 Blockade Imposed!",
                                 f"**{self._nation(civ, ctx.author)}** has blockaded **{self._nation(target_civ, target)}**!",
                                 guilded.Color.blue())
            embed.add_field(name="Duration", value=f"{duration_minutes} minutes "
                            f"(ends <t:{int(expires.timestamp())}:R>)", inline=True)
            embed.add_field(name="Effect", value="Blockaded civilization's resource income reduced by 30%!", inline=False)
            embed.add_field(name="Ships Committed", value=f"{blockade_loss} ships lost to maintain the blockade "
                            f"({total_ships} → {total_ships - blockade_loss})", inline=True)
            await ctx.send(embed=embed)
            (await self.bot.adb.log_event(user_id, "naval_blockade", "Naval Blockade", f"Blockaded {target_civ['name']}"))
            try:
                await ctx.send(f"{target.mention} 🚢 **{civ['name']}** has blockaded your coast for 2 hours!")
            except Exception:
                pass
        except Exception as e:
            logger.error(f"Error in navalblockade: {e}", exc_info=True)
            await ctx.send("❌ Something went wrong — if you were charged, check `.status`; otherwise just try again.")


async def setup(bot):
    await bot.add_cog(MilitaryCommands(bot))
