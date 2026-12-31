"""War depth cog: .wars (score + peace buttons), .lastbattle,
.livewar/.watchwar (live score/campaigns/ticker + Watch button)
and the alliance-war call-to-arms buttons (logic in
bot.ally_calls).

  .wars [amount]   Your active wars with war score, plus buttons:
                   Offer Peace (you pay goodwill), Demand Tribute
                   (they pay you), White Peace (no payment). The
                   optional amount overrides the suggested tribute /
                   goodwill for the selected war.
  .lastbattle      Battle report image of your most recent recorded
                   battle (recorded via bot.war_score.record_battle).

The recipient gets Accept/Decline buttons (recipient-only via
bot.views.ProposalView, disabled after a decision, 30-minute timeout).
Pending incoming offers also surface in .wars with Accept/Decline
buttons, so an offer survives a bot restart or a missed ping.

Logic/transactions live in bot/war_score.py; the image renderer is
bot/battle_report.py. Coordinator: register WarDepthCog in main.py
(or load this module's setup). Existing .peace/.accept_peace/
.simplepeace/.peacedraft commands are untouched.
"""
import asyncio
import logging
import random
from typing import Optional

import discord
from discord import app_commands
from discord.ext import commands

from bot import force_peace, war_score
from bot.battle_report import battle_report_file
from bot.views import AuthorOnlyView, ProposalView

logger = logging.getLogger(__name__)

MAX_WARS_SHOWN = 5

ERROR_TEXT = {
    "self": "❌ You can't make peace with yourself.",
    "no_war": "❌ You're no longer at war with them.",
    "coalition_member": "⚔️ You're a coalition co-belligerent — only "
                        "the war's principals can end the whole war. "
                        "Your separate peace is `.coalition leave`.",
    "duplicate": "❌ You already have a pending peace offer to them.",
    "amount_out_of_bounds": "❌ Amount out of bounds.",
    "amount_too_large": "❌ That's more than they can be asked to pay.",
    "not_found": "❌ That offer no longer exists.",
    "not_recipient": "❌ That offer isn't addressed to you.",
    "already_decided": "❌ That offer was already decided.",
    "no_civilization": "❌ One of the civilizations no longer exists.",
    "insufficient_gold": "❌ The payer can't afford that right now — "
                         "the offer stays open.",
    "failed": "❌ Something went wrong. Try again.",
}


def _opponent(war, user_id):
    if str(war.get("attacker_id")) == str(user_id):
        return str(war.get("defender_id"))
    return str(war.get("attacker_id"))


def offer_terms_text(kind, amount, offerer_name, receiver_name):
    if kind == "tribute":
        return (f"**{receiver_name}** pays **{amount:,} gold** tribute "
                f"to **{offerer_name}**, then the war ends.")
    if kind == "offer":
        return (f"**{offerer_name}** pays **{amount:,} gold** goodwill "
                f"to **{receiver_name}**, then the war ends.")
    return "White peace — no payment, the war simply ends."


class WarsView(AuthorOnlyView):
    """War picker (when >1 war) + Offer/Demand/White Peace buttons,
    plus Accept/Decline for the newest incoming offer, if any."""

    def __init__(self, cog, author_id, wars, amount_override=None,
                 incoming_offer=None, ctx=None):
        super().__init__(author_id, timeout=300)
        self.cog = cog
        self.wars = wars
        self.amount_override = amount_override
        self.selected = 0
        self.incoming_offer = incoming_offer
        self.ctx = ctx
        self.offer_sent = False
        if len(wars) > 1:
            select = discord.ui.Select(
                placeholder="Choose a war…",
                options=[
                    discord.SelectOption(
                        label=(w.get("opponent_name") or "Unknown")[:100],
                        value=str(i),
                        description=f"Score {w.get('score_text', '')}"[:100])
                    for i, w in enumerate(wars)
                ])
            select.callback = self._on_select
            self.add_item(select)
        if not wars or all(w.get("civil") for w in wars):
            # No peace offers to rebels — civil wars end by .reclaim.
            self.remove_item(self.offer_button)
            self.remove_item(self.tribute_button)
            self.remove_item(self.white_button)
            self.remove_item(self.force_peace_button)
        if incoming_offer is None:
            # No incoming offer: drop the accept/decline row entirely.
            self.remove_item(self.accept_incoming_button)
            self.remove_item(self.decline_incoming_button)

    async def _on_select(self, interaction):
        self.selected = int(interaction.data["values"][0])
        await interaction.response.defer()

    async def _send_offer(self, interaction, kind):
        if self.offer_sent:
            await interaction.response.send_message(
                "🕊️ You already sent an offer from this menu — run "
                "`.wars` again for a fresh one.", ephemeral=True)
            return
        war = self.wars[self.selected]
        if war.get("civil"):
            await interaction.response.send_message(
                "🏴 No negotiating with rebels — reclaim your "
                "territories with `.reclaim` (status: `.civilwar`).",
                ephemeral=True)
            return
        self.offer_sent = True
        await self.cog.send_peace_offer(
            interaction, war, kind, self.amount_override)

    @discord.ui.button(label="Offer Peace", style=discord.ButtonStyle.success,
                       emoji="🕊️", row=1)
    async def offer_button(self, interaction, button):
        await self._send_offer(interaction, "offer")

    @discord.ui.button(label="Demand Tribute",
                       style=discord.ButtonStyle.danger, emoji="💰", row=1)
    async def tribute_button(self, interaction, button):
        await self._send_offer(interaction, "tribute")

    @discord.ui.button(label="White Peace",
                       style=discord.ButtonStyle.secondary, emoji="🏳️", row=1)
    async def white_button(self, interaction, button):
        await self._send_offer(interaction, "white")

    @discord.ui.button(label="Force Peace",
                       style=discord.ButtonStyle.danger,
                       emoji="🏳️", row=1)
    async def force_peace_button(self, interaction, button):
        war = self.wars[self.selected] if self.wars else None
        if not war or war.get("civil"):
            await interaction.response.send_message(
                "🏴 No force peace in a civil war — reclaim your "
                "territories with `.reclaim`.", ephemeral=True)
            return
        if not war.get("is_principal"):
            await interaction.response.send_message(
                "⚔️ Only the war's principals can force peace — "
                "you're a coalition co-belligerent; your separate "
                "peace is `.coalition leave`.", ephemeral=True)
            return
        progress = war.get("force_peace") or {}
        if not progress.get("eligible"):
            missing = "; ".join(progress.get("missing") or [])
            await interaction.response.send_message(
                f"🏳️ Not force-peaceable yet vs "
                f"**{war.get('opponent_name')}**: captured "
                f"{progress.get('captured', 0)}/"
                f"{progress.get('denominator', 0)} "
                f"({progress.get('fraction', 0):.0%}), score lead "
                f"{progress.get('lead', 0):+d}, they hold "
                f"{progress.get('enemy_left', 0)} province(s)."
                + (f"\nStill need: {missing}." if missing else ""),
                ephemeral=True)
            return
        await self.cog.execute_force_peace(
            interaction, str(interaction.user.id),
            war["opponent_id"])

    @discord.ui.button(label="Preview", style=discord.ButtonStyle.primary,
                       emoji="🎬", row=1)
    async def preview_button(self, interaction, button):
        if not self.wars:
            await interaction.response.send_message(
                "🕊️ No active war to preview.", ephemeral=True)
            return
        await interaction.response.defer()
        await self.cog._send_warpreview(
            self.ctx, self.wars[self.selected]["war"],
            user_id=interaction.user.id)

    @discord.ui.button(label="Accept Incoming Offer",
                       style=discord.ButtonStyle.success, emoji="✅", row=2)
    async def accept_incoming_button(self, interaction, button):
        await self.cog.decide_from_view(
            interaction, self, self.incoming_offer["id"], accept=True)

    @discord.ui.button(label="Decline Incoming Offer",
                       style=discord.ButtonStyle.danger, emoji="❌", row=2)
    async def decline_incoming_button(self, interaction, button):
        await self.cog.decide_from_view(
            interaction, self, self.incoming_offer["id"], accept=False)


# ---------------------------------------------------------- live war view
LIVEWAR_REFRESH_COOLDOWN = 10      # seconds between manual refreshes
LIVEWAR_AUTO_INTERVAL = 30         # seconds between auto edits
LIVEWAR_AUTO_MAX_SECONDS = 300     # auto-watch stops after ~5 min


def live_war_snapshot(db, war):
    """Sync snapshot for .livewar: sides, shared score, battles,
    campaign meters, ticker, log tail. Alliance wars use the pact
    members + shared score; plain wars use coalition sides."""
    from bot import alliance_wars as _aw
    from bot import coalition as coal
    from bot import province_campaign as _pc
    from bot import war_theatre as _theatre
    war_id = str(war.get("id"))
    # Freshest copy of the war doc (refresh/auto-watch re-read).
    try:
        snap = db.client.collection("wars").document(war_id).get()
        if snap.exists:
            fresh = snap.to_dict() or {}
            fresh["id"] = war_id
            war = fresh
    except Exception:
        logger.exception("livewar war re-read failed")
    aw = _aw._doc(db, war_id)
    score = war_score.parse_war_score(war)
    points = score.get("points") or {}

    def names(uids):
        out = []
        for uid in uids:
            civ = db.get_civilization(str(uid)) or {}
            out.append(civ.get("name") or str(uid))
        return out

    if aw:
        atk_ids = [str(m) for m in aw.get("attacker_members") or []]
        dfn_ids = [str(m) for m in aw.get("defender_members") or []]
        atk_label = aw.get("attacker_pact_name") or "Attackers"
        dfn_label = aw.get("defender_pact_name") or "Defenders"
        log = list(aw.get("log") or [])
    else:
        sides = coal.war_sides(war, coal._all_coalitions(db))
        atk_ids = sides.get(str(war.get("attacker_id")), [])
        dfn_ids = sides.get(str(war.get("defender_id")), [])
        atk_label = (names(atk_ids[:1]) or ["Attackers"])[0]
        dfn_label = (names(dfn_ids[:1]) or ["Defenders"])[0]
        log = list(war.get("log") or [])
    atk_points = sum(int(points.get(u, 0) or 0) for u in atk_ids)
    dfn_points = sum(int(points.get(u, 0) or 0) for u in dfn_ids)
    # Win chances for both sides (score + forces + provinces),
    # same formula as the website/GIF. Ongoing = never 0/100.
    def _forces(uids):
        total = 0
        for uid in uids:
            civ = db.get_civilization(str(uid)) or {}
            total += int((civ.get("military") or {})
                         .get("soldiers") or 0)
            total += int(civ.get("navy_ships") or 0) * 250
            total += int(civ.get("planes") or 0) * 150
        return total

    def _provinces(uids):
        counts = {}
        try:
            for _prov, info in (db.get_all_territories(
                    max_stale_age=15) or {}).items():
                owner = str((info or {}).get("owner_id") or "")
                if owner:
                    counts[owner] = counts.get(owner, 0) + 1
        except Exception:
            logger.exception("livewar territories lookup failed")
        total = 0
        for uid in uids:
            if counts.get(str(uid)):
                total += counts[str(uid)]
            else:
                civ = db.get_civilization(str(uid)) or {}
                total += len(civ.get("owned_territories") or [])
        return total

    from bot.war_preview import win_chances_from
    atk_forces, dfn_forces = _forces(atk_ids), _forces(dfn_ids)
    atk_provinces = _provinces(atk_ids)
    dfn_provinces = _provinces(dfn_ids)
    win_chances = win_chances_from(
        [atk_points, dfn_points], [atk_forces, dfn_forces],
        [atk_provinces, dfn_provinces])
    participants = set(atk_ids) | set(dfn_ids)
    campaigns = []
    try:
        for doc in db.client.collection(
                "province_campaigns").stream():
            camp = doc.to_dict() or {}
            if str(camp.get("attacker_id")) in participants and \
                    str(camp.get("defender_id")) in participants and \
                    float(camp.get("progress") or 0) > 0:
                campaigns.append(camp)
    except Exception:
        logger.exception("livewar campaign scan failed")
    campaigns.sort(key=lambda c: -(c.get("updated_at") or 0))
    meters = []
    for camp in campaigns[:5]:
        atk_name = (names([camp.get("attacker_id")]) or ["?"])[0]
        meters.append(
            f"{_pc.meter_bar(float(camp.get('progress') or 0))} "
            f"**{camp.get('province')}** — {atk_name} "
            f"({camp.get('wins', 0)}W/{camp.get('losses', 0)}L)")
    last = score.get("last_battle") or {}
    return {
        "war": war, "alliance_war": aw, "war_id": war_id,
        "war_name": war.get("war_name") or "The War",
        "ongoing": war.get("result") == "ongoing",
        "atk_label": atk_label, "dfn_label": dfn_label,
        "atk_names": names(atk_ids), "dfn_names": names(dfn_ids),
        "atk_points": atk_points, "dfn_points": dfn_points,
        "atk_forces": atk_forces, "dfn_forces": dfn_forces,
        "atk_provinces": atk_provinces,
        "dfn_provinces": dfn_provinces,
        "win_chances": win_chances,
        "battles": int(score.get("battles") or 0),
        "last_battle": last, "meters": meters, "log": log[-3:],
        "ticker": _theatre.ticker_lines(
            atk_name=atk_label, dfn_name=dfn_label,
            atk_points=atk_points, dfn_points=dfn_points,
            battles=int(score.get("battles") or 0),
            members=len(participants), last_battle=last,
            seed=war_id),
    }


def live_war_embed(snap):
    """Discord embed for a live_war_snapshot (pure formatting)."""
    from bot import hoi4 as _hoi4
    ongoing = snap["ongoing"]
    embed = discord.Embed(
        title=f"{'📺 LIVE' if ongoing else '🏁 ENDED'} — "
              f"{snap['war_name']}",
        description=(snap["log"][-1]["text"] if snap["log"] else
                     "The armies are gathering…"),
        color=discord.Color.red() if ongoing
        else discord.Color.dark_grey())
    embed.add_field(
        name=f"⚔️ {snap['atk_label']} ({snap['atk_points']})",
        value=", ".join(snap["atk_names"]) or "—", inline=True)
    embed.add_field(
        name=f"🛡️ {snap['dfn_label']} ({snap['dfn_points']})",
        value=", ".join(snap["dfn_names"]) or "—", inline=True)
    embed.add_field(
        name="Shared score",
        value=f"{snap['atk_points']} "
              f"{_hoi4.score_bar(snap['atk_points'], snap['dfn_points'])} "
              f"{snap['dfn_points']} · {snap['battles']} battle(s)",
        inline=False)
    if ongoing and snap.get("win_chances"):
        atk_chance, dfn_chance = snap["win_chances"]
        embed.add_field(
            name="🎲 Win chance — either side can still win",
            value=(f"**{snap['atk_label']} {atk_chance:.0f}%** · "
                   f"**{snap['dfn_label']} {dfn_chance:.0f}%**\n"
                   "from score, forces & provinces"),
            inline=False)
    last = snap["last_battle"]
    if last:
        winner = {"attacker": last.get("attacker_name"),
                  "defender": last.get("defender_name")}.get(
                      last.get("outcome")) or "draw"
        embed.add_field(
            name="Last battle",
            value=f"{last.get('attacker_name') or '?'} vs "
                  f"{last.get('defender_name') or '?'} — "
                  f"**{winner}**"
                  + (f" at {last['territory']}"
                     if last.get("territory") else "")
                  + f" (losses {last.get('attacker_losses', 0)}–"
                    f"{last.get('defender_losses', 0)})",
            inline=False)
    if snap["meters"]:
        embed.add_field(name="🏛️ Province campaigns",
                        value="\n".join(snap["meters"]), inline=False)
    embed.add_field(name="📰 Economy ticker",
                    value="\n".join(snap["ticker"]), inline=False)
    if len(snap["log"]) > 1:
        embed.add_field(
            name="📜 War log",
            value="\n".join(e.get("text", "")
                             for e in snap["log"][:-1])[:1000],
            inline=False)
    if not ongoing:
        lead = snap["atk_points"] - snap["dfn_points"]
        verdict = (f"**{snap['atk_label']}** took it "
                   f"{snap['atk_points']}–{snap['dfn_points']}."
                   if lead > 0 else
                   f"**{snap['dfn_label']}** took it "
                   f"{snap['dfn_points']}–{snap['atk_points']}."
                   if lead < 0 else
                   f"Dead level at {snap['atk_points']}–"
                   f"{snap['dfn_points']}.")
        embed.add_field(name="🏁 Final summary", value=verdict,
                        inline=False)
    embed.set_footer(
        text="Refresh (10s cooldown) · Watch auto-updates ~5 min · "
             ".wars for peace terms · Watch livestream = website player")
    return embed


class LiveWarView(AuthorOnlyView):
    """Refresh / Watch (auto-refresh ~5 min) / Stop for .livewar."""

    def __init__(self, cog, author_id, war):
        super().__init__(author_id,
                         timeout=LIVEWAR_AUTO_MAX_SECONDS + 60)
        self.cog = cog
        self.war = war
        self._last_refresh = 0.0
        self._watch_task = None
        # Livestream player on the website (war-preview GIF +
        # overlay + replay scrubber), when a public URL exists.
        try:
            from bot.tunnel import public_dashboard_url
            base = public_dashboard_url()
        except Exception:
            base = None
        if base and war.get("id"):
            self.add_item(discord.ui.Button(
                label="Watch livestream", emoji="📺",
                url=f"{base}/wars/{war['id']}/live", row=1))

    async def _refresh(self, interaction=None):
        snap = await asyncio.to_thread(
            live_war_snapshot, self.cog.db, self.war)
        self.war = snap["war"]
        embed = live_war_embed(snap)
        if not snap["ongoing"]:
            self._stop_watching()
            self.disable_all()
        if interaction is not None:
            await interaction.response.edit_message(
                embed=embed, view=self)
        elif self.message is not None:
            await self.message.edit(embed=embed, view=self)
        return snap

    def _stop_watching(self):
        if self._watch_task and not self._watch_task.done():
            self._watch_task.cancel()
        self._watch_task = None

    async def on_timeout(self):
        self._stop_watching()
        await super().on_timeout()

    @discord.ui.button(label="Refresh", emoji="🔄",
                       style=discord.ButtonStyle.primary)
    async def refresh_button(self, interaction, button):
        import time as _time
        now = _time.monotonic()
        wait = LIVEWAR_REFRESH_COOLDOWN - (now - self._last_refresh)
        if wait > 0:
            await interaction.response.send_message(
                f"⌛ Refresh cooldown — {wait:.0f}s left. "
                "Hit **Watch** for auto-updates.", ephemeral=True)
            return
        self._last_refresh = now
        await self._refresh(interaction)

    @discord.ui.button(label="Watch", emoji="📺",
                       style=discord.ButtonStyle.success)
    async def watch_button(self, interaction, button):
        if self._watch_task and not self._watch_task.done():
            await interaction.response.send_message(
                "📺 Already watching — auto-refresh every "
                f"{LIVEWAR_AUTO_INTERVAL}s for ~5 min.",
                ephemeral=True)
            return
        await interaction.response.send_message(
            "📺 Watching live — this message auto-updates every "
            f"{LIVEWAR_AUTO_INTERVAL}s for ~5 min. **Stop** ends it.",
            ephemeral=True)
        self._watch_task = asyncio.ensure_future(self._watch_loop())

    async def _watch_loop(self):
        import time as _time
        deadline = _time.monotonic() + LIVEWAR_AUTO_MAX_SECONDS
        try:
            while _time.monotonic() < deadline:
                await asyncio.sleep(LIVEWAR_AUTO_INTERVAL)
                snap = await self._refresh()
                if not snap["ongoing"]:
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("livewar auto-watch failed")

    @discord.ui.button(label="Stop", emoji="⏹️",
                       style=discord.ButtonStyle.secondary)
    async def stop_button(self, interaction, button):
        self._stop_watching()
        self.disable_all()
        await interaction.response.edit_message(view=self)
        self.stop()


class CallToArmsView(AuthorOnlyView):
    """Join war / Send aid / Stay neutral for one called member
    (Rally replaces Join+Neutral when already auto-joined)."""

    def __init__(self, db, author_id, war_id, already_joined=False):
        from bot import ally_calls as _ac
        super().__init__(
            author_id,
            timeout=_ac.CALL_TO_ARMS_EXPIRY_HOURS * 3600,
            deny_message="⚔️ This call to arms isn't for you — "
                         "your own call has your name on it.")
        self.db = db
        self.war_id = str(war_id)
        if already_joined:
            self.join_button.label = "Rally"
            self.join_button.emoji = "📣"
            self.remove_item(self.neutral_button)

    async def _decide(self, interaction, choice):
        from bot import ally_calls as _ac
        result = await asyncio.to_thread(
            _ac.resolve_call_to_arms, self.db, self.war_id,
            str(interaction.user.id), choice)
        if result.get("status") == "ok":
            self.disable_all()
            await interaction.response.edit_message(
                content=result["text"] + "\n" + result["headline"],
                view=self)
            self.stop()
            return
        reasons = {
            "already_decided": "✅ You already answered this call.",
            "expired": "⌛ This call to arms has expired.",
            "war_over": "🕊️ The war is over — stand down.",
            "no_border": "❌ You can't reach the enemy (no "
                         "border/port/navy) — build a port "
                         "(`.buildport`), or Send aid instead.",
            "allied_to_enemy": "❌ You're allied to the enemy "
                               "leader — Send aid instead.",
            "insufficient_gold": "❌ Aid needs at least "
                                 f"{_ac.AID_MIN_GOLD} gold to "
                                 "spare — Join or Stay neutral.",
            "same_union": "❌ You share a treasury with your "
                          "leader (union) — aid is already pooled. "
                          "Join/Rally instead.",
            "rejoin_cooldown": "⌛ You left a coalition <24h ago — "
                               "Send aid or Stay neutral.",
        }
        await interaction.response.send_message(
            reasons.get(result.get("reason"),
                        "❌ That didn't work — try another button."),
            ephemeral=True)

    @discord.ui.button(label="Join war", emoji="⚔️",
                       style=discord.ButtonStyle.danger)
    async def join_button(self, interaction, button):
        await self._decide(interaction, "join")

    @discord.ui.button(label="Send aid", emoji="💰",
                       style=discord.ButtonStyle.success)
    async def aid_button(self, interaction, button):
        await self._decide(interaction, "aid")

    @discord.ui.button(label="Stay neutral", emoji="🕊️",
                       style=discord.ButtonStyle.secondary)
    async def neutral_button(self, interaction, button):
        await self._decide(interaction, "neutral")


async def send_call_to_arms(bot, db, channel, aw, joined_ids=(),
                           declarer_id=None):
    """Ping every called player member in `channel` with their own
    author-only buttons + a guarded DM attempt. Returns how many
    calls were sent (anti-spam claims in bot.ally_calls decide who
    is actually pinged). Used by .pact war; bot-triggered alliance
    wars (bot.ai_agents) can call this with their announcement
    channel, or build single calls via
    bot.ally_calls.build_call_to_arms(db, aw, member_id)."""
    from bot import ally_calls as _ac
    targets = await asyncio.to_thread(
        _ac.call_to_arms_targets, db, aw, joined_ids, declarer_id)
    sent = 0
    for target in targets:
        built = await asyncio.to_thread(
            _ac.build_call_to_arms, db, aw, target["uid"])
        if not built:
            continue  # already called/decided: anti-spam
        view = built["view_factory"]()
        try:
            msg = await channel.send(content=built["text"],
                                     view=view)
            view.message = msg
            sent += 1
        except Exception:
            logger.exception("call-to-arms channel send failed")
            continue
        try:  # DM is best-effort; the channel ping is the record
            user = await bot.fetch_user(int(target["uid"]))
            await user.send(
                f"⚔️ **THE GREAT {aw.get('attacker_pact_name')}–"
                f"{aw.get('defender_pact_name')} WAR NEEDS YOU, "
                f"{target['nation']}!** Answer with the buttons "
                "in the channel where war was declared.")
        except Exception:
            pass
    return sent


class WarDepthCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot
        self.db = bot.db
        self._warpreview_cache = {}
        self._warpreview_cooldowns = {}
        self._warpreview_render_times = []

    # ------------------------------------------------------------- utils
    async def _respond(self, ctx, content=None, embed=None, view=None,
                       file=None):
        kwargs = {}
        if content is not None:
            kwargs["content"] = content
        if embed is not None:
            kwargs["embed"] = embed
        if view is not None:
            kwargs["view"] = view
        if file is not None:
            kwargs["file"] = file
        interaction = getattr(ctx, "interaction", None)
        if interaction is not None:
            if not interaction.response.is_done():
                return await interaction.response.send_message(**kwargs)
            return await interaction.followup.send(**kwargs)
        return await ctx.send(**kwargs)

    def _war_rows(self, user_id):
        """Sync: active wars + names + score + suggested amounts.
        Includes wars the user joined as a coalition co-belligerent;
        score is summed per side."""
        from bot import coalition as coal
        user_id = str(user_id)
        coalitions = coal.active_coalitions(self.db)
        my_wars = []
        for war in coal._ongoing_wars(self.db):
            if coal.side_principal(war, coalitions, user_id):
                my_wars.append(war)
        from bot import war_names
        war_names.ensure_war_names(self.db, my_wars)
        rows = []
        for war in my_wars[:MAX_WARS_SHOWN]:
            my_principal = coal.side_principal(war, coalitions, user_id)
            opponent_id = (str(war.get("defender_id"))
                           if my_principal == str(war.get("attacker_id"))
                           else str(war.get("attacker_id")))
            sides = coal.war_sides(war, coalitions)
            from bot import civil_war as _cw_mod
            is_civil = _cw_mod.is_civil_war(war)
            opponent_civ = {} if is_civil else \
                self.db.get_civilization(opponent_id) or {}
            my_civ = self.db.get_civilization(user_id) or {}
            if is_civil:
                civil = war.get("civil") or {}
                gov_wins = int(civil.get("player_wins") or 0)
                rebel_wins = int(civil.get("rebel_wins") or 0)
                rows.append({
                    "war": war, "civil": True,
                    "opponent_id": opponent_id,
                    "opponent_name": civil.get("rebel_name")
                    or _cw_mod.rebel_name(
                        civil.get("nation_name")
                        or my_civ.get("name")),
                    "opponent_username": None,
                    "my_name": my_civ.get("name") or "Unknown",
                    "score": {"battles": gov_wins + rebel_wins},
                    "score_text": f"{gov_wins}–{rebel_wins}",
                    "lead": gov_wins - rebel_wins,
                    "suggested_tribute": 0,
                    "suggested_goodwill": 0,
                    "is_principal": True,
                    "my_side_size": 1, "opp_side_size": 1,
                    "coalition_members": [],
                    "rebel_territories":
                        civil.get("rebel_territories") or [],
                    "rebel_strength":
                        civil.get("rebel_strength") or 0,
                })
                continue
            score = war_score.war_score_for(self.db, war)
            points = (score or {}).get("points") or {}
            my_points = sum(points.get(uid, 0)
                            for uid in sides.get(my_principal, []))
            opp_points = sum(points.get(uid, 0)
                             for uid in sides.get(opponent_id, []))
            lead = my_points - opp_points
            opp_gold = (opponent_civ.get("resources") or {}).get("gold", 0)
            my_gold = (my_civ.get("resources") or {}).get("gold", 0)
            tribute = war_score.suggested_tribute(lead, opp_gold)
            goodwill = min(war_score.GOODWILL_MAX,
                           war_score.suggested_tribute(-lead, my_gold))
            is_principal = user_id in (
                str(war.get("attacker_id")),
                str(war.get("defender_id")))
            fp_progress = None
            if is_principal:
                try:
                    fp_progress = force_peace.eligibility(
                        self.db, war, user_id, opponent_id,
                        my_civ, opponent_civ)
                except Exception:
                    logger.exception("force peace eligibility failed")
            rows.append({
                "war": war,
                "opponent_id": opponent_id,
                "opponent_name": opponent_civ.get("name") or "Unknown",
                "opponent_username": opponent_civ.get("discord_username"),
                "my_name": my_civ.get("name") or "Unknown",
                "score": score,
                "score_text": f"{my_points}–{opp_points}",
                "lead": lead,
                "suggested_tribute": tribute,
                "suggested_goodwill": goodwill,
                "is_principal": is_principal,
                "force_peace": fp_progress,
                "my_points": my_points, "opp_points": opp_points,
                "capitulation": __import__(
                    "bot.cities", fromlist=["capitulation_pct"]
                ).capitulation_pct(war, opponent_id, opponent_civ),
                "my_side_size": len(sides.get(my_principal, [])),
                "opp_side_size": len(sides.get(opponent_id, [])),
                "coalition_members": [
                    uid for uid in sides.get(my_principal, [])
                    if uid != my_principal],
            })
        return rows

    # ---------------------------------------------------------- commands
    @commands.hybrid_command(name="wars")
    @app_commands.describe(
        amount="Optional gold amount for Offer Peace / Demand Tribute "
               "(defaults to the suggested amount)")
    async def wars(self, ctx, amount: Optional[int] = None):
        """Your active wars, war score, and peace-offer buttons."""
        user_id = str(ctx.author.id)
        if amount is not None and not (
                war_score.TRIBUTE_MIN <= amount
                <= max(war_score.TRIBUTE_MAX, war_score.GOODWILL_MAX)):
            await self._respond(
                ctx, content=f"❌ Amount must be "
                f"{war_score.TRIBUTE_MIN:,}–"
                f"{max(war_score.TRIBUTE_MAX, war_score.GOODWILL_MAX):,} "
                f"gold. Usage: `.wars [amount]` — e.g. `.wars 500`, or "
                f"`.wars` alone for the suggested amount.")
            return
        my_civ = await asyncio.to_thread(self.db.get_civilization, user_id)
        if not my_civ:
            await self._respond(
                ctx, content="❌ You need a civilization first! Use `.start`")
            return
        rows, incoming = await asyncio.to_thread(
            lambda: (self._war_rows(user_id),
                     [o for o in war_score.pending_offers_for(self.db, user_id)
                      if str(o.get("receiver_id")) == user_id]))
        if not rows and not incoming:
            await self._respond(
                ctx, content=f"🕊️ **{my_civ.get('name')}** is not at war "
                             f"with anyone. Declare one with "
                             f"`.declare @user`, or offer peace in a war "
                             f"with `.peace @user`.")
            return

        embed = discord.Embed(title="⚔️ Your Wars",
                              color=discord.Color.red())
        for row in rows:
            score = row["score"]
            if score is None:
                score_line = "War score: no battles recorded yet"
            elif score.get("estimated"):
                score_line = (f"War score (estimated from territory "
                              f"history): **{row['score_text']}**")
            else:
                score_line = (f"War score: **{row['score_text']}** "
                              f"({score['battles']} battle(s) recorded)")
            if row["lead"] > 0:
                verdict = f"You're winning by {row['lead']}."
            elif row["lead"] < 0:
                verdict = f"You're losing by {-row['lead']}."
            else:
                verdict = "Dead even."
            vs_name = row["opponent_name"] + (
                f" (@{row['opponent_username']})"
                if row.get("opponent_username") else "")
            coalition_line = ""
            if row.get("my_side_size", 1) > 1 or \
                    row.get("opp_side_size", 1) > 1:
                coalition_line = (
                    f"\n⚔️ Coalition war: {row['my_side_size']} vs "
                    f"{row['opp_side_size']} nations"
                    + ("" if row.get("is_principal") else
                       " — you joined as co-belligerent; separate "
                       "peace is `.coalition leave`"))
            if row.get("civil"):
                embed.add_field(
                    name=(f"🏴 {row['war'].get('war_name') or 'The Civil War'}"
                          f" — vs {vs_name} (Civil War)"),
                    value=(f"Battle wins: **{row['score_text']}** "
                           f"(you–rebels) · rebels hold "
                           f"**{len(row.get('rebel_territories') or [])}** "
                           f"territories, strength "
                           f"**{row.get('rebel_strength', 0):,}**\n"
                           f"Fight them with `.reclaim`, status "
                           f"`.civilwar`, watch: "
                           f"`.warpreview {row['war'].get('id')}`"),
                    inline=False)
                continue
            fp_line = ""
            fp = row.get("force_peace") or {}
            if fp.get("eligible"):
                fp_line = (
                    f"\n🏳️ **Force peace available!** You captured "
                    f"{fp['captured']}/{fp['denominator']} "
                    f"({fp['fraction']:.0%}) of their war-start land, "
                    f"lead {fp['lead']:+d} — end it now with "
                    f"`.forcepeace {row['opponent_name']}` "
                    f"(you keep the land, no consent needed).")
            from bot import hoi4 as _hoi4
            _bar = _hoi4.war_screen_line(
                row["my_name"], row["opponent_name"],
                row.get("my_points", 0), row.get("opp_points", 0),
                capitulation=row.get("capitulation"))
            embed.add_field(
                name=(f"⚔️ {row['war'].get('war_name') or 'The War'}"
                      f" — vs {vs_name}"),
                value=(f"{_bar}\n{score_line} — {verdict}"
                       f"{coalition_line}\n"
                       f"Suggested tribute: "
                       f"**{row['suggested_tribute']:,} gold** · "
                       f"goodwill offer: "
                       f"**{row['suggested_goodwill']:,} gold** · "
                       f"watch: `.warpreview {row['war'].get('id')}`"
                       f"{fp_line}"),
                inline=False)
        if incoming:
            offer = incoming[-1]
            depth = offer.get("war_depth") or {}
            offerer_civ = await asyncio.to_thread(
                self.db.get_civilization, str(offer.get("offerer_id")))
            embed.add_field(
                name="📥 Incoming peace offer",
                value=offer_terms_text(
                    depth.get("kind", "white"), depth.get("amount", 0),
                    (offerer_civ or {}).get("name") or "Unknown",
                    "You"),
                inline=False)
        embed.set_footer(
            text="Offer Peace = you pay goodwill · Demand Tribute = they "
                 "pay you · White Peace = no payment. "
                 "Use `.wars <amount>` to set your own amount.")
        view = WarsView(self, ctx.author.id, rows,
                        amount_override=amount,
                        incoming_offer=incoming[-1] if incoming else None,
                        ctx=ctx)
        message = await self._respond(ctx, embed=embed, view=view)
        view.message = message

    # ------------------------------------------------------- force peace
    def _force_peace_embed(self, my_name, enemy_name, war, progress):
        eligible = progress.get("eligible")
        embed = discord.Embed(
            title=(f"🏳️ Force Peace — {my_name} vs {enemy_name}"),
            description=(
                f"**{war.get('war_name') or 'The War'}**\n"
                + ("You're winning hard enough to end this war "
                   "**without their consent** — even if they keep "
                   "declining peace."
                   if eligible else
                   "Not yet — force peace needs a real beating: "
                   "captured ≥60% of their war-start provinces with "
                   f"a war-score lead of +{force_peace.SCORE_LEAD_MIN}, "
                   "or them down to "
                   f"≤{force_peace.ENEMY_LEFT_MAX} provinces while "
                   "you lead on score.")),
            color=discord.Color.green() if eligible
            else discord.Color.orange())
        embed.add_field(
            name="Territory captured",
            value=(f"**{progress['captured']}/{progress['denominator']}**"
                   f" provinces ({progress['fraction']:.0%}) of their "
                   f"war-start land"
                   + (" *(estimated — war predates snapshots)*"
                      if progress.get("estimated") else "")
                   + f"\nThey still hold **{progress['enemy_left']}** "
                     f"province(s)"),
            inline=False)
        embed.add_field(
            name="War score",
            value=(f"**{progress['my_points']}–"
                   f"{progress['enemy_points']}** "
                   f"(your lead **{progress['lead']:+d}**)"),
            inline=False)
        if eligible:
            embed.add_field(
                name="Terms (forced, no consent needed)",
                value=("War ends immediately · you **keep all "
                       "captured territory** · no tribute either way "
                       f"· {force_peace.TRUCE_HOURS}h truce so they "
                       "can't instantly redeclare · coalitions "
                       "dissolve"),
                inline=False)
        elif progress.get("missing"):
            embed.add_field(
                name="Still need",
                value="\n".join(f"• {m}" for m in progress["missing"]),
                inline=False)
        return embed

    async def execute_force_peace(self, source, user_id, enemy_id):
        """Run core force_peace + announce. source: ctx or interaction."""
        result = await asyncio.to_thread(
            force_peace.force_peace, self.db, user_id, enemy_id)
        channel = getattr(source, "channel", None)
        if result.get("status") != "ok":
            reason = result.get("reason")
            texts = {
                "no_war": "❌ You're no longer at war with them.",
                "coalition_member": "⚔️ Only the war's principals can "
                                    "force peace — your separate peace "
                                    "is `.coalition leave`.",
                "civil_war": "🏴 No force peace in a civil war — "
                             "reclaim with `.reclaim`.",
                "not_eligible": "🏳️ Not eligible anymore — the war "
                                "changed. Run `.forcepeace` to see "
                                "your progress.",
            }
            text = texts.get(reason, "❌ Force peace failed — try again.")
            interaction = getattr(source, "interaction", source)
            if hasattr(interaction, "response"):
                if not interaction.response.is_done():
                    await interaction.response.send_message(
                        text, ephemeral=True)
                else:
                    await interaction.followup.send(text, ephemeral=True)
            else:
                await self._respond(source, content=text)
            return result
        war = result["war"]
        progress = result["progress"]
        enemy_civ = await asyncio.to_thread(
            self.db.get_civilization, enemy_id) or {}
        from bot import bot_countries as _bc
        embed = discord.Embed(
            title=f"🏳️ {war.get('war_name') or 'The War'} — "
                  f"FORCED PEACE",
            description=(
                f"**{result['winner_name']}** forced **"
                f"{result['loser_name']}** to capitulate. "
                f"{result['winner_name']} captured "
                f"**{progress['captured']}/{progress['denominator']}** "
                f"({progress['fraction']:.0%}) of their war-start "
                f"territory and keeps it all. No tribute. "
                f"{result['loser_name']} is left with "
                f"**{progress['enemy_left']}** province(s)."),
            color=discord.Color.green())
        embed.add_field(
            name="Truce",
            value=f"{result['truce_hours']}h — neither side can "
                  f"redeclare or attack until it expires "
                  f"(`.ceasefires`).",
            inline=False)
        mentions = [f"<@{user_id}>"]
        if not _bc.is_bot(enemy_civ):
            mentions.append(f"<@{enemy_id}>")
        content = " ".join(mentions) + " 🏳️ **Forced peace!**"
        if channel is not None:
            await channel.send(content=content, embed=embed)
        else:
            await self._respond(source, content=content, embed=embed)
        return result


    async def _nation_autocomplete(self, interaction, current: str):
        from bot.autocomplete import nation_autocomplete
        return await nation_autocomplete(self.bot, interaction, current)

    @commands.hybrid_command(name="forcepeace",
                             aliases=["force_peace"])
    @app_commands.describe(
        target="Nation you're beating (name or @player); "
               "omit if you have one war")
    @app_commands.autocomplete(target=_nation_autocomplete)
    async def force_peace_cmd(self, ctx, *, target: Optional[str] = None):
        """Force peace when winning: captured ≥60% + score lead, no consent."""
        user_id = str(ctx.author.id)
        my_civ = await asyncio.to_thread(
            self.db.get_civilization, user_id)
        if not my_civ:
            await self._respond(
                ctx, content="❌ You need a civilization first! "
                             "Use `.start`")
            return
        confirm = False
        if target and not isinstance(target, str):
            target = str(getattr(target, "id", target))
        if target:
            words = target.strip().split()
            if words and words[-1].lower() == "confirm":
                confirm = True
                target = " ".join(words[:-1]) or None
        enemy_id = None
        if target:
            from bot import bot_reactions as _br
            resolved = await asyncio.to_thread(
                _br.resolve_target_arg, self.db, target)
            if not resolved:
                from bot import bot_countries as _bc
                hint = await asyncio.to_thread(
                    _bc.did_you_mean, self.db, target)
                await self._respond(
                    ctx, content="❌ No civilization by that name — "
                                 "check `.bots` / `.leaderboard`."
                                 + hint)
                return
            enemy_id = str(resolved.id)
        else:
            rows = await asyncio.to_thread(self._war_rows, user_id)
            principal = [r for r in rows if r.get("is_principal")
                         and not r.get("civil")]
            civil = [r for r in rows if r.get("civil")]
            if len(principal) == 1:
                enemy_id = principal[0]["opponent_id"]
            elif len(principal) > 1:
                names = ", ".join(
                    f"**{r['opponent_name']}**" for r in principal)
                await self._respond(
                    ctx, content="🏳️ **Force Peace** — which war? "
                                 f"You're a principal vs {names}. "
                                 "Use `.forcepeace <nation>`.")
                return
            elif civil:
                await self._respond(
                    ctx, content="🏴 Your only war is a civil war — "
                                 "no force peace against rebels; "
                                 "reclaim with `.reclaim` "
                                 "(status: `.civilwar`).")
                return
            else:
                await self._respond(
                    ctx, content="🕊️ You're not a principal in any "
                                 "war, so there's no peace to force. "
                                 "Usage: `.forcepeace <nation>`")
                return
        if enemy_id == user_id:
            await self._respond(
                ctx, content="❌ You can't force peace with yourself.")
            return
        enemy_civ = await asyncio.to_thread(
            self.db.get_civilization, enemy_id)
        if not enemy_civ:
            await self._respond(
                ctx, content="❌ They don't have a civilization yet.")
            return
        members = [str(m) for m in
                   ((my_civ.get("union") or {}).get("members") or [])]
        if enemy_id in members:
            await self._respond(
                ctx, content="❌ They're in your union — you already "
                             "share one nation.")
            return
        war, coalition_war = await asyncio.to_thread(
            force_peace.find_principal_war, self.db, user_id, enemy_id)
        if war is None:
            if coalition_war is not None:
                await self._respond(
                    ctx, content="⚔️ You're fighting them as a "
                                 "coalition co-belligerent — only the "
                                 "war's principals can force peace. "
                                 "Your separate peace is "
                                 "`.coalition leave`.")
            else:
                await self._respond(
                    ctx, content=f"❌ You're not at war with "
                                 f"**{enemy_civ.get('name')}**, so "
                                 f"there's no peace to force.")
            return
        if force_peace.is_civil(war):
            await self._respond(
                ctx, content="🏴 No force peace in a civil war — "
                             "reclaim with `.reclaim`.")
            return
        progress = await asyncio.to_thread(
            force_peace.eligibility, self.db, war, user_id, enemy_id,
            my_civ, enemy_civ)
        embed = self._force_peace_embed(
            my_civ.get("name") or "You",
            enemy_civ.get("name") or "Unknown", war, progress)
        if not progress["eligible"]:
            await self._respond(ctx, embed=embed)
            return
        if confirm:
            await self.execute_force_peace(ctx, user_id, enemy_id)
            return
        cog = self

        class ConfirmView(AuthorOnlyView):
            def __init__(self):
                super().__init__(ctx.author.id, timeout=300)
                self.done = False

            @discord.ui.button(label="Force Peace Now",
                               style=discord.ButtonStyle.danger,
                               emoji="🏳️")
            async def confirm_button(self, interaction, button):
                if self.done:
                    await interaction.response.send_message(
                        "Already done.", ephemeral=True)
                    return
                self.done = True
                self.disable_all()
                await interaction.response.defer()
                if self.message is not None:
                    try:
                        await self.message.edit(view=self)
                    except discord.HTTPException:
                        pass
                await cog.execute_force_peace(
                    interaction, user_id, enemy_id)

            @discord.ui.button(label="Not Yet",
                               style=discord.ButtonStyle.secondary)
            async def cancel_button(self, interaction, button):
                self.done = True
                self.disable_all()
                await interaction.response.edit_message(
                    content="🏳️ Force peace cancelled — war goes on.",
                    embed=None, view=self)

        view = ConfirmView()
        message = await self._respond(ctx, embed=embed, view=view)
        view.message = message

    @commands.hybrid_command(name="force")
    async def force_two_word(self, ctx, *, arg: Optional[str] = None):
        """`.force peace <nation>` — two-word spelling of .forcepeace."""
        text = (arg or "").strip()
        if text.lower() == "peace" or text.lower().startswith("peace "):
            target = text[5:].strip() or None
            await self.force_peace_cmd.callback(self, ctx, target=target)
            return
        await self._respond(
            ctx, content="🏳️ Usage: `.force peace <nation>` "
                         "(same as `.forcepeace <nation>`) — force "
                         "peace when you've captured ≥60% of their "
                         "war-start land and lead on war score.")

    @commands.hybrid_command(name="lastbattle")
    async def lastbattle(self, ctx):
        """Battle report image of your most recent recorded battle."""
        if not await asyncio.to_thread(
                self.db.get_civilization, str(ctx.author.id)):
            await self._respond(
                ctx, content="❌ You need a civilization first! Use `.start`")
            return
        battle = await asyncio.to_thread(
            war_score.latest_battle, self.db, str(ctx.author.id))
        if not battle:
            await self._respond(
                ctx, content="📭 No recorded battles yet — fight one with "
                             "`.attack @user` and the report will land here.")
            return
        file = await asyncio.to_thread(
            battle_report_file,
            attacker_name=battle.get("attacker_name"),
            defender_name=battle.get("defender_name"),
            attacker_forces=battle.get("attacker_forces"),
            defender_forces=battle.get("defender_forces"),
            attacker_losses=battle.get("attacker_losses"),
            defender_losses=battle.get("defender_losses"),
            outcome=battle.get("outcome"),
            territory=battle.get("territory"),
            war_score_delta=battle.get("war_score_delta"),
            spoils=battle.get("spoils"),
            battle_kind=battle.get("battle_kind"),
            level=battle.get("level"),
            tactic=battle.get("tactic"),
            province_captured=battle.get("province_captured"),
            war_name=battle.get("war_name"))
        await self._respond(ctx, content="⚔️ Your last recorded battle:",
                            file=file)

    # ----------------------------------------------------- offer flow
    async def send_peace_offer(self, interaction, row, kind,
                               amount_override=None):
        user_id = str(interaction.user.id)
        if kind == "tribute":
            amount = amount_override or row["suggested_tribute"]
        elif kind == "offer":
            amount = amount_override or row["suggested_goodwill"]
        else:
            amount = 0
        _opponent_is_bot = not str(row["opponent_id"]).isdigit()
        if _opponent_is_bot:
            from bot import ally_calls as _ac_cd
            _my = await asyncio.to_thread(
                self.db.get_civilization, user_id)
            _left = _ac_cd.peace_cooldown_left(
                _my, row["opponent_id"])
            if _left:
                await interaction.response.send_message(
                    "🤖 They recently rejected peace — they'll "
                    f"reconsider in {_left}.", ephemeral=True)
                return
        result = await asyncio.to_thread(
            war_score.create_peace_offer, self.db, user_id,
            row["opponent_id"], kind, amount)
        if result.get("status") != "ok" and not (
                _opponent_is_bot
                and result.get("reason") == "duplicate"
                and result.get("offer_id")):
            text = ERROR_TEXT.get(result.get("reason"), ERROR_TEXT["failed"])
            if result.get("max") is not None:
                text += (f" (allowed: {war_score.TRIBUTE_MIN:,}–"
                         f"{result['max']:,} gold)")
            await interaction.response.send_message(text, ephemeral=True)
            return

        offer_id = result["offer_id"]
        if _opponent_is_bot:
            # Bot opponent: instant accept/reject roll (same odds
            # as .simplepeace) instead of ProposalView buttons a
            # bot can never click — int('bot:...') used to crash
            # here exactly like .peace. A duplicate pending offer
            # (e.g. left by that crash) is decided, not blocking.
            from bot import ally_calls as _ac
            from bot import bot_countries as _bc
            from bot import bot_reactions as _br
            my_civ, opp_civ = await asyncio.gather(
                asyncio.to_thread(self.db.get_civilization, user_id),
                asyncio.to_thread(self.db.get_civilization,
                                  str(row["opponent_id"])))
            _pts = ((row.get("score") or {}).get("points") or {})
            _points = (_pts.get(str(row["opponent_id"]), 0),
                       _pts.get(user_id, 0)) if _pts else None
            _terms = {"gold": amount} if kind == "tribute" else {}
            chance, factors = _br.peace_accept_chance(
                opp_civ or {}, my_civ or {}, _terms, "peace",
                _points)
            accept = random.random() < chance
            if not accept:
                await asyncio.to_thread(
                    _ac.set_peace_cooldown, self.db,
                    user_id, row["opponent_id"])
            text = await self._decide_text(
                offer_id, row["opponent_id"], accept=accept)
            terms = offer_terms_text(kind, amount, row["my_name"],
                                     row["opponent_name"])
            await interaction.response.send_message(
                f"🤖 {_bc.bot_label(opp_civ or {})} "
                f"{'accepted' if accept else 'rejected'} your "
                f"peace offer (**{chance:.0%}** chance).\n"
                f"{_ac.format_factors(factors)}\n"
                f"Terms: {terms}\n{text}")
            return
        terms = offer_terms_text(kind, amount, row["my_name"],
                                 row["opponent_name"])
        embed = discord.Embed(
            title="🕊️ Peace Offer",
            description=(f"**{row['my_name']}** proposes peace to "
                         f"**{row['opponent_name']}**.\n{terms}\n"
                         f"Both nations gain +{war_score.PEACE_HAPPINESS} "
                         f"happiness if accepted."),
            color=discord.Color.green())
        embed.set_footer(text=f"Offer ID: {offer_id} · "
                              f"buttons expire in 30 minutes; "
                              f"`.wars` re-surfaces pending offers.")

        async def on_accept(_interaction):
            return await self._decide_text(offer_id, row["opponent_id"],
                                           accept=True)

        async def on_decline(_interaction):
            return await self._decide_text(offer_id, row["opponent_id"],
                                           accept=False)

        view = ProposalView(int(row["opponent_id"]), on_accept, on_decline,
                            timeout=1800)
        await interaction.response.send_message(
            "🕊️ Peace offer sent — waiting for their decision.",
            ephemeral=True)
        channel = interaction.channel
        message = await channel.send(
            content=f"<@{row['opponent_id']}> 🕊️ Peace offer received!",
            embed=embed, view=view)
        view.message = message
        try:
            user = None
            if hasattr(self.bot, "get_user"):
                user = self.bot.get_user(int(row["opponent_id"]))
            if user is None and hasattr(self.bot, "fetch_user"):
                user = await self.bot.fetch_user(int(row["opponent_id"]))
            if user is not None:
                await user.send(
                    f"🕊️ **{row['my_name']}** sent **{row['opponent_name']}** "
                    f"a peace offer: {terms} Decide with the buttons in "
                    f"the server or `.wars` (30-minute buttons; the offer "
                    f"itself stays pending in `.wars`).")
        except Exception:
            pass  # DMs closed: channel ping above still lands.

    async def _decide_text(self, offer_id, receiver_id, accept):
        if accept:
            from bot.bot_diplomacy import accept_bot_peace_offer
            fn = accept_bot_peace_offer  # tribute + truce stamp
        else:
            fn = war_score.decline_peace_offer
        result = await asyncio.to_thread(fn, self.db, offer_id, receiver_id)
        if result.get("status") == "accepted":
            if result.get("amount"):
                return (f"🕊️ **Peace accepted!** "
                        f"{result['amount']:,} gold tribute paid, "
                        f"the war is over, both nations gain "
                        f"+{war_score.PEACE_HAPPINESS} happiness.")
            return (f"🕊️ **Peace accepted!** The war is over, both "
                    f"nations gain +{war_score.PEACE_HAPPINESS} happiness.")
        if result.get("status") == "declined":
            return "❌ **Peace offer declined.** The war continues."
        return ERROR_TEXT.get(result.get("reason"), ERROR_TEXT["failed"])

    async def decide_from_view(self, interaction, view, offer_id, accept):
        text = await self._decide_text(offer_id, str(interaction.user.id),
                                       accept)
        view.disable_all()
        await interaction.response.edit_message(content=text, view=view)
        view.stop()

    # ----------------------------------------------------- .warpreview
    WARPREVIEW_COOLDOWN_SECONDS = 30

    def _side_names(self, war):
        """[[principal, *coalition member names], [same]] for a war."""
        from bot import civil_war as _cw_mod
        if _cw_mod.is_civil_war(war):
            civil = war.get("civil") or {}
            civ = self.db.get_civilization(
                str(war.get("attacker_id"))) or {}
            nation = civil.get("nation_name") or civ.get("name") \
                or "Unknown"
            return [[nation],
                    [civil.get("rebel_name")
                     or _cw_mod.rebel_name(nation)]]
        from bot import coalition as coal
        coalitions = coal._all_coalitions(self.db)
        sides = coal.war_sides(war, coalitions)
        out = []
        for principal in (str(war.get("attacker_id")),
                          str(war.get("defender_id"))):
            names = []
            for uid in sides.get(principal, [principal]):
                civ = self.db.get_civilization(uid) or {}
                names.append(civ.get("name") or "Unknown")
            out.append(names)
        return out

    def _war_label(self, war):
        from bot import war_names
        status = "🔥" if war.get("result") == "ongoing" else "🏁"
        sides = self._side_names(war)
        from bot import civil_war as _cw_mod
        if _cw_mod.is_civil_war(war):
            return (f"{status} 🏴 "
                    f"{war_names.war_display_name(self.db, war)}"
                    f" — {sides[0][0]} vs {sides[1][0]}"
                    f" · Civil War")
        return (f"{status} {war_names.war_display_name(self.db, war)}"
                f" — {' + '.join(sides[0])} vs "
                f"{' + '.join(sides[1])}")


    def _is_my_war(self, war, user_id, coalitions=None):
        user_id = str(user_id)
        if user_id in (str(war.get("attacker_id")),
                       str(war.get("defender_id"))):
            return True
        try:
            from bot import coalition as coal
            if coalitions is None:
                coalitions = coal.active_coalitions(self.db)
            return bool(coal.side_principal(war, coalitions, user_id))
        except Exception:
            return False

    def _war_category(self, war, user_id, coalitions=None):
        """'yours' | 'bot' (bot-vs-bot) | 'other'."""
        if self._is_my_war(war, user_id, coalitions):
            return "yours"
        ids = (str(war.get("attacker_id")),
               str(war.get("defender_id")))
        if all(i.startswith("bot:") for i in ids):
            return "bot"
        return "other"

    def _sort_wars_for_user(self, wars, user_id):
        """Your wars first, then active bot-vs-bot wars (busiest
        score first), then other players' wars, then recent ended
        in the same order."""
        try:
            from bot import coalition as coal
            coalitions = coal.active_coalitions(self.db)
        except Exception:
            coalitions = None
        def key(war):
            cat = self._war_category(war, user_id, coalitions)
            ongoing = war.get("result") == "ongoing"
            bucket = {"yours": 0, "bot": 1, "other": 2}[cat] \
                + (0 if ongoing else 3)
            activity = 0
            if cat == "bot" and ongoing:
                try:
                    score = war_score.war_score_for(self.db, war) or {}
                    activity = -sum((score.get("points") or {})
                                    .values())
                except Exception:
                    activity = 0
            return (bucket, activity)
        return sorted(wars, key=key)

    def _war_score_text(self, war):
        try:
            score = war_score.war_score_for(self.db, war)
            points = (score or {}).get("points") or {}
            if not points:
                return ""
            a = int(points.get(str(war.get("attacker_id")), 0))
            d = int(points.get(str(war.get("defender_id")), 0))
            return f" · score {a}-{d}"
        except Exception:
            return ""

    def _resolve_war(self, query):
        """Sync: war doc by id, nation name, or participant mention/id.
        Returns (war, error_text)."""
        import re as _re
        from bot import war_preview
        wars = war_preview.list_wars(self.db, limit=100)
        if not wars:
            return None, None
        query = (query or "").strip()
        for war in wars:
            if str(war.get("id")) == query:
                return war, None
        mention = _re.search(r"<@!?(\d+)>", query)
        uid = mention.group(1) if mention else (
            query if query.isdigit()
            or query.startswith("bot:") else None)
        if uid:
            from bot import coalition as coal
            coalitions = coal.active_coalitions(self.db)
            for war in wars:
                if coal.side_principal(war, coalitions, uid):
                    return war, None
            return None, (f"❌ <@{uid}> isn't in any war I can find. "
                          f"`.warpreview all` lists all wars.")
        # War name (exact/partial, "The" optional).
        def _norm(text):
            text = str(text or "").strip().lower()
            return text[4:] if text.startswith("the ") else text
        q = _norm(query)
        named = [w for w in wars
                 if _norm(w.get("war_name")) == q]
        if not named:
            named = [w for w in wars
                     if q and q in str(
                         (w.get("civil") or {}).get("rebel_name")
                         or "").lower()]
        if not named:
            named = [w for w in wars
                     if q and q in _norm(w.get("war_name"))]
        if len(named) == 1:
            return named[0], None
        if len(named) > 1:
            names = ", ".join(f"**{w.get('war_name')}**"
                              for w in named[:5])
            return None, (f"❌ Several wars match **{query}**: "
                          f"{names}. Use the exact war name, a war "
                          f"ID from `.warpreview`, or `@player`.")
        # Nation name (exact, then unique partial).
        civs = self.db.get_all_civilizations() or []
        exact = [c for c in civs
                 if str(c.get("name", "")).lower() == query.lower()]
        partial = [c for c in civs
                   if query.lower() in str(c.get("name", "")).lower()]
        found = exact or (partial if len(partial) == 1 else [])
        if len(found) == 1:
            return self._resolve_war(str(found[0].get("user_id")))
        if len(partial) > 1:
            names = ", ".join(f"**{c.get('name')}**"
                              for c in partial[:5])
            return None, (f"❌ Several nations match **{query}**: "
                          f"{names}. Use the exact name, a war ID "
                          f"from `.warpreview`, or `@player`.")
        return None, (f"❌ No war found for **{query}**. "
                      f"`.warpreview all` lists every war to pick from.")

    def _estimate_render_seconds(self):
        # Displayed estimate floor/default is ~1 minute (Aahil's
        # call): the rolling average may push it higher on a slow
        # host, but it never shows less than ~60s.
        times = getattr(self, "_warpreview_render_times", [])
        if times:
            return max(60, round(sum(times) / len(times)))
        return 60

    async def _send_warpreview(self, ctx, war=None, demo=False,
                               force=False, user_id=None):
        """Render (cached, in thread, progress edits) + send GIF."""
        import hashlib
        import io as _io
        import json as _json
        import time as _time
        from bot import war_preview
        from bot.views import AuthorOnlyView
        user_id = str(user_id or ctx.author.id)
        if demo == "civil":
            data = war_preview.demo_civil_war_data()
        elif demo:
            data = war_preview.demo_war_data()
        else:
            data = await asyncio.to_thread(
                war_preview.assemble_preview_data, self.db, war)
        cache_key = hashlib.md5(_json.dumps(
            data, sort_keys=True, default=str).encode()).hexdigest()
        gif = None if force else self._warpreview_cache.get(cache_key)
        cached = gif is not None
        war_name = data.get("war_name") or "The War"
        if gif is None:
            now = _time.monotonic()
            last = self._warpreview_cooldowns.get(user_id, 0)
            remaining = int(self.WARPREVIEW_COOLDOWN_SECONDS
                            - (now - last))
            if remaining > 0:
                await self._respond(
                    ctx, content=f"⌛ War previews take a moment to "
                                 f"render — try again in "
                                 f"{remaining}s.")
                return
            self._warpreview_cooldowns[user_id] = now
            estimate = self._estimate_render_seconds()
            loading = await self._respond(
                ctx, content=f"🎬 Rendering **{war_name}**… "
                             f"estimated ~{estimate}s "
                             f"▱▱▱▱▱▱▱▱▱▱ 0%")
            progress_state = {"done": 0, "total": war_preview.FRAMES}

            def _progress(done, total):
                progress_state["done"] = done
                progress_state["total"] = total

            started = _time.monotonic()
            render_task = asyncio.ensure_future(asyncio.to_thread(
                war_preview.render_war_preview_gif, data, _progress))
            while not render_task.done():
                try:
                    await asyncio.wait_for(
                        asyncio.shield(render_task), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
                if render_task.done() or loading is None:
                    break
                done = progress_state["done"]
                total = max(1, progress_state["total"])
                pct = int(100 * done / total)
                filled = int(10 * done / total)
                bar = "▰" * filled + "▱" * (10 - filled)
                elapsed = int(_time.monotonic() - started)
                try:
                    await loading.edit(
                        content=f"🎬 Rendering **{war_name}**… "
                                f"{bar} {pct}% · {elapsed}s elapsed "
                                f"· estimated ~{estimate}s total")
                except Exception:
                    loading = None
            gif = await render_task
            elapsed = _time.monotonic() - started
            times = getattr(self, "_warpreview_render_times", None)
            if times is None:
                times = self._warpreview_render_times = []
            times.append(elapsed)
            del times[:-8]
            if len(self._warpreview_cache) >= 8:
                self._warpreview_cache.pop(
                    next(iter(self._warpreview_cache)), None)
            self._warpreview_cache[cache_key] = gif
        sides = data.get("sides") or []
        names = [str((s.get("principal") or {}).get("name")
                     or "Unknown") for s in sides]
        points = [int(s.get("points") or 0) for s in sides]
        side_labels = []
        for side in sides:
            participants = [side.get("principal") or {}] + \
                list(side.get("members") or [])
            side_labels.append(" + ".join(
                str(p.get("name") or "Unknown")
                for p in participants))
        outcome = war_preview.war_outcome(
            data, sides,
            [[s.get("principal") or {}] +
             list(s.get("members") or []) for s in sides],
            [sum(int(p.get("soldiers") or 0) for p in
                 [s.get("principal") or {}] +
                 list(s.get("members") or [])) for s in sides])
        if demo == "civil":
            kind = ("🧪 Demo test civil war — seeded example, not "
                    "a real war, nothing written to the database")
        elif demo:
            kind = ("🧪 Demo test war — seeded example, not a real "
                    "war, nothing written to the database")
        elif data.get("civil"):
            kind = ("🏴 Civil War — "
                    + (f"live, no winner yet "
                       f"({outcome['win_chances'][0]:.0f}%–"
                       f"{outcome['win_chances'][1]:.0f}% win "
                       f"chance); fight rebels with `.reclaim`"
                       if outcome["live"] else
                       "full-arc replay"))
        elif outcome["live"]:
            kind = (f"🎬 Live war — recorded battles, front "
                    f"follows the log, no predetermined winner · "
                    f"{side_labels[0]} "
                    f"{outcome['win_chances'][0]:.0f}% · "
                    f"{side_labels[1]} "
                    f"{outcome['win_chances'][1]:.0f}% win chance")
        elif outcome["kind"] == "peace":
            kind = "🎬 Battle replay — full war, ends in peace"
        else:
            kind = (f"🎬 Battle replay — full war, "
                    f"{len(data.get('battles_log') or [])} "
                    f"recorded battle(s)")
        if cached:
            kind += " · ⚡ Cached"
        caption = (
            f"⚔️ **{war_name}** — "
            f"{side_labels[0]} vs {side_labels[1]} · score "
            f"**{points[0]}-{points[1]}**"
            + f"\n{kind} · war `{data.get('war_id')}` · "
              + ("`.civilwar` for status"
                 if data.get("civil") else
                 "`.coalition` to join an ally's war"))
        cog = self

        class ResultView(AuthorOnlyView):
            def __init__(self):
                super().__init__(int(user_id), timeout=300)

            @discord.ui.button(label="Refresh",
                               style=discord.ButtonStyle.primary,
                               emoji="🔄")
            async def refresh(self, interaction, button):
                await interaction.response.defer()
                await cog._send_warpreview(
                    ctx, war, demo=demo, force=True,
                    user_id=interaction.user.id)

            @discord.ui.button(label="All wars",
                               style=discord.ButtonStyle.secondary,
                               emoji="📋")
            async def all_wars(self, interaction, button):
                await interaction.response.defer()
                await cog._send_war_picker(ctx)

        view = ResultView()
        file = discord.File(_io.BytesIO(gif),
                            filename="warpreview.gif")
        view.message = await self._respond(
            ctx, content=caption, file=file, view=view)

    async def _send_war_picker(self, ctx, edit_message=None):
        """War selection menu: demo test war pinned + real wars,
        with a refresh button anyone can use."""
        from bot import war_preview
        from bot.views import AuthorOnlyView
        wars = await asyncio.to_thread(
            war_preview.list_wars, self.db, 100)
        wars = await asyncio.to_thread(
            self._sort_wars_for_user, wars, ctx.author.id)
        wars = wars[:23]  # + 2 demo options = 25 select cap
        labels = await asyncio.to_thread(
            lambda: [({"yours": "⭐ YOUR WAR · ",
                        "bot": "🤖 BOT WAR · ",
                        "other": "⚔️ OTHER WAR · "}[
                            self._war_category(w, ctx.author.id)]
                + self._war_label(w) + self._war_score_text(w))
                for w in wars])
        embed = discord.Embed(
            title="🎬 War Preview",
            description="⭐ **Your wars first**, then 🤖 **bot "
                        "wars**, then ⚔️ other wars. Pick a "
                        "war to watch the full arc animated — "
                        "declaration, battles, decisive sweep, "
                        "victory. Tip: plain `.warpreview` jumps "
                        "straight to your war; `.warpreview all` "
                        "opens this picker.",
            color=discord.Color.red())
        embed.add_field(
            name="🧪 Test War — The First European War (demo)",
            value="Concrete Republic + Kingdom of Prussia vs Napoleonic "
                  "France · seeded demo, not a real war",
            inline=False)
        embed.add_field(
            name="🧪 Test Civil War — The Concrete Civil War (demo)",
            value="Concrete Republic vs Free Concrete Rebels · "
                  "seeded demo, not a real war",
            inline=False)
        for war, label in list(zip(wars, labels))[:9]:
            embed.add_field(
                name=label,
                value=f"`.warpreview {war.get('id')}`",
                inline=False)
        if not wars:
            embed.add_field(
                name="🕊️ No real wars yet",
                value="Declare one with `.declare @user` — allies "
                      "can pile in with `.coalition`.",
                inline=False)
        cog = self
        author_id = ctx.author.id

        class WarPickView(AuthorOnlyView):
            def __init__(self):
                super().__init__(author_id, timeout=300)
                options = [discord.SelectOption(
                    label="🧪 Test War — The First European War "
                          "(demo)"[:100],
                    value="demo",
                    description="Seeded demo: Concrete Republic + "
                                "Kingdom of Prussia vs Napoleonic France"),
                    discord.SelectOption(
                    label="🧪 Test Civil War — The Concrete "
                          "Civil War (demo)"[:100],
                    value="demo-civil",
                    description="Seeded demo: Concrete Republic "
                                "vs Free Concrete Rebels")]
                options += [
                    discord.SelectOption(
                        label=label[:100], value=str(i),
                        description=(
                            ("Civil War · " if (
                                w.get("war_type") == "civil" or str(
                                    w.get("defender_id") or "")
                                .startswith("rebels:")) else "")
                            + ("Ongoing"
                               if w.get("result") == "ongoing"
                               else f"Ended ({w.get('result')})")
                        )[:100])
                    for i, (w, label) in enumerate(
                        zip(wars, labels))]
                select = discord.ui.Select(
                    placeholder="Choose a war…", options=options[:25])
                select.callback = self._on_pick
                self.add_item(select)

            async def interaction_check(self, interaction):
                # Anyone may refresh the list; picking is author's.
                if (interaction.data or {}).get(
                        "custom_id") == "warpreview_refresh":
                    return True
                return await super().interaction_check(interaction)

            async def _on_pick(self, interaction):
                value = interaction.data["values"][0]
                await interaction.response.defer()
                if value == "demo":
                    await cog._send_warpreview(ctx, demo=True)
                elif value == "demo-civil":
                    await cog._send_warpreview(ctx, demo="civil")
                else:
                    await cog._send_warpreview(
                        ctx, wars[int(value)])

            @discord.ui.button(label="Refresh wars",
                               style=discord.ButtonStyle.secondary,
                               emoji="🔄",
                               custom_id="warpreview_refresh")
            async def refresh(self, interaction, button):
                await interaction.response.defer()
                await cog._send_war_picker(
                    ctx, edit_message=self.message)

        view = WarPickView()
        if edit_message is not None:
            try:
                await edit_message.edit(embed=embed, view=view)
                view.message = edit_message
                return view
            except Exception:
                pass
        view.message = await self._respond(
            ctx, embed=embed, view=view)
        return view

    @commands.hybrid_command(name="warpreview")
    @app_commands.describe(
        query="Empty = your war; or war ID, nation, @player, "
              "'all' picker, 'test'/'civiltest' demos")
    async def warpreview(self, ctx, *, query: Optional[str] = None):
        """Animated GIF preview of any war: flags, map, score."""
        if query and query.strip():
            lowered = query.strip().lower()
            if lowered in ("civiltest", "test civil", "civil test",
                           "demo civil", "test civil war",
                           "demo civil war"):
                await self._send_warpreview(ctx, demo="civil")
                return
            if lowered in ("test", "demo",
                           "test war", "demo war"):
                await self._send_warpreview(ctx, demo=True)
                return
            if lowered in ("all", "list", "picker", "wars"):
                await self._send_war_picker(ctx)
                return
            war, error = await asyncio.to_thread(
                self._resolve_war, query)
            if error:
                await self._respond(ctx, content=error)
                return
            if war is None:
                await self._respond(
                    ctx, content="🕊️ No real wars in the database "
                                 "yet — try `.warpreview test` for "
                                 "the demo, or declare one with "
                                 "`.declare @user`.")
                return
            await self._send_warpreview(ctx, war)
            return
        # No args: your war, no hunting. One active war -> straight
        # to it; several -> picker (yours first); none -> picker
        # with your recent wars first + demos.
        from bot import war_preview
        wars = await asyncio.to_thread(
            war_preview.list_wars, self.db, 100)
        wars = await asyncio.to_thread(
            self._sort_wars_for_user, wars, ctx.author.id)
        mine = [w for w in wars
                if w.get("result") == "ongoing"
                and self._is_my_war(w, ctx.author.id)]
        if len(mine) == 1:
            await self._send_warpreview(ctx, mine[0])
            return
        await self._send_war_picker(ctx)

    @commands.hybrid_command(name="warname")
    @app_commands.describe(
        name="New name for your active war (principals/admins only)")
    async def warname(self, ctx, *, name: Optional[str] = None):
        """Rename your active war (war principals or bot admins)."""
        from bot import war_names
        from bot.commands.admin import is_bot_admin
        user_id = str(ctx.author.id)
        wars = await asyncio.to_thread(
            war_names.ensure_war_names, self.db)
        mine = [w for w in wars if w.get("result") == "ongoing"
                and user_id in (str(w.get("attacker_id")),
                                str(w.get("defender_id")))]
        if not mine and await is_bot_admin(self.bot, ctx.author):
            mine = [w for w in wars if w.get("result") == "ongoing"]
        if not mine:
            await self._respond(
                ctx, content="❌ You're not a principal in any "
                             "active war, so there's no war to "
                             "rename. `.wars` lists your wars.")
            return
        war = mine[-1]
        if not name or not name.strip():
            await self._respond(
                ctx, content=f"⚔️ Your war is **{war.get('war_name')}**"
                             f". Rename it with `.warname <name>` "
                             f"(max 64 characters).")
            return
        name = name.strip()
        if len(name) > 64 or any(ord(ch) < 32 for ch in name):
            await self._respond(
                ctx, content="❌ War names must be 64 characters or "
                             "fewer, with no control characters.")
            return
        if not await asyncio.to_thread(
                self.db.rename_war, war.get("id"), name):
            await self._respond(
                ctx, content="❌ Renaming failed — try again.")
            return
        await self._respond(
            ctx, content=f"⚔️ **{war.get('war_name')}** is now "
                         f"**{name}**.")


    @commands.hybrid_command(name="livewar", aliases=["watchwar"])
    @app_commands.describe(
        query="Empty = your war (or the busiest); or war ID, nation, "
              "@player, war name")
    async def livewar(self, ctx, *, query: Optional[str] = None):
        """📺 Live war view: score, battles, campaigns, ticker."""
        war = None
        if query and query.strip():
            war, error = await asyncio.to_thread(
                self._resolve_war, query.strip())
            if error:
                await self._respond(ctx, content=error)
                return
        if war is None:
            from bot import war_preview
            wars = await asyncio.to_thread(
                war_preview.list_wars, self.db, 100)
            wars = await asyncio.to_thread(
                self._sort_wars_for_user, wars, ctx.author.id)
            ongoing = [w for w in wars
                       if w.get("result") == "ongoing"]
            war = ongoing[0] if ongoing else None
        if war is None:
            await self._respond(
                ctx, content="🕊️ No live war to watch right now. "
                             "Start one: `.justify <nation> "
                             "conquest` then `.declare <nation>`, "
                             "or pact leaders: `.pact war <pact>`.")
            return
        snap = await asyncio.to_thread(
            live_war_snapshot, self.db, war)
        view = LiveWarView(self, ctx.author.id, snap["war"])
        if not snap["ongoing"]:
            view.disable_all()
        msg = await self._respond(
            ctx, embed=live_war_embed(snap), view=view)
        view.message = msg


async def setup(bot):
    await bot.add_cog(WarDepthCog(bot))
