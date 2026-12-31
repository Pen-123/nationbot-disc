import asyncio
import discord
import io
import os
import logging
import time
from discord.ext import commands
from discord import app_commands
from datetime import datetime, timezone

from bot.slash_commands import (MAX_SLASH_COMMANDS, describe_sync_error,
                                organize_app_commands,
                                prune_app_commands,
                                sync_app_commands)

logger = logging.getLogger(__name__)

# Bot-admin fallback IDs (same pair .fullreset has always accepted).
# ADMIN_ALLOWED_IDS (comma-separated Discord user IDs) extends this;
# the bot application owner is always allowed too. The fallback is
# deliberately kept so the owner keeps access even if the env var is
# missing/misconfigured on the host.
ADMIN_FALLBACK_IDS = {"1221063035842727998", "1477923077244457044"}


def admin_allowed_ids():
    """Fallback IDs ∪ ADMIN_ALLOWED_IDS env (never removes fallback)."""
    ids = set(ADMIN_FALLBACK_IDS)
    for raw in os.getenv("ADMIN_ALLOWED_IDS", "").split(","):
        raw = raw.strip()
        if raw:
            ids.add(raw)
    return ids


async def is_bot_admin(bot, user):
    """True for bot owner, ADMIN_ALLOWED_IDS, or the fallback pair."""
    if user is None:
        return False
    if str(getattr(user, "id", "")) in admin_allowed_ids():
        return True
    owner_id = getattr(bot, "owner_id", None)
    if owner_id is not None and str(owner_id) == str(user.id):
        return True
    is_owner = getattr(bot, "is_owner", None)
    if is_owner is not None:
        try:
            return bool(await is_owner(user))
        except Exception:
            logger.exception("bot.is_owner check failed")
    return False


class AdminCommands(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    async def _guard_admin(self, ctx, what):
        """In-callback admin check (decorator checks are bypassed when
        callbacks are invoked directly, and exportdb had none at all)."""
        if await is_bot_admin(self.bot, ctx.author):
            return True
        await ctx.send(
            f"❌ `.{what}` is bot-admin only (bot owner / "
            "ADMIN_ALLOWED_IDS). Nothing was changed or sent.")
        return False

    @commands.hybrid_command(name="sync", with_app_command=True)
    @commands.is_owner()
    @app_commands.describe(
        scope="Where to sync commands: global, current_guild, or copy_global_to_guild",
        guild_id="Optional guild id (used for current_guild/copy_global_to_guild)"
    )
    @app_commands.choices(scope=[
        app_commands.Choice(name="global", value="global"),
        app_commands.Choice(name="current_guild", value="current_guild"),
        app_commands.Choice(name="copy_global_to_guild", value="copy_global_to_guild"),
    ])
    async def sync_commands(self, ctx, scope: str = "global", guild_id: int = None):
        """Owner/admin-only command to sync slash commands."""
        if not await self._guard_admin(ctx, "sync"):
            return
        scope = (scope or "global").lower().strip()

        async def _send(message: str, **kwargs):
            if isinstance(ctx, discord.Interaction):
                try:
                    if not ctx.response.is_done():
                        await ctx.response.send_message(message, **kwargs)
                    else:
                        await ctx.followup.send(message, **kwargs)
                except Exception:
                    try:
                        await ctx.followup.send(message, **kwargs)
                    except Exception:
                        pass
            else:
                await ctx.send(message, **kwargs)

        if scope not in {"global", "current_guild", "copy_global_to_guild"}:
            await _send("❌ Invalid scope. Use one of: `global`, `current_guild`, `copy_global_to_guild`.")
            return

        target_guild = None
        if scope != "global":
            if guild_id is not None:
                target_guild = discord.Object(id=guild_id)
            elif getattr(ctx, "guild", None) is not None:
                target_guild = ctx.guild
            else:
                await _send("❌ No guild context found. Provide a `guild_id`.")
                return

        # Enforce Discord's 100 global slash-command limit (safe
        # cap 95) before syncing; pruned commands keep working via
        # the '.' prefix.
        organize_app_commands(self.bot.tree)
        kept, pruned = prune_app_commands(self.bot.tree)
        budget_note = (
            f" App-command tree: {len(kept)} top-level slash "
            f"commands (safe cap {MAX_SLASH_COMMANDS}, Discord "
            "limit 100)."
            + (f" Pruned slash-only (still available with '.' "
               f"prefix): {', '.join(pruned)}." if pruned else ""))
        try:
            if scope == "global":
                synced = await sync_app_commands(self.bot.tree)
                await _send(f"✅ Synced {len(synced)} global slash "
                            f"commands.{budget_note}")
                return

            if scope == "copy_global_to_guild":
                self.bot.tree.copy_global_to(guild=target_guild)

            synced = await sync_app_commands(self.bot.tree, guild=target_guild)
            await _send(f"✅ Synced {len(synced)} slash commands to guild `{target_guild.id}` (scope: `{scope}`).{budget_note}")
        except Exception as e:
            logger.exception("Slash command sync failed")
            await _send(f"❌ {describe_sync_error(e)}{budget_note}")

    @commands.hybrid_command(name='exportdb')
    async def export_database(self, ctx):
        """Admin-only: DM the legacy local database file (.db).

        This used to have NO permission check and posted the file in
        the channel — anyone could download every player's data.
        Now: bot-admin only, and the file goes to the admin's DMs.
        Note it exports the legacy local SQLite file (warbot.db);
        on Firestore/Turso backends that file may be absent or stale
        and is NOT a live export of the current game database.
        """
        if not await self._guard_admin(ctx, "exportdb"):
            return
        try:
            await asyncio.to_thread(self.bot.db.flush_db)
        except Exception:
            logger.exception("exportdb pre-flush failed")
        try:
            db_path = self.bot.db.db_path
            if not os.path.exists(db_path):
                await ctx.send(
                    "❌ No local database file found. On the "
                    "Firestore/Turso backend there is no local `.db` "
                    "to export — use the backend's own export instead.")
                return

            with open(db_path, 'rb') as f:
                file_data = f.read()

            file_size_mb = len(file_data) / (1024 * 1024)
            if file_size_mb > 24:
                await ctx.send(f"⚠️ Database file is **{file_size_mb:.1f} MB** – larger than Discord's upload limit. Please use a different method to retrieve it.")
                return

            file = discord.File(io.BytesIO(file_data), filename="warbot.db")
            embed = discord.Embed(
                title="📦 Database Export (admin only)",
                description=(
                    "Here is the legacy local database file. It contains "
                    "raw player/game data — **do not share it publicly**.\n\n"
                    "**To restore:**\n"
                    "1. Stop the bot.\n"
                    "2. Replace the existing `warbot.db` with this file.\n"
                    "3. Restart the bot.\n\n"
                    "**To inspect:**\n"
                    "Open with any SQLite browser (e.g., DB Browser for SQLite)."
                ),
                color=discord.Color.green()
            )
            embed.add_field(name="File Size", value=f"{file_size_mb:.2f} MB", inline=True)
            embed.add_field(name="Created", value=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"), inline=True)
            try:
                await ctx.author.send(embed=embed, file=file)
            except Exception:
                logger.exception("exportdb DM failed")
                await ctx.send(
                    "❌ I couldn't DM you the export (DMs closed?). "
                    "Open DMs from server members and run `.exportdb` "
                    "again — the file is never posted in-channel.")
                return
            await ctx.send("📦 Database export sent to your DMs.")

        except Exception:
            logger.exception("Error exporting database")
            await ctx.send("❌ Error exporting database. Check the bot logs.")

    @commands.hybrid_command(name='alliancecheck')
    @commands.is_owner()
    async def alliance_check(self, ctx, user1: discord.Member = None, user2: discord.Member = None):
        """Owner/admin diagnostic: check if two users share an alliance."""
        if not await self._guard_admin(ctx, "alliancecheck"):
            return
        if not user1 or not user2:
            await ctx.send("Usage: `.alliancecheck @user1 @user2` — tells you if they share an alliance.")
            return
        if user1.id == user2.id:
            await ctx.send("❌ Pick two different users: `.alliancecheck @user1 @user2`.")
            return
        try:
            matches = await self.bot.adb.find_alliances_containing_both(str(user1.id), str(user2.id))
        except Exception:
            logger.exception("alliancecheck failed")
            await ctx.send("❌ Something went wrong. Check the bot logs.")
            return
        if not matches:
            await ctx.send(f"❌ No shared alliance between {user1.mention} and {user2.mention}.")
            return
        lines = [f"• **{m['name']}** (`{m['id']}`) — {len(m.get('members', []))} members" for m in matches]
        await ctx.send("✅ Shared alliances:\n" + "\n".join(lines))


    @commands.hybrid_command(name='revokefakevictory')
    async def revoke_fake_victory(self, ctx, target: discord.Member = None):
        """Admin: remove a phantom Victory achievement + its 5,000
        gold (pre-fix conquest bug). Idempotent; legit winners and
        already-cleaned civs are untouched."""
        if not await self._guard_admin(ctx, "revokefakevictory"):
            return
        if target is None:
            await ctx.send("Usage: `.revokefakevictory @user`")
            return
        try:
            report = await self.bot.adb.cleanup_fake_victory(
                str(target.id))
        except Exception:
            logger.exception("revokefakevictory failed")
            await ctx.send("❌ Cleanup failed. Check the bot logs.")
            return
        if report.get("cleaned"):
            self.bot.civ_manager._invalidate_civ(str(target.id))
            await ctx.send(
                f"🧹 Cleaned fake victory for {target.mention}: "
                f"achievement removed="
                f"{report.get('achievement_removed')}, "
                f"gold deducted={report.get('gold_deducted', 0):,}, "
                f"victory flag cleared="
                f"{report.get('victory_flag_cleared')}.")
            try:
                await target.send(
                    "🧹 Removed fake Victory achievement and "
                    f"{report.get('gold_deducted', 0):,} gold "
                    "(bug fix).")
            except Exception:
                pass
        else:
            await ctx.send(
                f"ℹ️ Nothing cleaned for {target.mention} "
                f"(reason: {report.get('reason')}).")

    @commands.hybrid_command(name='dbping')
    async def db_ping(self, ctx):
        """DB diagnostics: backend, host, 1-trip latency, cache and
        trip stats, last command timing, uptime. No secrets."""
        started = time.monotonic()
        try:
            info = await asyncio.to_thread(self.bot.db.db_ping)
        except Exception:
            logger.exception("dbping failed")
            await ctx.send("❌ DB ping failed. Check the bot logs.")
            return
        stats = info.get("stats") or {}
        cache = stats.get("cache") or {}
        last = getattr(self.bot, "_last_cmd_perf", None) or {}
        uptime = int(time.time()
                     - getattr(self.bot, "_started_at", time.time()))
        lines = [
            "🏓 **DB ping**",
            f"Backend: `{info.get('backend')}` · "
            f"Host: `{info.get('host')}`",
            f"1-trip latency: **{info.get('ping_ms')} ms**"
            + ("" if info.get("ok") else f" · ⚠️ {info.get('error')}"),
            f"Trips total: {stats.get('trips')} · "
            f"avg {stats.get('avg_ms')} ms · "
            f"max {stats.get('max_ms')} ms · "
            f"slow (>1s): {stats.get('slow_trips')} · "
            f"errors: {stats.get('errors')}",
            f"Cache: {cache.get('docs')} docs / "
            f"{cache.get('scans')} scans · "
            f"hits {cache.get('hits')} / misses {cache.get('misses')} "
            f"({cache.get('hit_rate')})",
            f"Write-behind: {stats.get('write_behind')} · "
            f"pending dirty: {cache.get('dirty')} · "
            f"last flush {cache.get('last_flush_ms')} ms, "
            f"{cache.get('last_flush_ago_s')}s ago · "
            f"flushes {cache.get('flush_count')} "
            f"(errors {cache.get('flush_errors')})",
            f"Prewarm: {cache.get('prewarmed')} · "
            f"{cache.get('prewarm_docs')} docs in "
            f"{cache.get('prewarm_ms')} ms"
            + (" · ⚠️ SECOND INSTANCE SEEN"
               if cache.get('other_instance_seen') else ""),
        ]
        if last:
            lines.append(
                f"Last command: `.{last.get('name')}` "
                f"{last.get('ms')} ms, {last.get('trips')} DB trips")
        lines.append(
            f"Bot uptime: {uptime // 3600}h {(uptime % 3600) // 60}m "
            f"{uptime % 60}s · reply took "
            f"{int((time.monotonic() - started) * 1000)} ms")
        lines.append(
            "Send this output to concrete if commands feel slow — "
            "high 1-trip ms = database region far from the host.")
        await ctx.send("\n".join(lines))


async def setup(bot):
    await bot.add_cog(AdminCommands(bot))
