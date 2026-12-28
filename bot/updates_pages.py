"""Content for .updates — paginated changelog + roadmap.

Future rounds: prepend a bullet to the "Latest" page (or add a
new page dict) — the command renders PAGES in order with
Prev/Next buttons and a Page x/y footer. Keep each field value
under Discord's 1024-char limit (tested).
"""
import discord

# Each page: title, colour, [(field name, field value), ...]
PAGES = [
    {
        "title": "🆕 Latest Updates",
        "color": discord.Color.green(),
        "fields": [
            ("👋 NationBot says hello now",
             "Add the bot to a server and it posts a welcome "
             "message pointing new players at `.start`, "
             "`.tutorial` and `.warhelp` — once, in the best "
             "channel it can post in."),
            ("⌨️ EVERY command has a slash version now",
             "Dot commands still rule, but all **217** of "
             "them also work as grouped slash — new groups "
             "`/union`, `/industry`, `/casino`, `/hyper`, "
             "`/military`, `/commerce` join `/war`, "
             "`/economy`, `/diplomacy`, `/nation`, "
             "`/progress`, `/info`, `/admin` (e.g. "
             "`/hyper nuke`, `/casino slots`, "
             "`/union unite`, `/industry industrial_build`). "
             "Run `.sync` once after redeploy to register "
             "them."),
            ("⌨️ 34 more commands got slash versions",
             "Dot commands still rule, but now **104** of "
             "them also work as grouped slash: `/war declare`, "
             "`/war attack` (target/level/tactic options), "
             "`/war peace`, `/economy recruit`, `/economy tax`, "
             "`/nation start`, `/nation expand`, "
             "`/progress packs` and more — same 7 groups, "
             "still way under Discord's limits. Run `.sync` "
             "once after redeploy to register them."),
            ("⌨️ Dot first, slash grouped",
             "`.` commands are the main way to play — "
             "everything works with the dot. Slash is now "
             "grouped: `/war`, `/economy`, `/diplomacy`, "
             "`/nation`, `/progress`, `/info`, `/admin` "
             "(e.g. `/economy move`, `/war tactics`). Old "
             "individual slash commands disappear after the "
             "next `.sync`."),
            ("🚚 Move your nation — `.move`",
             "Relocate your whole nation and keep your stats, "
             "army and province count.\n"
             "• **Region** (Europe, Asia…): **15,000 gold** — "
             "`.move` opens the region menu\n"
             "• **Specific country** (`.move Japan`): "
             "**25,000 gold**\n"
             "Old land becomes unclaimed. Blocked while at "
             "war; 7-day cooldown between moves."),
            ("🏠 Bots spawn at home now",
             "Respawned/extra bots rise near their historic "
             "home — no more Kingdom of Sicily in Mexico or "
             "Free City of Hamburg in Madagascar. Existing "
             "misplaced bots stay until wiped and respawned."),
            ("📄 This menu",
             "`.updates` is now paginated — use ◀ Prev / "
             "Next ▶ for the changelog, roadmap and a "
             "how-to-play refresher."),
        ],
    },
    {
        "title": "📝 Recent Rounds",
        "color": discord.Color.blue(),
        "fields": [
            ("⚔️ War",
             "• **`.forcepeace`** — capture ≥60% of their "
             "war-start land with a +30 score lead and the "
             "war ends on your terms, no consent needed\n"
             "• Attack cooldowns cut to **5 seconds** with "
             "an **Attack again** button\n"
             "• ⚓ **`.buildport`** (5,000 gold, one-time) — "
             "attack/expand overseas anywhere\n"
             "• Tactics, formations, province campaigns, "
             "war films and full-arc `.warpreview`"),
            ("🗺️ Map & world",
             "• World merged to **292 big regions** "
             "(was 745 states)\n"
             "• **20 historic bot empires** — real names, "
             "flags and historic territory (British UAE/"
             "Yemen/Oman included)\n"
             "• Interactive map: click a nation for stats, "
             "zoom/pan, flags/colors toggle, HOI4-style "
             "nation names"),
            ("🤝 Diplomacy & hosting",
             "• Unlimited bilateral allies + **`.pact`** "
             "factions (shared map colour/flag, vote to "
             "form a union)\n"
             "• Bots act like players: ally calls, "
             "coalitions, propaganda, respawns\n"
             "• Hosted on X Systems + Turso database; "
             "dashboard link auto-created at startup"),
        ],
    },
    {
        "title": "🛣️ Roadmap — Next",
        "color": discord.Color.orange(),
        "fields": [
            ("Planned (no dates promised)",
             "• **Faster `.map` rendering** — precomputed "
             "labels/base layer so redraws stop crawling\n"
             "• **Stable dashboard link** — named tunnel so "
             "the interactive-map URL survives restarts\n"
             "• **Bot diplomacy depth** — bots negotiating "
             "peace terms, truces and trade, not just wars\n"
             "• **Seasons & events depth** — bigger weekly "
             "season rewards, chained choice events"),
        ],
    },
    {
        "title": "🔭 Roadmap — Later / Ideas",
        "color": discord.Color.purple(),
        "fields": [
            ("On the board",
             "• **Rust engine deploy** — the `/rust` "
             "prototype actually running on the host\n"
             "• Naval/air campaigns with real fleets on "
             "the interactive map\n"
             "• Trade routes between nations (gold for "
             "safe passage / embargoes)\n"
             "• More historic bot rosters per era\n"
             "• Player-designed flags editor in Discord"),
            ("Done phases ✅",
             "Core stabilisation • Expansion & war rework "
             "• Victory conditions • Civil wars • Historic "
             "empires • Region merge"),
        ],
    },
    {
        "title": "🎮 How To Play — Highlights",
        "color": discord.Color.teal(),
        "fields": [
            ("Start & grow",
             "`.start <name>` → `.expand <country>` into "
             "bordering land → `.gather` / `.work` / `.tax` "
             "for gold → `.train` soldiers, `.buytech` up."),
            ("War",
             "`.declare @user` (or a bot nation by name) → "
             "`.attack` every 5s, pick tactics, watch "
             "`.warpreview`. Winning big? `.forcepeace`. "
             "Overseas? Navy or ⚓ `.buildport`."),
            ("Empire",
             "`.ally` / `.pact` for factions, `.color` + "
             "`.flag` to customise, `.move` to relocate, "
             "`.map` for the world, `.warhelp` for every "
             "command."),
        ],
    },
    {
        "title": "📜 Older Log",
        "color": discord.Color.dark_grey(),
        "fields": [
            ("v2.6.0",
             "• Full civil war system with territory splits\n"
             "• AI news on war outbreak, `.reclaim` +30%\n"
             "• Happiness can go negative; tax capped"),
            ("v2.5.0",
             "• Victory conditions + `.victory`\n"
             "• `.states` global map\n"
             "• Expansion repel chance, `.rapidexpansion`"),
        ],
    },
]


def build_embeds():
    """PAGES -> embeds with Page x/y footers, in order."""
    embeds = []
    for i, page in enumerate(PAGES, 1):
        embed = discord.Embed(title=page["title"],
                              color=page["color"])
        for name, value in page["fields"]:
            embed.add_field(name=name, value=value, inline=False)
        embed.set_footer(
            text=f"Page {i}/{len(PAGES)} • "
                 "Use .warhelp to browse every command")
        embeds.append(embed)
    return embeds
