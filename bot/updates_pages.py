"""Content for .updates — paginated changelog + roadmap.

Future rounds: prepend a bullet to the "Latest" page (or add a
new page dict) — the command renders PAGES in order with
Prev/Next buttons and a Page x/y footer. build_embeds() splits
any page that would break Discord's embed limits (6000 chars
total, 1024/field, 25 fields — the grown "Latest" page hit
13.6k and .updates crashed live) into continuation pages, so
authors only need to keep entries readable, not count chars.
"""
import discord

# Each page: title, colour, [(field name, field value), ...]
PAGES = [
    {
        "title": "🆕 Latest Updates",
        "color": discord.Color.green(),
        "fields": [
            ("📺 War livestream + 🗺️ roadmap",
             "• **Watch war like a livestream** on the website: "
             "`/wars/<id>/live` plays the **war-preview map "
             "animation** (same renderer as `.warpreview`) "
             "refreshed on new battles, with LIVE overlay, "
             "ticker, capture meters, play/pause, replay "
             "scrubber + speed. `.livewar` gets a **Watch "
             "livestream** button\n"
             "• **`/roadmap`** on the website + **`.roadmap`** "
             "in Discord: done / in progress / next / later "
             "with progress bars\n"
             "• Quick-tunnel link can take **~10 min** to "
             "resolve (DNS propagation) — don't restart "
             "repeatedly, a new URL resets it. Redeploy + "
             "`.sync` once"),
            ("🌐 Quick tunnel actually registers (http2 first)",
             "• Printed trycloudflare URL was announced live "
             "before cloudflared connected to the edge — on "
             "UDP-blocked hosts it never registered, hostname "
             "had no DNS, page loaded for nobody\n"
             "• Now **live only after Registered tunnel "
             "connection**; no registration in 60s = kill + "
             "retry other protocol (**http2 → quic**, "
             "`NATIONBOT_TUNNEL_PROTOCOL` overrides); "
             "cloudflared errors logged (redacted, capped). "
             "Restart only, no `.sync`"),
            ("🌐 Tunnel DNS + 📄 `.updates` + heartbeat fixes",
             "• Host DNS can't resolve the tunnel URL? That's "
             "**inconclusive**, not tunnel death — cloudflared "
             "is kept, logged once; real 5xx/timeout/refused "
             "still respawn it\n"
             "• **`.updates`** no longer crashes over Discord's "
             "6000-char embed limit — long pages split into "
             "continuation pages automatically\n"
             "• Restart no longer false-warns **SECOND BOT "
             "INSTANCE** from the old process's heartbeat; "
             "only a live overwrite confirms it. Restart only, "
             "no `.sync`"),
            ("🔴 Live war viewing + ⚔️ wars on the website",
             "• **`.livewar`** — watch a war live in Discord: "
             "sides, shared score bar, latest battles, province "
             "meters, refreshing as battles land\n"
             "• **Website `/wars`** — active + past wars and an "
             "alliance-wars section (filter/search); click any "
             "war for its **live view page** (score bar, battle "
             "log, capture meters, economy ticker, updates "
             "every 10s, no refresh)\n"
             "• **`/logs`** — battles + alliance entries + world "
             "events in one timeline; **`/updates`** — the "
             "contributor update log (`docs/UPDATE_LOG.md`)\n"
             "• **Alliance call-to-arms:** `.pact war` calls "
             "every member in (or tells them the exact fix) — "
             "bot leaders can trigger alliance wars too; "
             "**power rescaled ×35** — a town is ~**70k power**, "
             "ranks re-thresholded, relative strength unchanged\n"
             "• **🤖 3 AI agents** run the top bot nations "
             "(persona each, action every **10 min**, replaced "
             "on death, awake **13:00–01:00 GST**, asleep "
             "**01:00–13:00 GST**) — watch them at website "
             "**`/agents`** (filter by agent: thinking/plan/"
             "goal/threats)\n"
             "• Redeploy/restart + **`.sync` once** for slash"),
            ("🌐 Tunnel health fix + faster `.aiagents`",
             "• Health probe hits **`/health`**, not heavy "
             "`/map` — slow map no longer kills a healthy "
             "tunnel/churns URL; failures log the reason, "
             "local dashboard down = logged, cloudflared left "
             "alone. Quick tunnel still respawns forever\n"
             "• **`.aiagents`** 7 DB trips → ~2–3 (15s cache). "
             "Redeploy/restart only, no `.sync`"),
            ("🏴 `.status` shows your rebels while joined",
             "• Riding with rebels? **`.status` / `.card` / "
             "`.map`** now show the **rebel faction** as your "
             "active nation (provinces, army, victory % toward "
             "**75%**, regime enemy), with \u201cHome: X "
             "(regent) — `.return` to go back\u201d. "
             "`.attack` redirects to `.rebels attack` while "
             "joined. Redeploy/restart only, no `.sync`"),
            ("🏠 `.return` — go home from the rebels",
             "• Joining rebels never replaces your country: "
             "**`.return`** (or `.rebels leave`) takes you back "
             "to your original nation anytime, preserved by a "
             "regent. Rebels fight on as a bot faction; no "
             "second economy to farm. `.sync` once for slash"),
            ("🏴 Rebels actually rise now + `.rebels incite`",
             "• Rebellions spawn in **puppets & big empires** "
             "as unrest grows each tick (certain at **70%**), "
             "announced in chat — `.rebels` lists active rebel "
             "factions + 🌡️ unrest hotspots\n"
             "• **`.rebels incite <nation>`** (500g, +40 "
             "unrest) — spark a rebellion yourself, then "
             "`.rebels join <nation>` to lead it. No `.sync` "
             "needed (same command)"),
            ("🏴 Playable rebels + 👑 dynasties + 🏢 companies",
             "• **🏴 `.rebels`** — civil wars are playable from "
             "the other side: `.rebels join <nation>` rides "
             "with their rebels, `.rebels attack` takes loyalist "
             "provinces (never capital/last province), "
             "`.rebels fund <gold>` bankrolls them. Rebels at "
             "**75%** of the split WIN — provinces break away "
             "free, volunteers paid **500 + 250/win**, your land "
             "never at risk. Government: `.reclaim`, or "
             "**`.rebels amnesty`** (300/rebel province) to "
             "settle and keep everything\n"
             "• **👑 `.dynasty`** — named ruler + heir + "
             "trait; ages **1 year/real "
             "day**, dies of old age → succession (adult heir "
             "+5 happiness, child regency −10, no heir crisis "
             "−15). **`.dynasty marry <nation>`** marriage "
             "alliance (players accept/decline; bots roll, 500 "
             "dowry), `.dynasty abdicate` hands over early\n"
             "• **🏢 `.company charter <province>`** — trade "
             "company in a far province (1,500g, max 3, never "
             "capital): **100 gold/day**/level, happiness −3 "
             "control cost; `.company claim`/`upgrade`/`revoke`; "
             "lost province = dormant\n"
             "• **QoL:** new lines in `.status` — `.sync` once"),
            ("🎯 Focus tree + 📋 decisions + 💸 war bonds",
             "• **🎯 `.focus`** — real **15-focus tree** "
             "(🪖 military / 🏭 economy / 🏛️ statecraft), "
             "timed 10–120 min, one at a time, rewards on "
             "completion (check `.focus` to claim). Exclusive "
             "choices: **Army Reform vs Naval Doctrine**, "
             "Industrialise vs Agrarian, Diplomacy vs "
             "Isolation; capstone **Proclaim the Empire** "
             "(+1 tech) needs two branches\n"
             "• **📋 `.decisions`** — timed missions (50g, "
             "24h): expand / war chest / recruit / spies / "
             "happiness / tech — hit the target, "
             "`.decisions claim` the reward; lapse = "
             "happiness −3\n"
             "• **💸 `.bonds issue <amount>`** — borrow gold "
             "now, owe **+25% in 7 days** (limit 2,000 + "
             "500/province, max 2 bonds). `.bonds repay`; "
             "default = happiness −15, owed +10%/week, no "
             "new bonds until repaid (land never seized)\n"
             "• **QoL:** real focus/decision/bond lines in "
             "`.status`; slash autocomplete on focus/decision "
             "ids — run `.sync` once"),
            ("🕵️ Espionage depth + 🥊 duels/tournaments + 🏛️ congress",
             "• **Espionage depth:** `.spy <nation> stealtech` "
             "(copy blueprints, +1 tech if they're ahead), "
             "`.spy <nation> propaganda` (their happiness −8, "
             "yours +3), **`.counterintel`** 200g/24h shield "
             "(enemy spy success −15%) — 5 ops on the buttons now\n"
             "• **🥊 `.duel <nation> [wager]`** — wagered "
             "exhibition battle (strength+tech, upsets happen, "
             "**no land lost**): bots instant, players get an "
             "accept/decline challenge (wager escrowed). "
             "`.duel record` W–L/streaks/titles\n"
             "• **🏆 `.tournament join`** (100g) → `.tournament "
             "fill` pads with bot empires → `.tournament start` "
             "single-elimination bracket, champion takes pool "
             "+500 sponsor + title\n"
             "• **🏛️ `.congress`** — propose **sanctions / "
             "embargo / aid / condemn** vs a nation (100g), bots "
             "vote by interest, players `.congress vote yes/no` "
             "(weight by size); sanctions fill the fund, aid "
             "spends it\n"
             "• **QoL:** congress/duel in `.status` decisions; "
             "run `.sync` once for the new slash forms"),
            ("⚔️ Alliance wars + 🔥 rivalries + 🏙️ HOI4 cities",
             "• **`.pact war <pact>`** (leader, justify vs their "
             "leader first) — every member piles in, **shared "
             "score bar** in `.pact war`; **`.pact peace`** "
             "coalition peace priced from it (white/tribute ±30, "
             "bot leaders roll)\n"
             "• **`.rivalry [nation]`** head-to-head record; "
             "**`.rematch <nation>`** revenge justify in **30s**\n"
             "• **🏙️ Cities:** 457 real cities, every province, "
             "**victory points** (Paris/London/Berlin 5 VP...). "
             "`.cities [province|city|nation]`; VP pays "
             "+25 gold each on `.tax`, capitulation % in `.wars`\n"
             "• **HOI4 map:** sea tint, parchment land, dark "
             "borders, city dots+labels (`.map europe`), ⭐ "
             "capital stars, red frontline arrows; war-score "
             "bar, 🎯 focus + 📋 decisions in `.status`, war-goal "
             "screen in `.justify` — same simple dot commands\n"
             "• **QoL:** fuzzy pact names (`.pact war nato`); "
             "spent justifications no longer stay 'ready'"),
            ("🌍 Colonial era + 🏁 wonders race + QoL",
             "• **`.era colonial`** (admin) — c.1750 roster: "
             "**Spanish Empire, Kingdom of Great Britain, "
             "Bourbon France, Qing Dynasty, Russian Empire** "
             "(HARD) + Portuguese/Dutch/Habsburg/Maratha/"
             "Mughal/Tokugawa/Durrani + 8 easy, real colonies "
             "(Spanish Americas, British Thirteen Colonies, "
             "French Quebec/Louisiana), cores/capitals/flags, "
             "colonial respawns (Hanover, Two Sicilies, "
             "Crimea, Mysore...). Fresh seeds/extras/respawns "
             "only — live bots and player land never touched\n"
             "• **🏁 Wonders race:** first nation worldwide to "
             "build each wonder gets **20% of its gold cost "
             "back** + permanent \"first built by\" credit in "
             "`.wonders` (race resets each season). All 8 "
             "built = wonder victory path complete\n"
             "• **QoL:** slash **autocomplete** now on ally/"
             "break/send/trade/spyname too; `.wonders pyramid` "
             "just works (fuzzy ids), bad ids list the exact "
             "next command"),
            ("⚔️ Medieval era + profile cards + QoL",
             "• **`.era medieval`** (admin) — c.1300 roster: "
             "**Mongol Empire, Holy Roman Empire, Kingdom of "
             "France, Delhi Sultanate, Mali Empire** (HARD) + "
             "England, Aragon, Lithuania, Norway, Serbia, "
             "Kamakura, Khmer + 8 easy, real cores/capitals/"
             "flags, medieval respawns (Jerusalem, Trebizond, "
             "Rum...). Like ancient: fresh seeds, extras and "
             "respawns only — live bots and player land are "
             "never touched, no reset needed\n"
             "• **`.card`** — shareable profile-card image "
             "(flag, rank, power, provinces, capital, wonders, "
             "achievements). `.card <nation/@user>` for anyone, "
             "or the new **Card** button on `.status`\n"
             "• **QoL:** slash **autocomplete** for nation names "
             "on justify/declare/attack/peace/siege/naval/air/"
             "traderoute/embargo/annex/puppet/scout/card + "
             "provinces on expand (tier + "
             "province count shown); name-miss errors now say "
             "did-you-mean + the exact next command to type"),
            ("🏛️💥 Capital fall = nation crumbles",
             "Every nation has a **capital** (+25% defence, "
             "shown in `.status`, captured last). Enemy takes "
             "it = **crumble**: small nations collapse, winner "
             "takes ALL remaining land. **Big empires split "
             "into successor states** — Soviet→**Free Russia** "
             "(republic puppets go free), German Empire→**The "
             "German Reich**, Canada→**Quebec + Newfoundland**, "
             "India→**Pakistan + Bangladesh**, British→"
             "Scotland/Wales/Australia/decolonisation, "
             "Ottoman→Turkey + Arab states, France→Free "
             "France, Austria→Hungary/Czechoslovakia/"
             "Yugoslavia. Puppets of a crumbled overlord go "
             "**independent**. Player capital falls? You "
             "continue as a **Free remnant** (3 provinces, "
             "half army, gold/stats kept)."),
            ("🎭 Puppet tribute scales down if you're rich",
             "Puppets no longer print flat 1,000/15min for rich "
             "overlords: tribute is **1,000 at ≤10k overlord "
             "gold, 500 at 50k, 250 at 100k, floor 100 at "
             "250k+**. Unrest also grows slower when less is "
             "squeezed."),
            ("🛡️ Historic pacts: Warsaw / NATO / Central Powers",
             "**Warsaw Pact** (Soviet + all republic puppets), "
             "**NATO** (British, France, Canada, Netherlands, "
             "Belgium, Italy), **Central Powers** (German, "
             "Austrian, Ottoman, Bulgaria) pre-seeded; puppets "
             "follow their overlord in. Players: **`.pact join "
             "<name>`** if strength score (provinces×100 + "
             "soldiers/10 + gold/100) **≥1,200** — bot members "
             "vote. Score **≥2,500** and the pact invites you. "
             "Any member can `.pact invite`."),
            ("📜 Justify wars + annex/puppet settlement",
             "No instant declare: **`.justify <nation>`** pick "
             "🏴 conquest / 🕊️ liberation / 🎭 puppet, wait "
             "**1 minute**, then `.declare`. Victory: "
             "**`.annex <nation>`** — annex land **50/province "
             "(whole country 1,000 cap)** OR **puppet whole "
             "nation (500)** OR liberate conquests. Puppets pay "
             "**up to 1,000 gold/15min** (less if rich), revolt, wage "
             "`.independence`. Bots accept puppeting only when "
             "losing.\n"
             "🎭 **Historic puppets:** Canada/India/UAE/Oman "
             "(British), ALL Soviet republics (Ukraine, Belarus, "
             "Kazakhstan, Baltics, Caucasus, Central Asia, "
             "Moldova — Russia direct only), Egypt/Hejaz/Libya/"
             "Romania/Serbia/Bulgaria (Ottoman), Netherlands/"
             "Belgium/Algeria (France), German colonies, Dalmatia "
             "(Venice), Corsica (Genoa), Duchy of Prussia (Polish "
             "fief), Cyprus (Mamluk tribute), Sudan (Egypt), "
             "Roman/Seleucid/Aksum clients. Empires with no real "
             "puppets get none. Puppets show in "
             "overlord colour/flag (tinted), own name label."),
            ("🚢 Trade routes, embargoes + Ancient era",
             "• **`.traderoute <nation>`** — daily gold for "
             "both sides (max 5 routes, bots propose/accept "
             "too), `.traderoutes` to manage\n"
             "• **`.embargo <nation>`** — 250 gold + 20/day, "
             "breaks routes and blocks trade\n"
             "• **`.era ancient`** (admin) — Roman/Han/"
             "Macedonian/Persian/Maurya + 15 more ancient "
             "bots for fresh seeds & respawns\n"
             "• 🅿️ **Rust scrapped/parked** — branch kept "
             "just in case, Python is the engine"),
            ("🎨 Interactive flag editor + fleet markers",
             "**`.flag editor`** — pattern dropdown, colour "
             "pickers + custom hex modal, swap/random/reset, "
             "live preview on every change, Save/Cancel. "
             "Interactive map now shows ⚓ fleet / ✈️ air "
             "markers with a toggle. Soviet hammer & sickle "
             "redrawn properly (tapered sickle, diagonal "
             "hammer, canton star)."),
            ("🎬 Warpreview starts at the START",
             "Opening frame is war-start ownership now — "
             "Norway-only stays Norway-only, then Finland/"
             "Sweden/Denmark/Germany flip in battle order. "
             "Race fixes too: union pool double-spend, peace "
             "escrow, tunnel bad-token fallback."),
            ("🌱 Starter land guaranteed + full bug sweep",
             "**New players can always start:** `.start` grants "
             "**3 starter provinces** (carved from the weakest "
             "bot if bots ate the whole map — never player "
             "land) + **2,000 gold / 75 soldiers** floor. Bots "
             "now stop expanding into the last **15%** of "
             "unclaimed land. Stuck with 0 provinces? "
             "`.start`, `.expand` or `.move` rescues you free.\n"
             "Bug sweep: `.invest` survives restarts, bot "
             "peace/ally reroll spam blocked, pact-union can't "
             "eat bots, tick no longer overwrites your "
             "mid-tick actions, territory races fixed, map "
             "enclaves (Lesotho!) paint right, one broken cog "
             "can't kill the bot, dashboard is truly read-only."),
            ("🧑‍🏫 Advisor AI actually teaches now",
             "Mention the bot and ask anything: the advisor "
             "knows **all 224 commands** (catalogue generated "
             "from the real registry — no hallucinated "
             "commands), reads your provinces/gold/soldiers/"
             "wars, and teaches step-by-step with the exact "
             "next command to type. New here? Ask it "
             "\"what do I do first?\" Mention chat no longer "
             "also posts \"command not found\" — "
             "`@NationBot check out my nation` just talks."),
            ("🎬 Find YOUR war instantly",
             "Plain **`.warpreview`** now jumps straight to **your** active war — no hunting through everyone else's. Several wars? Picker lists **⭐ your wars first** (with score). `.warpreview all` = full picker (**⭐ your wars → 🤖 bot wars → ⚔️ other wars**), and `.wars` has a **🎬 Preview** button per war."),
            ("🗺️ Roadmap conquered + regional maps",
             "• **`.map europe`** / `africa` / `north america` "
             "/ `asia` / `middle east` / `oceania` — zoomed "
             "regional maps, or switch with the **region "
             "dropdown** on the map message\n"
             "• **Lines: On/Off button** — clean nation fills "
             "with no province borders\n"
             "• Map rendering ~**17x faster** (2.5s → 0.14s)"),
            ("🎬 War ends = warpreview","When a war ends by annexation the bot now auto-posts the **warpreview** replay — no more war film. `.warfilm` still works manually."),
            ("🤝 Bots negotiate now",
             "Losing bots offer **peace + tribute**, winning "
             "bots demand it, bot-vs-bot wars end in negotiated "
             "peace. Peace = **truce** (48h with bots) — no "
             "instant redeclare. Bots also send fair **trade "
             "offers** (`.accepttrade`)."),
            ("🏆 Seasons & chained events",
             "Season rewards now pay **top 10 + participation** "
             "(#11-50), podium scales with field size, titles "
             "for finalists. Choice events can **chain**: your "
             "choice today returns tomorrow with consequences."),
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
            ("Conquered ✅",
             "Playable rebels • dynasties & heirs • trade "
             "companies • focus tree + decision missions • war "
             "bonds/loans • espionage depth • duels & "
             "tournaments • world congress • alliance wars • "
             "rivalries • HOI4 map + cities/VP • colonial/"
             "medieval eras • wonders race • profile cards — "
             "see Latest."),
            ("Planned (no dates promised)",
             "• **Map timelapse export** — your empire's "
             "growth as a shareable GIF (next up; needs "
             "ownership-history snapshots first)"),
            ("Also on deck",
             "• **Moving naval/air campaigns** — fleets that "
             "actually sail the interactive map\n"
             "• **Living world** — resource price shocks, "
             "climate disasters, scarcity events\n"
             "• **Capital buildings** — build up your "
             "capital province for empire-wide bonuses"),
        ],
    },
    {
        "title": "🔭 Roadmap — Later / Ideas",
        "color": discord.Color.purple(),
        "fields": [
            ("On the board",
             "• **Named-tunnel setup** — stable dashboard "
             "link once a domain is connected"),
            ("Big ideas",
             "• **Tech branches** — specialise your nation "
             "(military / economy / espionage paths)\n"
             "• **Seasonal resets** — fresh map each season, "
             "legacy rewards carry over\n"
             "• **Spectator mode** — watch wars live without "
             "a nation\n"
             "• **Mobile dashboard + i18n** — phone-friendly "
             "map, more languages\n"
             "• **Era crises** — scripted Seven-Years-War / "
             "Punic-War style flashpoints per era roster\n"
             "• **Refugee flows** — wars push citizens into "
             "neighbours: population, happiness, border events"),
            ("Parked 🅿️",
             "• **Rust engine — scrapped for now.** The "
             "`rust` branch is kept just in case, and "
             "`/rust` / `/py` still fall back to Python "
             "safely. Python is the engine."),
            ("Done phases ✅",
             "Core stabilisation • Expansion & war rework "
             "• Victory conditions • Civil wars • Historic "
             "empires • Region merge • Roadmap Next (Dec 28)"),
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
            ("🔗 Stable dashboard link (optional)",
             "Named Cloudflare tunnel support: set "
             "`CLOUDFLARE_TUNNEL_TOKEN` + `DASHBOARD_URL` and "
             "the interactive-map link survives restarts "
             "(needs your own domain — steps in README)."),
            ("🎬 Warpreview looks right now",
             "No more black bookend frames, flag-chip spam cut "
             "to a handful at the front, troop counts in the HUD "
             "corners, score/battle counter tick up live, wider "
             "theatre crop with side-colour legend bars."),
            ("👋 NationBot says hello now",
             "Add the bot to a server and it posts a welcome "
             "message pointing new players at `.start`, "
             "`.tutorial` and `.warhelp` — once, in the best "
             "channel it can post in."),
            ("⌨️ EVERY command has a slash version now",
             "Dot commands still rule, but all **224** of "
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
            ("📄 Paginated .updates",
             "`.updates` became paginated — ◀ Prev / Next ▶ "
             "for changelog, roadmap and how-to-play."),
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


# Discord embed limits, with headroom: 6000 total chars across
# title+description+fields+footer, 256 title, 4096 description,
# 25 fields, 256 field name, 1024 field value.
MAX_EMBED_CHARS = 5500
MAX_FIELD_VALUE = 1024
MAX_FIELD_NAME = 256
MAX_FIELDS = 25
_FOOTER = "Use .warhelp to browse every command"


def _split_value(value, limit=MAX_FIELD_VALUE):
    """Split a field value into <=limit chunks, preferring line
    then space boundaries so bullets stay readable."""
    chunks = []
    rest = str(value)
    while len(rest) > limit:
        cut = rest.rfind("\n", 0, limit)
        if cut < limit // 2:
            cut = rest.rfind(" ", 0, limit)
        if cut < limit // 2:
            cut = limit
        chunks.append(rest[:cut].rstrip())
        rest = rest[cut:].lstrip("\n ")
    if rest:
        chunks.append(rest)
    return chunks or [""]


def _page_fields(page):
    """Yield (name, value) with name/value within Discord limits;
    oversized values become "(cont.)" continuation fields."""
    for name, value in page["fields"]:
        name = str(name)[:MAX_FIELD_NAME]
        chunks = _split_value(value)
        for j, chunk in enumerate(chunks):
            yield (name if j == 0 else f"{name} (cont.)"[:MAX_FIELD_NAME],
                   chunk)


def build_embeds():
    """PAGES -> embeds with Page x/y footers, in order.

    A logical page becomes as many physical embeds as needed so
    every embed stays <=MAX_EMBED_CHARS total (footer included)
    and <=MAX_FIELDS fields; continuation embeds repeat the
    title with "(cont.)". No content is dropped."""
    physical = []  # (title, color, [(name, value), ...])
    for page in PAGES:
        title = str(page["title"])[:256]
        cont_title = f"{title} (cont.)"[:256]
        # Reserve room for the longest possible footer.
        footer_len = len(f"Page 999/999 • {_FOOTER}")
        chunks, current = [], []
        current_len = len(title) + footer_len
        for name, value in _page_fields(page):
            field_len = len(name) + len(value)
            if current and (len(current) >= MAX_FIELDS
                            or current_len + field_len
                            > MAX_EMBED_CHARS):
                chunks.append(current)
                current = []
                current_len = len(cont_title) + footer_len
            current.append((name, value))
            current_len += field_len
        chunks.append(current)
        for j, fields in enumerate(chunks):
            physical.append((title if j == 0 else cont_title,
                             page["color"], fields))
    embeds = []
    for i, (title, color, fields) in enumerate(physical, 1):
        embed = discord.Embed(title=title, color=color)
        for name, value in fields:
            embed.add_field(name=name, value=value, inline=False)
        embed.set_footer(text=f"Page {i}/{len(physical)} • {_FOOTER}")
        embeds.append(embed)
    return embeds
