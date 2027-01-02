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
            ("🤖 Auto-attack + soldier market + faster bot wars",
             "• `.autoattack <nation/province> [level] [tactic]` "
             "repeats the real `.attack` (max **12**, every 30s, "
             "stop/status buttons; peace/truce stops it)\n"
             "• `.attack central mexico 10 naval` targets a "
             "**specific province**\n"
             "• **Soldier market**: finite supply, "
             "**+4,000/hour**, price rises as it drains — bots + "
             "AI agents buy from the same pool (`.buysoldiers` "
             "shows supply)\n"
             "• **Spoils nerfed**: 3% gold/2% goods, capped "
             "2,500g — no 20k army off one rich bot\n"
             "• **Bot wars faster**: halved action intervals, "
             "2 battle rounds, defenders counter-attack; bots "
             "trade commodities + shares so the market thrives"),
            ("🏴 Alliance wars capture land",
             "• Pact-war battles vs **any enemy member** now "
             "actually fight + **capture provinces** — member "
             "fronts were silently doing nothing\n"
             "• Campaign through an **ally's border**, shared "
             "score counts everyone; last territory stays "
             "bot-proof"),
            ("🗺️ Tactics province picker — huge nations",
             "• Enemy owns **everything (200+ provinces)**? "
             "`.tactics` province list now **pages** past "
             "Discord's 25 cap, with **🔎 search** (partial "
             "names) + filter front/capital/coastal/progress\n"
             "• Fronts first, then capital/coastal; text "
             "`province=mosc` resolves partials; /app Attack "
             "tab gets the same search picker"),
            ("🎯 .declare → .attack same nation",
             "• Duplicate nation names no longer flip between "
             "commands — `.declare Soviet Union` then "
             "`.attack soviet union 10` hits the **same** civ "
             "(your war opponent wins the name)"),
            ("⚔️ Pact war = EVERY enemy member",
             "• `.pact war` now puts you at war with **every "
             "member of the enemy pact** individually — nobody "
             "skipped, mid-war joiners pulled in\n"
             "• `.attack`, bots + AI agents hit **any** enemy "
             "member (no extra justify); peace truces **every** "
             "pair"),
            ("🧭 Free-text plans understood",
             "• `.pact discuss message the soviets... plan a "
             "counter attack... safe haven in north america` "
             "now routes into the **real counterattack "
             "planner** — fronts, odds, aid, timing\n"
             "• Leader replies to your actual plan (no greeting "
             "repeat); unclear target asks who to hit"),
            ("👑 Leader says it out loud + /leaders page",
             "• `.pact discuss` now opens every result with "
             "**💬 <leader> says:** + their quoted reply — in "
             "the embed **and** the message, counter-propose "
             "included\n"
             "• New **/leaders** website page: every pact "
             "leader, personality, memory, discussion log + "
             "talk form when logged in"),
            ("🛡️ Last territory bot-proof + offline defence",
             "• Down to **one territory**? AI nations can "
             "**never** take it — bots cannot wipe a player, "
             "online or offline (campaign meter caps 92%)\n"
             "• Multi-territory + **offline 30min+**: defence "
             "**×1.30 scaling to ×1.80**, losses/loot shrink, "
             "campaign gains halved. Online = normal"),
            ("✨ App slick polish — no buttons over text",
             "• `/app` panels: **close buttons in sticky headers**, "
             "toast/login banners push the map down instead of "
             "covering text, zoom/legend get their own bar\n"
             "• Top bar wraps (More menu + `.link` code work on "
             "phones), panels scroll internally and never stack "
             "over each other, 40px touch targets"),
            ("⚡ /app optimized — faster load + map",
             "• Map geometry + command catalogue **lazy/cached** "
             "instead of inlined every load; polls are **slim + "
             "ETag** and skip unchanged re-renders\n"
             "• Canvas fills **batched by nation colour**, "
             "viewport/label culling, rAF pan/zoom — smoother "
             "on phones"),
            ("☁️ Website Error 1016 fixed (Worker backend)",
             "• On **Render** the bot now pushes its "
             "`*.onrender.com` URL to the Cloudflare Worker at "
             "**startup** — workers.dev no longer proxies to a "
             "dead tunnel\n"
             "• Host must set **CF_API_TOKEN/CF_ACCOUNT_ID on "
             "Render**; startup log names any missing var"),
            ("📜 Terms + Privacy pages",
             "• **`.tos`** / **`.pp`** (slash `/info tos|pp`) link "
             "the stable **nationbot.multibots.workers.dev/tos** "
             "and **/pp** pages, footer-linked in `/app`\n"
             "• Plain English: virtual gold only, fair play/bans, "
             "Discord ID + game data in Turso, essential cookies, "
             "never sold, deletion via support"),
            ("🗺️ App polish — closable windows, better map",
             "• Every `/app` panel closes: **× button, Esc**, "
             "top-bar Nation/Wars/Commands toggles to reopen\n"
             "• Map: province/nation **labels when zoomed**, "
             "hover highlight, **pinch zoom**, loading + "
             "reconnect states\n"
             "• Command Centre category chips, tab quick-action "
             "buttons (economy/military/diplomacy/wars), polls "
             "no longer wipe what you're typing"),
            ("🤖 Advisor nerfed + 🧾 passive hourly tax",
             "• Advisor **only advises** now: 'make me rich' "
             "executes nothing, no auto tax/gather, **loop removed**\n"
             "• Confirm **ONE** action (button or "
             "`.advisor confirm <action>`), ≤1,000g, cooldowns\n"
             "• **Passive tax:** citizens pay hourly into treasury "
             "like a president — `.tax` summary/settle, "
             "`.tax <0-30>` sets rate, bots pay too, high rates "
             "hurt happiness"),
            ("☁️ Cloudflare Worker front door — auto-updating",
             "• Activity lives at stable "
             "**nationbot.multibots.workers.dev**; Worker proxies "
             "to the X Systems dashboard\n"
             "• Bot **auto-updates BACKEND_URL** on every tunnel "
             "rotation (CF_API_TOKEN/CF_ACCOUNT_ID env) — no "
             "manual re-paste after restarts\n"
             "• Website-only setup, no terminal: "
             "`docs/CLOUDFLARE_WORKER.md`"),
            ("🚀 Render = permanent website URL",
             "• On Render the site uses the permanent "
             "`*.onrender.com` URL automatically and the "
             "changing Cloudflare quick tunnel is "
             "**auto-disabled** — Activity/OAuth mappings "
             "stop breaking every redeploy\n"
             "• Cleaner startup logs: one slash summary + "
             "startup timing, no per-cog spam"),
            ("⌨ EVERYTHING in the app + Activity 404 fixed",
             "• **⌨ Command Centre** in `/app`: search all **277** "
             "commands, quick actions, argument forms, output log "
             "— **245 runnable** (economy, companies/dropship, "
             "market/bank/loans, pacts, politics, research…)\n"
             "• Real Discord callbacks: same guards, costs and "
             "cooldowns; admin/destructive stay in Discord\n"
             "• **Activity 404 fixed:** app serves at Discord's "
             "`/?frame_id=` entry, proxy paths handled, session "
             "works inside the iframe — portal mappings must be "
             "`/sdk`, `/api`, then `/` = bare domain"),
            ("⚔️ Operation D-T-A — NationBot inside Discord",
             "• **`/app`** HOI4-style full-screen map: click "
             "province, nation panel, diplomacy/economy/military/"
             "wars tabs, active fronts + momentum, live polling\n"
             "• Discord **Activity** ready: SDK + OAuth identify "
             "inside Discord, normal web page outside. Pen enables "
             "Activities + URL mappings on the existing app — "
             "`docs/OPERATION_DTA.md`\n"
             "• **Website login now:** Login with Discord on "
             "`/app`, or `.link` for a one-time code (works even "
             "when the tunnel URL changes)\n"
             "• **⚔ Attack from the website:** click a foreign "
             "province → domain/formation/strategy/intensity, "
             "exact `.tactics` odds, Justify → Declare → Launch "
             "— same guards/cooldowns as Discord, bots included"),
            ("🛒 Dropshipping + 🏢 niche companies",
             "• `.dropship` dashboard: **Source New Product** modal, "
             "AI gatekeeper roasts troll products (**HELL NAH**), "
             "approved = hype/margin/trend 24-72h passive gold/hour, "
             "trend death -90%\n"
             "• Store tiers, slots 1→10, logistics Sea→Drone, "
             "marketing + AI **sponsors** (controversy/viral rolls)\n"
             "• `.corp`: **one company per niche** (tech/fashion/"
             "food/military/luxury…), factories, staff, **IPO**, "
             "tax/tariffs, **trade wars**, sabotage — **bots do "
             "all of it too**\n"
             "• **Bots buffed AGAIN:** HARD recruit **240**/10m, "
             "cap **24k**, starts 5k tech 7, catch-up **135%** "
             "of strongest human, home defence **+42%**, bot "
             "offensive +15%; agents hungrier, commerce busier"),
            ("⚔️ Stronger army wins + bots buffed + agents hunt you",
             "• Battle rolls narrowed/centred, modifier stack "
             "**capped**, underdog spirit proc **gone** (max +10%), "
             "**ground tech matters** (+15%/level) — equal ~50%, "
             "1.25x ~97%, 2x ~100%; blitz still gambles\n"
             "• Bots buffed again (HARD esp.): recruit/caps/"
             "catch-up/adaptation up + tier **home defence** "
             "(HARD +42%) in `.attack`, tick battles, `.tactics` "
             "and `.bots` odds — all exact mirrors\n"
             "• 🤖 AI agents act every **2 min** and now "
             "**justify/declare/campaign vs human nations** "
             "(truce + last-territory/offline shield respected) — `.aiagents`"),
            ("📺 Live war fixed — both sides can win",
             "• Live wars no longer animate a **predetermined "
             "winner** sweeping to a 'WINS?' card — the front "
             "follows the real battles **both ways** and ends at "
             "the current state\n"
             "• **Win chances for both sides** (score + forces + "
             "provinces, always summing to 100) on the website "
             "player, `.livewar` and `.warpreview`, changing as "
             "battles land\n"
             "• The video actually **refreshes** when battles, "
             "score or forces change (it used to stay frozen)"),
            ("👑 Kill pact leader = seize it + .pact aid + tactics",
             "• Kill a pact leader (capital fall) and you **seize "
             "leadership** of their pact\n"
             "• `.pact aid <pact|nation> <gold> [soldiers]`; "
             "`.pact aid` alone = buttons\n"
             "• Tactics: 7 new formations, battle-tactic select, "
             "levels 1-10"),
            ("🧹 .pact sneak — sway your bot leader",
             "• Bot leader declined your alliance war (cooldown "
             "too long)? `.pact sneak <rival>` — pose as the "
             "palace cleaner, slip something in their drink\n"
             "• Odds shown first: **~60-70% success**, spies/"
             "tech help, HARD leaders watch closer. Success = "
             "war declared despite cooldown. Caught = fine, "
             "happiness + relation hit, suspicion raises risk\n"
             "• **No attempt cooldown** — retry immediately, "
             "but each time caught stacks suspicion (-7% odds)"),
            ("🏛️ Bot ideologies + 36 countries + alliance wars",
             "• Every bot country now has an **ideology** "
             "(Soviet=communism, pacifists barely fight, "
             "capitalists earn, fascist/destruction bots hunt "
             "wars) — see `.bots` / `.scout`\n"
             "• **36 bot countries** by default (was 20), more "
             "named nations in every era\n"
             "• Bots **form/join ideology pacts** proactively "
             "(Iron Pact, Crimson Concord, Peace League…) and "
             "pact leaders declare **alliance wars** far more "
             "often — human members get called to arms"),
            ("🧱 Bohemia Reborn x40 + 🏛️ Free Norge fixes",
             "• Bot respawn names never stack **Reborn** again "
             "(Bohemia Reborn 2 Reborn Reborn… 💀) — canonical "
             "**X Reborn / Reborn 2 / Reborn 3**, existing absurd "
             "names auto-normalized on boot, and respawns rise "
             "at their historic home (no more Bohemia in "
             "Turkmenistan)\n"
             "• **Offline shield (superseded 2027-01-02):** bots captured NO provinces "
             "from a player inactive **6h+** — no overnight "
             "capital fall, crumble or \"Free <name>\" rename "
             "while you can't defend. Capital = your real "
             "capital province only, remnant keeps a contiguous "
             "3 provinces + half army, and capital-fall "
             "announcements ping you and are never dropped"),
            ("⚖️ Balance audit: money printers patched",
             "• Market/share trades now pay **slippage** — big "
             "buy→sell round trips can't harvest price impact\n"
             "• Card supplies cost **2.2g/food** (credit premium): "
             "gold-back no longer beats resale at any tier\n"
             "• Credit score gains are **size-scaled, once/day** "
             "(loan/card cycles can't farm Black)\n"
             "• Advisor tax capped **5,000g / 4h** (no bypassing "
             "manual `.tax` limits); inflation now cuts tax/work "
             "income too\n"
             "• Unpaid forgery fines **block new forging** and are "
             "garnished from dividends/advisor tax; front-company "
             "seizures come from the owner's gold, not thin air\n"
             "• Crisis market shocks capped **±10%**; dividend "
             "clock resets when you buy more shares (claim first!); "
             "fleets/squadrons take **return fire** on "
             "blockade/bombard"),
            ("🏁 NEW Seasonal Resets + 🌐 Languages + 📱 Mobile dashboard",
             "• **`.season info`** — the BIG season (default 30 days): "
             "countdown, live top-10, end rewards. Admin "
             "**`.season start [days]`** / **`.season end`** (confirm "
             "button). Ending archives final standings "
             "(**`.season archive [n]`**), pays top-10 rewards + "
             "titles (👑 Season Sovereign…), then **soft-resets "
             "everyone**: starter stats, territories released — "
             "**bank account, credit card + credit score, cards and "
             "titles are KEPT**\n"
             "• **`.language`** — English / العربية / اردو / Español "
             "picker buttons; dashboard nav/headlines + `.season "
             "info` follow it (dashboard also has a 🌐 picker, "
             "RTL for ar/ur)\n"
             "• **📱 Dashboard is mobile-friendly now**: no sideways "
             "scroll, big tap targets, tables swipe"),
            ("🚢 NEW Fleets, Squadrons + 👀 Spectator Mode",
             "• **`.fleet deploy`** turns your ships into a real "
             "unit in a sea zone — **`.fleet move <zone>`** sails "
             "zone-to-zone over time (12m/hop, `.fleet zones`), "
             "upkeep per hour, missions: **blockade** (drains "
             "enemy trade), **bombard**, **intercept** enemy units "
             "in your zone, **patrol**. Max 3 fleets; deployed "
             "ships leave the `.navy` pool until `.fleet recall`\n"
             "• **`.squadron`** same for planes (4m/hop, max 3 "
             "hops from home, bombard/intercept — air still "
             "captures nothing). ⚓ Port = expedition fleet + "
             "faster/free home upkeep. Bots deploy and blockade "
             "too. Units show as chips on `.map`\n"
             "• **`.spectate <war|nation>`** live score / "
             "provinces / battles / fleets; **`.spectate follow`** "
             "posts updates here after every battle and the "
             "warpreview GIF when the war ends"),
            ("🌳 NEW Tech Branches + 🏠 Refugees + 🦠 Era Crises",
             "• **`.research`** — real branching tree: ⚔️military "
             "💰economy 🚢naval ✈️air 🏭industry, tiers 1-4, "
             "research points (+/h from population+tech), gold + "
             "real time, cross-branch prereqs, **exclusive tier-4 "
             "doctrines** (Blitz vs Fortress…). Effects are live: "
             "attack/defence/naval/air in battles, tax + work "
             "income. Bots research too\n"
             "• **`.refugees`** — war/unrest/crises push citizens "
             "to neighbours; host **Accept** (happiness strain → "
             "settled workforce bonus up to +15% tax/work) or "
             "**Reject** (−10 relations, flow moves on); return "
             "them home when peace comes\n"
             "• **`.crisis`** — era events: ancient plague, "
             "medieval famine, colonial revolt, modern crash… "
             "3 choices each, real costs, income effects + "
             "commodity market shocks. Unanswered = resolves "
             "itself badly in 24h"),
            ("🤖 NEW Advisor Agent — it DOES stuff",
             "• **@NationBot make me rich** / `.advisor rich|expand|defend|happy` "
             "— tax, cheer/festival, advertise, deposit, recruit, justify "
             "weakest safe bot (never allies/pact/puppets; YOU confirm "
             "`.declare`)\n"
             "• **`.advisor loop on [goal]`** manages your country every "
             "~10 min offline or online, caps+cooldowns, `.advisor log`, "
             "`.advisor loop off` stops. Allowlisted actions only"),
            ("🏦 NEW `.bank` — Nationsbank + credit cards",
             "• **`.bank deposit/withdraw <amt|all>`** 0.2%/day interest · "
             "credit score shared with `.loan`\n"
             "• **Cards by wealth+score:** Normal 0-15k (1% gold-back) · "
             "Gold 15-75k (2%) · Premium 75-500k (3%) · Max 500k-1m (5%) · "
             "**Black 1m+ (8%)**. Bigger card = bigger fee + per-statement fee\n"
             "• **Pick any tier up to eligible** (picker shows fee vs "
             "breakeven spend), downgrade anytime free. `.bank spend` "
             "supplies on credit, cashback capped/statement, "
             "`.bank pay` — late = 10% + credit hit + frozen"),
            ("🏦 NEW `.loan` — player + UN loans",
             "• **`.loan offer <nation> <amount> [days] [interest%]`** "
             "— borrower gets Accept/Reject buttons, gold moves on accept\n"
             "• **`.loan un <amount> [days]`** — United Nationbots lend "
             "up to **500,000g**, term max **3 real days**, interest "
             "scales with amount/term/credit score\n"
             "• **`.loan repay [amount]`** partial repayments · "
             "**`.loans`** ledger + credit score + due-soon warnings\n"
             "• Default = credit hit, lender grievance (30s justify), "
             "UN garnish + sanctions. **War on your lender = debt "
             "betrayal** 💀 debt +25%, happiness -10\n"
             "• ⚖️ **UN printer patched:** one active UN loan "
             "(500k total), garnish hits bank balance too, card "
             "tiers use net wealth minus debt, tiny loans barely "
             "raise credit"),
            ("🔘 Embed buttons everywhere",
             "• ⚖️ **Forge/print exploit patched:** forge 45% "
             "cost, 30% detection, 1h cooldown, unpaid fines = "
             "fraud debt; printgold capped 2,000/6h\n"
             "• **`.market`** — pick asset + amount, **Buy/Sell**, "
             "1D/1W/1M chart, Refresh, Dividends, Portfolio buttons\n"
             "• **`.printgold`** amount buttons + confirm · "
             "`.forge` resource/amount pickers · `.appraiser` "
             "hire/auto/appraise · `.frontcompany` reports/IPO/close\n"
             "• **`.buildings`** picker + build · `.focus` start/"
             "cancel · `.congress` vote yes/no · `.rebels` join/"
             "incite/attack/fund/leave · `.timelapse`/`.worldevents`/"
             "`.inflation` refresh. Owner-only, double-click safe"),
            ("📈 NEW `.market` — stock market (Apple Stocks style)",
             "• Old listings/auction market + `.invest` are **gone** "
             "(escrow/principal auto-refunded on boot). **`.market`** "
             "is now a live exchange: dark chart PNG, big price, "
             "green/red %, gradient line, **1D/1W/1M** pills, "
             "watchlist sparklines\n"
             "• **Commodities** food/wood/stone prices move every "
             "~10 min (shocks: droughts/wars) — `.market buy wood 100`, "
             "`.market sell`, portfolio P/L, bots trade too\n"
             "• **Company shares:** `.market ipo` lists your trade/"
             "front company, price follows performance, "
             "`.market dividends` claims payouts"),
            ("🖨️ Print gold, 🎭 forge, 🔍 appraiser, 🕵️ front companies",
             "• **`.printgold <amount>`** — gold now, **inflation %** "
             "rises (buy costs up, sell proceeds taxed, happiness "
             "hit, decays slowly). `.inflation` world board\n"
             "• **`.forge <resource> <amt>`** counterfeits at "
             "**45%** value, **30%** detection, **1h cooldown**; "
             "caught = **2x fine**, unpaid part = **fraud debt** "
             "garnished from later gold, buyer furious\n"
             "• **`.printgold`** capped **2,000**/6h\n"
             "• **`.appraiser hire` 500g** + `.appraise` catches "
             "forgeries & spy fronts (auto-check toggle)\n"
             "• **`.frontcompany found weapons <nation>`** — secret "
             "gov front, intel reports grow, exposure = host rage"),
            ("🎬 Timelapse + 🏛️ capital buildings + 🌍 living world",
             "• **`.timelapse`** — ownership snapshots hourly, "
             "empire-growth GIF (history starts now, grows daily)\n"
             "• **`.buildings`** — treasury/granary/barracks/walls/"
             "market hall/observatory/mint, levels 1–3\n"
             "• **`.worldevents`** — drought/flood/boom/plague/gold "
             "rush hit regions + move commodity prices. "
             "Redeploy + `.sync` once"),
            ("🌐 Tunnel auto-respawns + faster `.map`",
             "• Quick tunnel expires/dies? Supervisor now "
             "**respawns it forever** (backoff, fresh link in "
             "`.map` button) + health-check kills a hung "
             "cloudflared — no bot restart needed. `.map` uses "
             "cache first (was 6.2s live), Refresh forces. "
             "Rebel attack errors no longer crash"),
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
             "Every nation has a **capital** (+20% defence, "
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
        ],
    },
    {
        "title": "📝 Recent Rounds",
        "color": discord.Color.blue(),
        "fields": [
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
             "Stock market + print/forge/appraiser • front "
             "companies • timelapse • capital buildings • "
             "living world • playable rebels • dynasties • "
             "trade companies • focus tree • war "
             "bonds/loans • espionage depth • duels & "
             "tournaments • world congress • alliance wars • "
             "rivalries • HOI4 map + cities/VP • colonial/"
             "medieval eras • wonders race • profile cards — "
             "see Latest."),
            ("Planned (no dates promised)",
             "• **Moving naval/air campaigns** — fleets that "
             "actually sail the interactive map\n"
             "• **Tech branches** — specialise military / "
             "economy / espionage"),
            ("Also on deck",
             "• **Seasonal resets** — fresh map, legacy rewards\n"
             "• **Spectator mode** — watch wars live\n"
             "• **Era crises + refugee flows**"),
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
            ("🤝 Bots negotiate now",
             "Losing bots offer **peace + tribute**, winning "
             "bots demand it, bot-vs-bot wars end in negotiated "
             "peace. Peace = **truce** (3h) — no "
             "instant redeclare. Bots also send fair **trade "
             "offers** (`.accepttrade`)."),
            ("🏆 Seasons & chained events",
             "Season rewards now pay **top 10 + participation** "
             "(#11-50), podium scales with field size, titles "
             "for finalists. Choice events can **chain**: your "
             "choice today returns tomorrow with consequences."),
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


MAX_EMBED_CHARS = 5500


def build_embeds():
    """PAGES -> embeds with Page x/y footers, in order.

    Logical pages split into physical embeds under Discord's
    6000-char limit (the Latest page outgrew one embed and
    .updates crashed live); no field is dropped."""
    embeds = []
    for page in PAGES:
        chunks, current, size = [], [], len(page["title"]) + 60
        for name, value in page["fields"]:
            field_size = len(name) + len(value)
            if current and (size + field_size > MAX_EMBED_CHARS
                            or len(current) >= 25):
                chunks.append(current)
                current, size = [], len(page["title"]) + 60
            current.append((name, value))
            size += field_size
        if current:
            chunks.append(current)
        for index, chunk in enumerate(chunks):
            title = page["title"] + (
                f" ({index + 1}/{len(chunks)})"
                if len(chunks) > 1 else "")
            embed = discord.Embed(title=title,
                                  color=page["color"])
            for name, value in chunk:
                embed.add_field(name=name, value=value,
                                inline=False)
            embeds.append(embed)
    for i, embed in enumerate(embeds, 1):
        embed.set_footer(
            text=f"Page {i}/{len(embeds)} • "
                 "Use .warhelp to browse every command")
    return embeds
