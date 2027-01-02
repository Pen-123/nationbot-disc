# NationBot Update Log

For contributors and players: what shipped, how to test it, and what
the host needs before it is live. Newest entry first — add yours at
the top under a `## YYYY-MM-DD — Title` heading. This file is
rendered on the website at [/updates](/updates) and summarised
in-game by `.updates`.

## 2027-01-02 — Auto-attack, soldier market, spoils nerf, faster bot wars, bot market

- `.autoattack <nation/province> [level] [tactic] [attacks=N]`
  repeats the real `.attack` (all war/truce/ally/cooldown/cost
  guards re-checked every cycle), capped at 12 attacks one
  every 30s, Stop/Status buttons, `.autoattack stop|status`;
  stops itself on peace/truce/refusal. No infinite auto-play.
- `.attack central mexico 10 naval` targets a specific
  province (exact bare/full name or unique fragment; ambiguous
  fragments never guess). Nation form unchanged; land/sea/air
  domain words accepted as tactics.
- Soldier market (`bot/soldier_market.py`): one finite pool,
  starts 6,000, restocks +4,000/hour to 20,000, price 20g
  rising to 45g as supply drains. `.buysoldiers` with no amount
  shows supply/price/restock/recent buys. Bot paid
  mobilization and AI-agent recruiting buy from the same pool
  at the same price — bots can buy soldiers, and compete with
  humans for supply.
- Spoils of war nerfed hard: 3% gold / 2% goods with caps
  (2,500g / 1,000 each) in `battle_tactics.spoils_of_war`;
  bot tier loot multipliers cut (0.3/0.5/0.8); bot tick battle
  loot 8% -> 2% capped 1,500g.
- Bot wars faster: loop 45s -> 20s, action intervals roughly
  halved (HARD 35-90s), due cap 3 -> 6, two battle rounds per
  due bot per war, defender bots counter-attack in plain wars.
- Market thrives with bots: `bot_market_tick` up to 12 bot
  traders per 5-min tick, sell-dear + buy-cheap both ways up
  to 2,000 units, plus company-share buying/selling.
- Host step: redeploy/restart + `.sync` once (new
  `/autoattack` slash command).

## 2027-01-02 — Alliance wars actually capture land

- Bug: pact-war bot battles vs a non-leader member silently
  returned nothing — the battle guard required the defender to
  be a war principal, so member fronts never fought, scored or
  captured. Only leader-vs-leader took land.
- Bot members now capture a border province per won battle
  from **any** enemy member (blitz two, siege/air rules as
  usual); same-side friendly fire blocked. A wiped or
  capital-fallen member falls but the alliance war continues;
  blowout peace uses shared side totals scaled by pact size.
- Humans + AI agents campaign through an **ally's border**
  too (range, province pick, strategy gate and agent fronts
  all see the whole pact front), capturing at meter 100%;
  agent margin no longer stalls short of capture.
- Shared score counts mid-war joiners; battle/capture score
  records for members without a coalition row. Blitz can no
  longer wipe a 2-province player past the last-territory
  shield (rechecked per capture).
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — Tactics province picker for huge nations

- Bug: `.tactics` province select was `provinces[:25]` — when a
  nation owns everything (200+ provinces) most provinces were
  simply unpickable, no paging or search.
- Picker now sorts border/front provinces first (most fronts,
  then campaign progress), then capital, then coastal, and
  pages inside Discord's 25-option cap (21 provinces + prev/
  next/search/filter rows). 🔎 opens a search modal (partial
  names), filter cycles all/front/capital/coastal/progress,
  clear restores the full list. Placeholder shows shown/total
  and page x/y.
- Text `province=` accepts partial fragments (`province=mosc`,
  `province=new_yor`) resolved exact > prefix > substring;
  `.attack` campaign province resolves the same way.
- /app Attack tab: province search box + filter over the same
  fronts-first list from the preview campaign.
- Shared helpers in `bot/province_campaign.py`
  (`sort/filter/resolve_province_*`); tests cover a
  250-province nation, every province reachable by paging.
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — .declare then .attack same nation (duplicate names)

- Bug fix: `.declare Soviet Union` succeeded, then
  `.attack soviet union 10` said "not at war". Two civs can
  share a name and the civ list sorts by last_active, so the
  exact-name pick flipped between calls — declare hit one id,
  attack resolved the other.
- Name resolution is now deterministic for duplicates (caller's
  ongoing war opponent first, then bot, land-holding, most
  land, id — never list order), wired through
  attack/declare/justify/tactics/campaign and web attack.
  War-id comparisons are string-normalised.
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — Pact war = war with every enemy member

- Bug fix: `.pact war` rode leader-vs-leader + coalition
  auto-join, but members were skipped (no border, bilateral ally
  of the enemy leader, puppet of the enemy), bots/agents only
  fought the enemy leader, and ally/truce guards blocked
  member-vs-member attacks — so you were NOT at war with most
  of the enemy pact.
- Now every member auto-joins (force, no skips) and the
  member-vs-member war relation resolves from the alliance doc
  (stored + current pact members, so legacy wars and mid-war
  pact joiners count too): `.attack`/justify, bot battles, AI
  agent campaigns, discussion counterattacks and map frontlines
  all cover every enemy member. Pact-war relation overrides
  bilateral ally/truce/ceasefire blocks between members.
- Peace ends it for everyone and truces every cross-pact pair
  (3h), whichever peace path the leaders use.
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — Free-text pact discussion understands plans

- Bug fix: a detailed free-text `.pact discuss message` (e.g.
  "the soviets own nearly everything we have to plan a counter
  attack ... safe haven in north america then rebuild with the
  atlantic protecting us") only got the leader's greeting back,
  tone +0. Free text is now parsed for intent
  (counterattack/war/peace/aid/trade), target (nation/pact by
  name or demonym — "the soviets" → Soviet Union / its pact),
  regions (North America, Atlantic, ...) and strategic tone.
- A clear intent routes into the real machinery: counterattack
  plans with fronts, simulated odds/losses, aid and timing,
  Accept/Counter-propose as usual; the leader's reply names the
  enemy, the haven strategy and the fronts. Strategic detail
  scores positive tone. Ambiguous/missing target asks a
  clarification with options instead of a dead "replied".
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — Leader reply visible + /leaders website page

- Bug fix: `.pact discuss` buried the AI leader's reply as a
  plain embed description (and the counter-propose screen
  dropped it), so players couldn't see what the leader said.
  Now every result opens with **💬 <leader> says:** + the
  quoted reply and verdict line in the embed **and** in the
  message content; menu greeting, preview, counter-propose,
  confirm and cancel all keep the leader's words on screen.
- New website page **[/leaders](/leaders)** (+ `/api/leaders`):
  every pact leader (AI/human, tier, ideology), personality
  traits, greeting, aggregate memory (relationship, counters,
  grievances, promises) and recent discussion log — no member
  ids exposed. Logged-in players get a talk form posting to
  the existing `/api/app/discussion`; the /app Diplomacy tab
  now puts the discussion panel first with quote-block replies.
- Host step: redeploy/restart only, no `.sync`.

## 2027-01-02 — Last territory bot-proof + offline defence

- A player down to **one territory** can never lose it to an
  AI/bot nation — bots cannot wipe a player, online or
  offline. Bot battles capture nothing from a one-province
  human (no capital fall/crumble), AI-agent campaigns cap
  the meter at **92%**, and agents won't start a conquest
  war on a one-province human. Humans can still take it;
  bot-vs-bot unchanged.
- Multi-territory humans can still lose provinces to bots,
  but **offline is much harder**: inactive 30min+ (or
  unknown) gives defence **×1.30 scaling +0.05/hour away,
  cap ×1.80**, defender losses and loot shrink by the same
  factor, and campaign meter gains halve. Online = normal.
  Shared logic in `bot/offline_shield.py`, wired into bot
  tick battles and AI-agent war/campaign targeting.
- This replaces the old 6h full offline shield. Host step:
  redeploy/restart only, no `.sync`.

## 2027-01-02 — Pact discussion + AI leader memory

- `.pact discuss` / `.pact talk`: author-only button menu with
  your pact leader (war/peace/aid/counterattack/trade/message,
  free-text modal), text forms, confirm-before-execute, timeout
  disables. Bot leaders judge deterministically from
  ideology/tier personality + persisted relationship, grievances
  and promises made/kept/broken (memory moves the accept
  threshold; caps/normalisation on every write); optional LLM
  rephrase only (`PACT_DISCUSS_LLM=0` disables, 4s cap,
  deterministic fallback). Human leaders get Accept/Decline
  proposal buttons (channel + best-effort DM) or
  `.pact discuss accept|decline|cancel [id]`.
- Real effects only, existing machinery: alliance-war
  declare/peace, `.pact aid` transfers, transactional trade
  swaps. Counterattack plans assign members to fronts by
  strength, simulate each front with `bot.tactics.plan_offense`
  (win chance, expected losses, aid, now/after-recruit timing),
  and Accept executes justify/declare/aid plus the requester's
  real `.attack` — truce/ceasefire/ally/union/cooldown guards
  all rerun and each step is reported. Counter-propose adjusts
  intensity/target/aid and the leader re-evaluates.
- /app Diplomacy tab gains a Discussion section wired to
  `POST /api/app/discussion` (login + CSRF + same-origin + rate
  limit, same core): open, topic buttons, proposal
  accept/decline, counterattack plan view/accept/counter.
- New collections `pact_discussions` + `pact_leader_memory`
  (wiped by full reset). No new top-level command, so command
  counts are unchanged. Host step: redeploy/restart only, no
  `.sync` (`.pact` slash description updated; run `.sync` once
  if you want the new description text live).

## 2027-01-02 — App slick polish (no buttons over text)

- `/app`: close buttons moved into sticky panel headers (in
  flow, 40px); toast + login notice are layout banners that
  push the map down instead of covering the top bar/panels;
  zoom + legend share one reserved bottom bar panels never
  enter; top bar wraps (More menu no longer clipped by
  `overflow:hidden`, `.link` code box usable on tablet/mobile);
  panels scroll internally, opening one closes the others
  where they would stack (<=900px, Command Centre <=1228px);
  ticker truncates with Terms/Privacy in the same row;
  40px+ touch targets, focus-visible, safe-area, reduced
  motion, pinch-zoom re-enabled.
- Dashboard: `/map` nation panel scrolls internally with its
  close button in a sticky header (was over the flag, panel
  could clip off the map on phones); war overlay wraps;
  shared nav/index get focus rings, 40px targets and
  no-horizontal-scroll guards.
- Host step: redeploy/restart only, no `.sync`.

## 2026-12-31 — Whole /app optimization (load, polls, rendering)

- Load: province geometry (~160KB JSON / ~64KB gzip) and the
  command catalogue (~51KB) are no longer inlined into every
  `/app` HTML response (now ~16KB gzip). Geometry is
  `/api/map/geometry` (public, day cache + ETag), catalogue is
  lazy-loaded from `/api/app/commands` on first Command Centre
  open (5min cache + ETag).
- Polls: `/api/ownership?slim=1` + `/api/wars?slim=1` drop flag
  data-URIs/duplicated fields/alliance member lists, carry a
  content `version`, are 5s server-cached and ETag/304-aware.
  Client skips re-rendering unchanged polls and does not poll
  in background tabs.
- Rendering: canvas fills batched by owner colour (one fill per
  nation + one border stroke, was 296 fill+stroke/frame),
  viewport/label/marker culling, O(1) province/owner lookups,
  bbox-culled picking, rAF-coalesced pan/zoom/hover, debounced
  resize, pulse only with wars + visible tab. Command Centre
  DOM capped (60 rows + Show more), search debounced, no DOM
  work while closed.
- Host step: redeploy/restart only, no `.sync`.

## 2026-12-31 — Worker BACKEND_URL startup push (Render Error 1016 fix)

- Render auto-disables the tunnel, so no rotation ever pushed
  the `*.onrender.com` backend and workers.dev kept proxying
  to a dead trycloudflare hostname (Error 1016). Startup now
  pushes `RENDER_EXTERNAL_URL` (or configured `DASHBOARD_URL`)
  as `BACKEND_URL`, with retry/backoff.
- Missing `CF_API_TOKEN`/`CF_ACCOUNT_ID` now logs a clear
  warning naming the missing var(s) — they must be set on the
  Render service, not the old host. A workers.dev
  `DASHBOARD_URL` is refused as backend (self-proxy); Render
  URL wins.
- Host step: set CF vars on Render + redeploy/restart; log
  should show `BACKEND_URL updated -> https://….onrender.com`.
  No `.sync`.

## 2026-12-31 — Slash sync preserves Activity Entry Point (50240)

- Enabling Activities made Discord auto-create a type-4
  Entry Point ("launch") command; plain `tree.sync()` bulk
  overwrite omitted it and Discord rejected the whole sync
  (400/50240). Auto-sync and `.sync` now fetch existing global
  commands and re-include the Entry Point untouched.
- Redeploy/restart, then `.sync` once (or auto-sync on start).

## 2026-12-31 — App nav/diplomacy/economy + campaign 100% capture fix

- `/app` nav back to dashboard/map/wars/agents/logs/market/
  auctions/roadmap/updates; live defects fixed (zoom overlap,
  tooltip bleed, overflow, HUD label, false empty wars, score
  mismatch, flags, coastal anchors + legend, ocean deselect).
- Diplomacy + Economy tabs are action panels: ally/pact aid/
  send/trade/peace/ceasefire and gather/tax/bank/loans/
  dropship/corp/market forms run the real commands.
- Campaign at 100% always transfers the province
  (conquer_territory, unconditional retry); stuck 100%
  campaigns capture on next win, AI agents included.
- Redeploy/restart; no `.sync` needed.

## 2026-12-31 — App polish: closable windows, map + commands UI

- Every `/app` window/panel (nation, wars, command centre,
  toast, login notice) has an × close button; Esc closes the
  topmost; top-bar Nation/Wars/Commands toggles reopen them;
  clicking empty map closes the command centre.
- Map: labels when zoomed (owner, then province), hover
  highlight + clamped tooltip, pinch-to-zoom, pointer-cancel
  handling, ocean gradient/graticule, loading overlay and
  reconnect state instead of silent stale data.
- Command Centre: category chips, quick actions verified
  runnable + disabled when logged out/busy, tab quick-action
  buttons into economy/military/diplomacy/wars commands,
  argument text preserved, live polls no longer re-render a
  panel while the player is typing in it.
- Redeploy/restart; no `.sync` needed.

## 2026-12-31 — Advisor nerfed + passive hourly tax

- Advisor only advises: "make me rich" executes nothing, loop
  removed, one confirmed action max (≤1,000g, cooldowns), cannot
  tax/gather.
- Citizens pay passive tax every hour into treasury (`.tax`
  summary/settle, `.tax <0-30>` rate, 6h change cooldown, bots
  included, 24h catch-up cap, happiness drift at high rates).
- Redeploy/restart; no `.sync` needed.

## 2026-12-31 — Slash auto-sync 400 fixed (description limit)

- `/customize buildings` description was 101 chars; Discord
  rejects the whole sync (400 / 50035) for any description
  outside 1–100. Shortened it and added a guard in
  `bot/slash_commands.py`: every organize pass clamps command,
  group, parameter and choice descriptions to 100 chars.
- Test harness audits every slash description in the real tree.
- Redeploy/restart; auto-sync should pass (or `.sync` once).

## 2026-12-31 — Render: permanent URL, no quick tunnel

- On Render (`RENDER` / `RENDER_EXTERNAL_URL` / hostname /
  service id) the dashboard URL defaults to
  `RENDER_EXTERNAL_URL` and the Cloudflare tunnel is
  **auto-disabled** — no changing trycloudflare hostname
  breaking Activity URL mappings / OAuth redirects on every
  redeploy. Explicit `DASHBOARD_URL` still wins;
  `NATIONBOT_TUNNEL=force` is the only override back.
- Startup logs cleaned up: slash-group organizing is DEBUG
  per cog with **one** summary line (groups + subcommands),
  plus startup timing (dashboard launch, cog load, DB ping,
  total time to online).
- Redeploy/restart on Render, no `.sync`. Portal mappings /
  redirects should point at the permanent
  `https://<service>.onrender.com` host.

## 2026-12-31 — Activity 404 fixed + EVERYTHING in the app

- **Activity 404 root cause:** Discord loads Activities at
  `/?frame_id=...` and joins proxy paths onto the root-mapping
  target; `domain/app` produced `domain/app/` + `domain/app/api/...`
  404s, and `/` listed before `/sdk` shadowed the SDK mapping.
  Fix: Flask serves the app at `/?frame_id=...`, `/app/` +
  `/activity/` work, proxy-joined `/app/api/...` paths rewrite
  server-side, template URLs are `../`-relative, discordsays
  origin + SameSite=None;Partitioned cookies in the iframe, and
  the SDK token exchange now also establishes the web session.
  Portal: mappings longest-first (`/sdk`, `/api`, then `/` =
  bare domain, never `domain/app`) — `docs/OPERATION_DTA.md`.
- **⌨ Command Centre in `/app`:** search/category palette over
  all 277 commands, quick actions, per-command argument form,
  output log. 245 runnable (economy, companies/dropship,
  market/bank/loans, diplomacy/pacts, politics, research,
  military, industrial…); 32 admin/destructive/confirm/attachment
  commands stay Discord-only with reasons shown. Whitelist
  runner invokes real Discord callbacks (guards/costs/cooldowns
  shared), session + CSRF + rate limit, `web_command` audit.
- **Province campaign 92% stall fixed:** weak final-stage wins
  capped at 92% gained 0 forever. The cap now rises +2 per
  final-stage win (92→94→96→98→100), every win gains at least
  +2, and the result explains the fast-finish requirements
  (margin ≥1.12x or intensity 7+).
- Redeploy/restart, no `.sync`. Update portal URL mappings as
  above when the tunnel hostname rotates.

## 2026-12-31 — Attacking commands on the website

- **`/app` ⚔ Attack tab:** login (Discord OAuth or `.link`), click
  a foreign province/nation (bots included), pick domain
  land/sea/air/combined + formation + campaign strategy + intensity
  1-10. Preview is the exact Discord `.tactics` simulation (win
  chance, expected losses, costs, capture meter, blockers).
  **Justify → Declare → Launch** (two-step confirm), result
  toast/battle log, map refreshes.
- Server: `POST /api/app/attack/preview` + `/api/app/attack/action`,
  session-only (401), CSRF + same-origin (403), rate-limited,
  validated. Execution runs the real Discord callbacks
  (`bot/web_attack.py`) — truce/ceasefire, ally/union, range,
  campaign strategy gate, costs, fatigue and 5s cooldown shared
  with Discord, no bypass. Audit events `web_*`.
- Redeploy/restart, no `.sync`.

## 2026-12-31 — Operation D-T-A: Discord Activity HOI4 map

- **`/app`** (alias `/activity`): full-screen HOI4-style province
  map in the dashboard — click province, nation panel,
  Diplomacy/Economy/Military/Wars tabs, top resource bar + date,
  active fronts with momentum, live polling `/api/ownership` +
  `/api/wars`. Works as normal web page; inside Discord it loads
  the Embedded App SDK (only with `frame_id`), OAuth `identify`
  via env-gated `POST /api/activity/token`, selects your nation.
- Pen (app owner): enable Activities on the existing NationBot
  application, URL mappings `/` + `/api`, stable HTTPS domain
  (named tunnel/VPS — quick tunnel will break it), set
  `DISCORD_CLIENT_ID`/`DISCORD_CLIENT_SECRET`. Exact steps:
  `docs/OPERATION_DTA.md`.
- **Website-first login:** `/app` top bar gets **Login with
  Discord** (OAuth2 `identify`, CSRF state, signed httpOnly
  session, logout; redirect `{DASHBOARD_URL}/auth/discord/callback`
  must be registered in the portal — a rotated trycloudflare
  hostname breaks it until updated) and a **`.link`** fallback
  (alias `.weblogin`, `/info link`): bot DMs a one-time,
  10-minute, HMAC-stored code that logs you in on any current
  URL. User + nation shown, nation auto-selected. Set
  `FLASK_SECRET_KEY` so sessions survive redeploys.
- Redeploy/restart + `.sync` once (new `/info link`).

## 2026-12-31 — Dropshipping + niche companies, bots trade too

- **`.dropship`** (`/commerce dropship`): dashboard buttons/selects,
  **Source New Product** modal (name + pitch + optional source
  nation). LLM gatekeeper (GROQ/OPENROUTER/OPENAI env, JSON,
  clamped; deterministic fallback offline) rejects troll/illegal/
  non-physical with a **HELL NAH** roast; approves with hype 1-100,
  margin, trend 24-72h. Passive gold/hour, trend death = -90%,
  collect banks max 72h, store cap 300g/h.
- Store tiers Basic x1 -> Custom Domain x1.4 (2k) -> Viral Brand
  x2 (8k) -> Global Giant x3 (25k); slots 1->10; logistics Sea
  x1/12% refunds -> Air x1.25/6% -> Warehouse x1.5/3% -> Drone
  x2/0%; marketing campaigns; **Find Sponsor** AI influencer
  deals with controversy/viral-boom rolls.
- **`.corp`** (`/info corp`): **one company per niche** (tech,
  fashion, food, military, luxury, home, fitness, beauty, toys,
  pets, auto, health), LLC 1k / Corp 5k in any nation, corporate
  tax + import tariffs fund host treasury, factories (8k, B2B
  4g/h, cheaper sourcing), staff CMO/COO/Logistics/CFO, **IPO**
  onto existing company_listings market (`.corp buy/sell`),
  nation leaders set `.corp policy tax/tariff`, **trade wars**
  (+25% tariff), sabotage ddos/steal/smear with caught fines.
- **Bots participate:** due bots set tax/tariffs, register niche
  companies, dropship, collect, sign sponsors, build factories,
  IPO, declare trade wars and sabotage rivals.
- **Bots buffed again (round 3, HARD esp.):** recruit
  10/70/240 per 10m, caps 600/5,000/24,000, starts
  50/1,000/5,000, tech 1/4/7, income 220/850/3,400, action
  intervals faster (HARD 90-210s), paid mobilization
  60/260/800, catch-up 30%/80%/135% of strongest human
  (ceilings 2,500/12,000/30,000, multiplier to x8.5 HARD),
  adaptation scale HARD x2.6, home defence +12/+25/+42%,
  bot offensive +3/+8/+15%. AI agents: recruit caps up
  (lock-in 800 soldiers/10m), war/human-war cooldowns 6h->4h,
  appetites up. Bot commerce: lower gold thresholds, higher
  company/sponsor/IPO/factory/trade-war/sabotage chances,
  HARD tariffs to 50%. Caps/perf guards unchanged (due-bot
  cap still 3/wake-up).
- Redeploy/restart + `.sync` once (new slash subcommands).

## 2026-12-31 — Pact leader seizure, .pact aid, more tactics

- **Kill a pact leader, steal his place:** capital-fall kill of
  a pact leader (human or bot) makes the killer leader of that
  pact, announced; killer leaves their old pact first.
- **Send aid:** `.pact aid <pact|nation> <gold> [soldiers]`
  (pact name = its leader), `.pact aid` alone = button menu.
- **Tactics:** 7 new formations (shock/infiltration/guerrilla
  war/wolfpack/minefield/carpet/interdiction), battle-tactic
  select (frontal/flank/siege/blitz/guerrilla/naval/air, text
  `battle=flank`), intensity levels 1-10 all selectable.
- Redeploy/restart; no `.sync` needed (no new top-level command).

## 2026-12-31 — Stronger army wins, bots buffed again, AI agents every 2 min hunt humans

- **Cause:** pure battle rolls were already deterministic at
  1.5x strength, but stacked modifiers (tactic counter x
  terrain x trait x capital x island x ideology x fatigue x
  morale, worst-case swing ~3.7x) plus underdog +40% and a
  15% x1.5 "spirit" proc flipped clearly stronger armies;
  ground tech was fetched and then ignored in `.attack`
  strength; tactic variance means were off-centre (guerrilla
  averaged x1.075 and won ~66% at equal strength, siege x1.025).
- **Battle resolution:** rolls narrowed and centred (frontal/
  defender U(0.85,1.15) was U(0.8,1.2); blitz U(0.70,1.34)
  was U(0.65,1.45), still the gamble), counter matrix softened
  (max x1.20 / min x0.80), total modifier stack capped
  (attacker x0.85–1.30, defender x0.80–1.45, worst swing
  1.71x), underdog bonus capped +10% with **no spirit proc**,
  ideology rolls softened (fascism +5%, destruction +8%/-5%,
  pacifist -8%), fatigue -3%/attack to -15% (was -25%), morale
  floor x0.85 (was x0.70), capital defence +20% (was +25%).
  **Ground tech now matters:** +15%/level (tech 6 = x1.75).
  Exact odds: equal ~50%, 1.1x ~77%, 1.25x ~97%, 1.5x/2x
  ~100% frontal; weaker upsets still happen (0.9x ~21%,
  0.75x blitz ~8%). `.tactics` sim and `.bots` conquer odds
  share the exact `battle_tactics` constants/helpers with
  resolution (incl. bot home defence, morale, ideology), so
  they cannot drift. Naval/air/task-force rolls narrowed too.
- **Bots buffed again (HARD esp.):** recruit 8/50/170 per 10m,
  caps 450/3,500/18,000 (+90/province), starts 35/750/3,500,
  HARD tech 6, income up, action intervals faster (HARD
  150–300s), paid mobilization 40/180/550, catch-up targets
  20%/60%/115% of strongest human (ceilings
  1,800/9,000/22,000, recruit multiplier to x7 HARD),
  adaptation scale up (HARD x2.0), ally aid bigger, and tier
  **home defence** in every battle surface (EASY +8%,
  MEDIUM +18%, HARD +32%). MEDIUM/HARD bots also declare on
  neighbouring humans far more readily (HARD near parity).
  5k tech-1 no longer cooks HARD; 5k at matching tech does.
- **AI agents:** tick every **2 minutes** by default
  (`AI_AGENTS_INTERVAL_MINUTES` overrides; dashboard/.aiagents
  show it; per-tick recruit caps scaled so hourly recruiting
  is unchanged). Agents now **attack human nations** directly:
  candidate actions justify -> declare -> campaign against
  reachable online humans (aggressive near parity, economic/
  diplomatic only clear wins), respecting truces, alliances,
  puppets and the 6h offline shield, with a 6h per-agent
  declare cooldown and a ping on declaration.
- Redeploy/restart to go live; no `.sync` needed (one new
  `.help` entry only).
## 2026-12-31 — Live war fixed: no predetermined winner, both sides can win

- **Cause (measured):** ongoing wars animated a *projected*
  winner — decisive sweep across the loser's land, loser army
  collapsing to 10%, "X WINS?" end card — so every live video
  ended the same way regardless of the real battles. The page
  also never swapped the video when forces/provinces changed or
  a battle landed in `battles_log` without changing points:
  `preview_version` was only `battles-points-campaign-sum`
  (stayed `3-30-45-50` after soldiers 4,500→20,000 in repro),
  civ/territory snapshots were up to 120s stale, and a slow
  older GIF load could overwrite a newer one. The GIF itself
  was not black (95% non-black map frames, 60 distinct frames)
  but took 8.5–10s / 2.9MB to render per version.
- **Live animation:** ongoing wars have no winner and no sweep/
  capitulation/collapse. Front momentum follows the real
  `battles_log` in both directions (decaying, captures push
  harder, unknown attackers ignored), troop counts end at the
  current armies, and the card reads **WAR ONGOING** with both
  win chances. Finished wars keep victory/peace endings.
- **Win chances:** both sides, always summing to 100 and never
  0/100 while live, from score + forces (soldiers/ships/planes)
  + provinces; shown changing in the GIF footer/bar, on the war
  page (new chance bar), in `/api/wars/<id>` (`win_chances`),
  `.livewar` embed and `.warpreview` caption.
- **Freshness:** `preview_version` is now a content hash of
  battles_log, score, forces, provinces, participants and
  campaigns; civ/territory stale cap 120s→15s for wars; page
  polls every 5s and swaps the GIF on version change even while
  paused, with stale-load guard + retry; versioned GIF/poster
  URLs are immutable-cached, stale URLs `no-cache`. Removing
  the live sweep cut web GIF render to ~4.6–5.6s and the
  translucent live card is 73% non-black (was 37–42%).
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — Bots fight back: growth, fleets, adaptation, 3h truce, puppet civil wars

- **Cause:** a 5k–10k soldier player cooked every bot (caps
  140/900/5,000, recruit 3/15/50 per 10m, gold hoarded, no
  planes/tech progression); peace truce was 48h; puppet unrest
  showed 190–283%.
- **Growth:** recruit 6/35/110 per 10m, caps 350/2,500/12,000,
  starts 35/600/2,500, income up. Catch-up garrison vs strongest
  human (EASY 15% / MEDIUM 45% / HARD 95%, ceilings
  1,200/6,000/14,000) + paid mobilization from hoarded gold.
  Vs 10k player HARD targets 9,500 and reaches it in simulation;
  alliance targets sum past the player. Ally aid reinforces
  outnumbered bot defenders.
- **Tech/ships/planes:** bots buy branch+general tech, typed
  ships (coastal only) and planes (fighters→attackers→bombers),
  tier caps, resource-gated; shown in `.bots`/`.scout`, used in
  tactics/battles. AI agents lock in on recruit when outnumbered
  (500/tick) and prioritize build when behind.
- **Adaptation:** soldier spam→recruit/defense, ships→counter-navy,
  planes→fighters/AA, tech gap→research+spies, repeated
  tactic→counter stance. Visible in `.scout` 🧠 Adapting.
- **Truce:** exactly **3h** for every peace (was 48h/24h);
  existing truces capped to 3h remaining / created+3h on load;
  remaining time shown as hours/mins.
- **Unrest:** stored/displayed puppet+rebel unrest capped 100%.
- **Puppet civil wars:** bot puppets auto-rise vs puppeteer at
  unrest ≥70 (or tribute shortfall ≥50), player puppets via
  `.independence`; rebel volunteers, win +30 = freedom +
  reparations, crushed -30 = cooldown.
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — `.pact sneak`: no attempt cooldown

- Removed the 6h per-member attempt cooldown on `.pact sneak`.
  Retry immediately after being caught — but suspicion still
  stacks (+1 per catch, −7% success odds per stack, cap 5), so
  spamming gets riskier fast. All other guards unchanged
  (suicidal cap, human-led pacts blocked, already-at-war).
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — `.pact sneak`: sway a bot pact leader

- **Cause:** bot leader declines a member's alliance-war request
  (12h war cooldown — e.g. 39,942s left — or too-strong
  appetite) and there was no recourse but waiting.
- **Fix:** `.pact sneak <rival pact>` (alias `.pact cleaner`) —
  pose as the palace cleaner and slip something in the bot
  leader's drink. Confirm embed shows odds first: **70% base**
  success, HARD leader −10%, your spies/tech vs theirs shift
  it, clamped 35–90%. Success overrides cooldown/appetite and
  declares with call-to-arms; hard suicidal cap (>2.5×) still
  holds. Caught = −250 gold, −8 happiness, leader relation
  −15, suspicion +1 (−7% per stack next time). ~~One attempt
  per member per 6h~~ (removed same day, see above).
  Human-led pacts blocked.
- Redeploy/restart to go live; no `.sync` needed (same `.pact`
  hybrid, new action).

## 2026-12-30 — Bot-led pact members can request alliance war

- **Cause:** `.pact war <pact>` was leader-only, so a human in
  a bot-led pact (e.g. NATO under British Empire) was told to
  "ask" a bot that can never run the command.
- **Fix:** bot leader judges a member's request instantly —
  pact strength ratio vs ideology-scaled appetite, hostile
  ideology/grievance bonus, hard suicidal cap (>2.5×), 12h
  war cooldown, 10-minute request anti-spam. Approved wars
  declare immediately with call-to-arms; declines show the
  numbers in-channel. Human-led pacts stay leader-only.
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — `.tactics` against bot nations

- **Cause:** the no-target rival picker sliced rivals to
  Discord's 25-option select cap, so with 36 bot nations most
  bots were unreachable in the menu; slash `/tactics` also had
  no nation autocomplete.
- **Fix:** picker paginates (Prev/Next) with All/Bots/Humans
  filters, bots listed first with 🤖 tier + ideology; every
  nation reachable. `/tactics` target autocompletes nation
  names (bots included); `.tactics <bot name> [options]` text
  form verified by tests. Tactics embed shows bot tier +
  ideology; simulation/launch vs bots use existing guards.
- Redeploy/restart + one `.sync` (slash autocomplete) to go
  live.

## 2026-12-30 — `.bots` embed overflow fix

- **Cause:** 36 bots with ideology lines made one embed
  description ~4,500 chars, over Discord's 4,096 limit, so
  `.bots` was rejected outright.
- **Fix:** `.bots` (and `.era`) split into multiple embeds by
  construction (description budget, title/footer/total caps),
  safe at the 48-bot cap with long names; regression test
  asserts every Discord limit and that no bot is dropped.
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — Bot ideologies, 36 countries, alliance-heavy world

- **Bot ideologies:** every bot country spawns/respawns with one
  of the 12 human ideologies (weighted by name/tier — Soviet →
  communism, Emirate → theocracy…), persisted on the civ doc,
  shown in `.bots`, `.scout`, map/dashboard and AI agents.
  Existing live bots are backfilled on the next tick. Ideology
  drives income/recruit/expansion/aggression/ally-acceptance
  (pacifists barely fight, destruction/fascist bots hunt wars,
  capitalists earn) plus existing combat/economy modifiers, and
  AI-agent persona scoring.
- **More countries:** default bot count 20 → **36** (cap 48,
  `.bots count <0-48>` or `BOT_COUNTRY_COUNT` env), extra named
  countries + generated fallbacks in every era, homes reserved
  during seeding so empires don't swallow them; 292 provinces
  still leave starter land free.
- **Bot alliances much more common:** unaffiliated bots
  proactively join ideology-aligned pacts or form new ideology
  pacts (Iron Pact, Crimson Concord, Peace League…) — up to
  3/tick, hostile ideology pairs blocked.
- **Bot alliance wars much more common:** bot pact leaders
  declare proactively (ideology-scaled chance, 12h per-pact
  cooldown, ratio guard ≤1.8× appetite, max 1/tick, human
  members called to arms); AI-agent war cooldown 24h → 6h,
  appetite/bias raised, suicidal gate unchanged.
- No monthly/auto season reset — Pen's manual `.season`
  start/end remains the only season reset.
- Redeploy/restart to go live; no `.sync` needed.

## 2026-12-30 — Respawn name loop fix ("Reborn Reborn Reborn…")

- **Cause:** when era respawn names ran out, the fallback appended
  " Reborn" to the bot's current name, so every wipe stacked
  another one ("Kingdom of Bohemia Reborn 2 Reborn Reborn…").
- **Fix:** respawn names strip the whole existing Reborn chain
  first — one "Reborn" maximum, collision number at the end
  ("X Reborn 2"), 64-char cap. Bloated names already stored live
  normalize in place on the next bot tick. Redeploy/restart to
  go live; no `.sync` needed.

## 2026-12-30 — War livestream black-screen fix

- **Cause:** `/wars/<id>/live` used the full Discord war-preview
  GIF (360 frames, ~12MB, ~30s render) as the player image, on a
  black stage with no loading state — through the tunnel it read
  as a black screen with no map.
- **Fix:** static war-map poster (`/api/wars/<id>/preview.jpg`)
  paints first, lightweight web GIF (60 frames, 420px, ~2.5MB)
  swaps in when loaded, visible loading/error state instead of
  black. Discord `.warpreview` unchanged. Redeploy/restart to
  go live; no `.sync` needed (no new commands).

## 2026-12-29/30 — Living economy, loans/bank, tech branches, fleets, seasons (Pen-123)

Nine commits on top of the war-livestream/roadmap build
(`9797b6b`…`2d57f05`); in-game `.updates` already carries these,
this entry mirrors them for contributors. Alliance wars, AI
agents (13:00–01:00 GST), live war/livestream, tactics/province
campaigns, power rescale and tunnel fixes are unchanged.

- **Living economy (`9797b6b`, buttons `a41374d`, patch
  `c5de284`):** `.market` is now a stock exchange (commodity +
  company shares, chart PNG, IPO/dividends; old listings/`.invest`
  removed, escrow refunded). `.printgold` + `.inflation`,
  `.forge` counterfeits (45% cost, 30% detection, 1h cooldown,
  fraud debt; print cap 2,000/6h), `.appraiser`/`.appraise`,
  `.frontcompany` spy fronts, `.timelapse`, `.buildings` capital
  buildings, `.worldevents` living world. Embed buttons across
  market/print/forge/appraiser/fronts, buildings, focus,
  congress and rebels.
- **Loans + Nationsbank (`ef716f4`, `cec2783`, patch
  `250106a`):** `.loan offer/un/repay`, `.loans` ledger + credit
  score; UN loans up to 500k/3 days, default/garnish/sanctions,
  debt betrayal. One active UN loan, bank garnish, net-wealth
  card tiers, size-scaled credit. `.bank` deposit/withdraw with
  interest and credit cards Normal→Black (gold-back cashback,
  `.bank spend/pay`). `.advisor rich|expand|defend|happy` and
  `.advisor loop on/off/log` — an allowlisted agent that acts
  for your nation every ~10 min.
- **Loop round 1 (`61edd75`):** `.research` branching tech tree
  (military/economy/naval/air/industry, tiers 1–4, exclusive
  tier-4 doctrines, live battle/income effects, bots research),
  `.refugees` accept/reject flows with workforce bonus,
  `.crisis` era events with 3 choices and market shocks.
- **Loop rounds 2+3 (`8b8d55d`):** `.fleet`/`.squadron` moving
  task forces (deploy/move/blockade/bombard/intercept/patrol,
  upkeep, map chips, bots use them), `.spectate` live war
  following, big `.season info/start/end/archive` with soft
  reset (bank/card/score/titles kept), `.language` en/ar/ur/es
  picker, mobile-friendly dashboard.
- **Loop round 4 (`2d57f05`):** economy exploit/balance audit —
  market slippage, card-supply credit premium, size-scaled
  once/day credit gains, advisor tax cap, inflation cutting
  income, forgery-fine garnish/block, crisis shock cap ±10%,
  fleet/squadron return fire.
- Host: redeploy/restart + `.sync` once for the new slash
  commands. Test: `.market`, `.loan un 1000`, `.bank`,
  `.research`, `.fleet zones`, `.spectate`, `.season info`,
  `.language`, `.updates`.

## 2026-12-29 — War livestream player + roadmap page

- **Watch war like a video/livestream:** `/wars/<id>/live` (also
  embedded on `/wars/<id>`) is a player whose picture is the
  existing **war-preview renderer** (`bot/war_preview.py`, same
  as `.warpreview`: Pillow map animation, real shared-border
  frontline, flag unit markers gliding, troop numbers ticking,
  date counter, 30fps 12s loop) served at
  `/api/wars/<id>/preview.gif`, cached by data hash and refreshed
  when battles/score/meters change. Canvas/DOM overlay adds LIVE
  badge, score, ticker and capture meters; controls: play/pause
  (freeze-frame), replay scrubber over frames built from real
  campaign history (labelled simulated front when no offensives
  recorded), speed 0.5–4×, Go live. `.livewar` gains a
  **Watch livestream** website button when a public URL exists.
- **Roadmap on the website:** `/roadmap` + `/api/roadmap`, nav
  link, Done / In progress / Next / Later with status badges and
  progress bars. Single source `bot/roadmap.py`, mirrored in
  `docs/ROADMAP.md`, summarised in-game by new `.roadmap`
  (slash `/info roadmap`).
- **Quick-tunnel DNS delay:** a fresh trycloudflare hostname can
  take ~10 minutes to resolve publicly. The announce log and
  README now say so; don't restart repeatedly (new URL resets
  propagation), the bot keeps the same tunnel.
- Host: redeploy/restart + `.sync` once for `/info roadmap`.
  Test: open `/roadmap`, `.roadmap`, `.livewar` → Watch
  livestream, scrub/pause/speed, wait for a battle and watch
  the GIF refresh.

## 2026-12-29 — Quick tunnel registration gating + http2-first

- **Root cause of "website does not load":** cloudflared
  printed a `*.trycloudflare.com` URL and the bot announced it
  live, but the tunnel never registered with the Cloudflare
  edge (QUIC/UDP egress blocked on the Pterodactyl host), so
  the hostname never got public DNS — it resolved for nobody,
  while local `/health` was 200. cloudflared's own error lines
  were swallowed, so the log showed nothing.
- **Fix:** a printed URL is only *pending* ("waiting for
  registration, NOT live yet"); the URL is stored/announced
  only after a `Registered tunnel connection` line. No
  registration within 60s
  (`NATIONBOT_TUNNEL_REGISTER_TIMEOUT`) kills cloudflared and
  retries with the other protocol. Default order is now
  **http2 (TCP) first, then quic**;
  `NATIONBOT_TUNNEL_PROTOCOL=auto|http2|quic` overrides.
  Relevant cloudflared output (registered/ERR/failed/
  retrying/protocol/edge/…) is logged redacted and capped at
  40 lines per run. DNS self-probe failure is inconclusive
  only for a *registered* tunnel; DNS + never registered
  counts as a real failure. No alternative tunnel provider
  added (none is account-free and trustworthy); if both
  protocols fail, the log points at the named-tunnel setup
  (`CLOUDFLARE_TUNNEL_TOKEN` + `DASHBOARD_URL`, README
  "Stable dashboard link").
- Host: redeploy/restart only; no `.sync` needed. Verify in
  log: `cloudflared:` lines, then
  `🌐 Dashboard tunnel live: … (protocol=http2)`.

## 2026-12-29 — Tunnel DNS inconclusive, `.updates` embed fix, heartbeat

- **Cloudflare tunnel: DNS failure from inside the host no
  longer kills cloudflared.** Live log showed local `/health`
  200 while the public probe failed with `Name or service not
  known` — the container resolver cannot resolve
  `*.trycloudflare.com` even though public users can. That is
  inconclusive, not tunnel death: DNS failures (`gaierror` and
  friends) now log once per URL at info level and never count
  toward the 3-strike kill (and don't reset banked real
  failures). HTTP 502/503/504, timeouts and refused connections
  still count, local-dashboard-down still never kills, and a
  cloudflared process exit still respawns via the supervisor.
  (`cloudflared --metrics /ready` would bypass DNS entirely but
  needs a free local port plumbed through supervisor+monitor;
  not done — DNS-inconclusive is the robust minimum, tradeoff:
  a hung tunnel on a DNS-broken host won't be auto-killed.)
- **`.updates` crash fixed** (`Embed size exceeds maximum size
  of 6000`): the Latest page had grown to 25 fields / ~13.6k
  chars. `build_embeds()` now splits any logical page into
  continuation embeds within Discord limits (≤5,500 chars total
  incl. footer, ≤25 fields, ≤1,024/field, ≤256 name/title),
  dropping no content. Future changelog entries can't re-break
  it by growing.
- **Second-instance warning no longer false-fires on restart.**
  The previous process's heartbeat is <120s old after a quick
  restart and used to warn `SECOND BOT INSTANCE` immediately.
  First sighting is now an info log with heartbeat age
  ("likely the process before this restart"); it is confirmed
  (warning + admin flag) only if that instance overwrites our
  stamp on a later beat — a dead predecessor cannot.
- Host: redeploy/restart only; no `.sync` needed.

## 2026-12-29 — Tunnel health probe fix + faster `.aiagents`

- **Tunnel health checks no longer probe `/map`.** The monitor
  was GETting the heavy, DB-backed map page every minute and
  killing cloudflared after 3 failures — a slow page or a quota
  500 looked exactly like a dead tunnel, so a healthy tunnel got
  respawned (new public URL) every few minutes. It now probes
  the lightweight `/health` JSON (no DB query; falls back to `/`
  only if `/health` 404s), logs the actual failure reason
  (`HTTP 502`, `TimeoutError: …`) instead of a bare count, and
  cross-checks `http://127.0.0.1:<port>/health`: if the local
  dashboard is down it logs that and does **not** kill
  cloudflared (respawn cannot fix a down dashboard). It only
  kills after 3 public failures while localhost is healthy.
- **`.aiagents` is cheaper** (was 7 DB trips / ~1.2s live):
  agents + `_meta` load in one stream, ally-count scans only run
  when a promotion needs persona assignment, status is cached
  15s (`AI_AGENTS_STATUS_TTL`, invalidated by every tick, menu
  Refresh bypasses), and picking an agent in the menu no longer
  refetches. Steady state: civs (usually cache hit) + agents
  stream + log doc; repeat opens inside the TTL pay zero trips.
  `ai_agents` / `ai_agent_log` / `alliance_wars` joined the DB
  prewarm known-collections list.
- Host: redeploy/restart to pick this up; no `.sync` needed
  (no command changes). Watch the log: health failures now say
  why, and a down dashboard says so instead of churning the URL.

## 2026-12-28 — Alliance wars call-to-arms, AI agents, live war viewing, wars + logs on the website

### Alliance wars: call-to-arms

- **`.pact war <pact>`** (pact leader, justify against their leader
  first as usual) now sends a **call-to-arms** to every member of
  both pacts: members are auto-joined as co-belligerents where the
  coalition reachability rules allow, and anyone who cannot join is
  told the exact command that fixes it (border, port or navy) —
  nobody is silently dropped.
- The shared alliance score bar sums every member's war-score points
  on the principal war; **`.pact peace`** prices coalition peace
  (white peace when even, tribute from the losing side) from it.

- Alliance wars are no longer player-only: **bot pact leaders can
  trigger them too**, declaring pact-vs-pact wars on their own
  initiative, with the same call-to-arms pulling every member in.

### AI agents run the top bots

- **Three AI agents** now personally run the **top three bot
  nations**, each with its own persona and play style, instead of
  the scripted bot tick. They take real actions — diplomacy,
  economy, war — on a **10-minute** cycle.
- If an agent's nation **dies**, the agent is retired and a
  **replacement agent** takes over another top bot nation, so
  there are always three agent-run empires on the map.
- Agents keep office hours to save tokens: **awake 13:00-01:00
  GST** (Asia/Dubai), asleep **01:00-13:00 GST**. While they
  sleep their nations idle safely; the scripted bots keep ticking.
- Watch them at **[/agents](/agents)**: persona, power, last
  actions, awake/sleeping status with the GST clock, and the
  next tick estimate. Filter by individual agent
  (`/agents?agent=<id|name>`, tabs or the dropdown) to see that
  agent's **thinking**, **optimal plan** (ranked steps with
  payoff/risk), current **goal** and progress, **threat
  assessment**, chosen action and why, next intended moves, its
  wars and its own action log. Their actions also appear in
  [/logs](/logs) (filter type `ai_agent`). JSON: `/api/agents`
  (same `?agent=` filter; unknown agent = 404 + available list).

### Live action war viewing

- **`.livewar`** in Discord follows a war as it happens: sides,
  shared score bar, latest battles and province capture meters,
  refreshing as new battles land.
- On the website, every war gets a **live view page** at
  `/wars/<war_id>`: participants and sides, the shared score bar,
  the battle-log timeline (including alliance-war log entries),
  province capture meters, and an economy/headline ticker. The page
  polls the JSON API every 10 seconds and updates in place — no
  refresh needed — and links through to the [world map](/map).
  Ended wars keep the same page as a final record with a summary.

### Wars and logs on the website

- **[/wars](/wars)** lists active and past wars plus a dedicated
  alliance-wars section, with server-side filters: status
  (ongoing/ended/all), alliance-only, and text search across
  nations, pacts and war names. JSON: `/api/wars` (same filters)
  and `/api/wars/<war_id>` for the live view.
- **[/logs](/logs)** merges battle logs, alliance-war log entries
  and world events into one newest-first timeline, filterable by
  type, war and search text. JSON: `/api/logs`.
- **[/updates](/updates)** renders this file, so contributors only
  ever edit `docs/UPDATE_LOG.md`.
- The dashboard stays strictly read-only (GET only); all fighting,
  joining and peace-making still happens in Discord.

### Power rescale: a town is ~70k

- Power scores were rescaled (×35) so numbers read like real
  strength: a single town sits around **70,000 power**, and ranks
  were re-thresholded to match. Nothing about relative strength
  changed — the same nation beats the same nation.
- The website displays `power_score` exactly as the game computes
  it (commas only) and takes the rank from the game's own rank
  function, so future rescales need no website change.

### Economy and war theatre

- War pages surface the theatre around a fight: each side's power,
  treasury gold and soldiers in the ticker, headline events for the
  belligerents, and the province campaigns grinding toward capture
  (25/50/75/100% meter) — the economic cost of a war is visible
  while it is being fought, not just in the peace terms.

### How to test

- Discord: `.pact war <pact>` as a pact leader (justify first),
  check every member gets the call-to-arms or a fix-it command;
  `.livewar` during the war; `.pact peace` to settle.
- Website: open `/wars`, filter ongoing + alliance-only, search a
  pact name; open a live war and watch the score bar and battle
  log update within 10 seconds of a `.attack` in Discord; check
  `/logs?type=battle`, `/logs?war=<war_id>` and `/updates`.
- Numbers: `.status` / `.card` show the rescaled power (town
  ~70k) and the same number appears on `/wars` and the war page.
- Agents: open `/agents` during awake hours (13:00–01:00 GST),
  confirm three current agents with personas and fresh actions
  every ~10 minutes; between 01:00 and 13:00 GST the page should
  show them sleeping with the next tick at 13:00 GST. Filter to
  one agent (tab, dropdown or `?agent=<name>`) and check its
  thinking, ranked plan, goal progress, threats, chosen action,
  next moves, wars and filtered log; an unknown `?agent=` 404s
  with the available agents. Kill an agent's nation and check a
  replacement agent appears.

### Going live

- **Pushed is not live.** The host needs a **redeploy + restart**,
  then run **`.sync` once** so the new slash commands (including
  `.livewar`) register. Until then the live bot still runs the old
  code and the new commands will appear missing.
