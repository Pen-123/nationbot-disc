# NationBot Roadmap

Single source of truth: `bot/roadmap.py` — rendered on the website
at [/roadmap](/roadmap) and summarised in-game by `.roadmap`.
Mirror changes here for contributors reading the repo.

## ✅ Done

- **Auto-attack + soldier market + faster bot wars** —
  `.autoattack` capped repeats of the real `.attack`;
  `.attack <province>` targeting; finite soldier market
  (+4,000/hour, bots/AI agents buy from the same pool); spoils
  capped at 2,500g; bot wars ~2x faster with defender
  counter-attacks; bots trade commodities + company shares.

- **Last territory bot-proof + offline defence** — bots can
  never take a player's final province; multi-territory
  offline defence scales ×1.30–×1.80, campaign gains halved.

- **Leader reply visible + /leaders page** — quoted
  "leader says" reply on every discussion result; /leaders
  lists pact leaders with personality/memory/log + talk form.

- **Pact discussion + AI leader memory** — `.pact discuss` /
  `.pact talk` menu (war/peace/aid/counterattack/trade/message)
  plus the /app Diplomacy Discussion panel; bot leaders judge
  from ideology/personality and persisted relationship,
  grievances and promises kept/broken, human leaders get
  Accept/Decline proposals, counterattack plans come from the
  real tactics simulation and execute through the normal guards.

- **Dropshipping + niche companies** — `.dropship` AI-gated products/sponsors; `.corp` one company per niche, factories/staff/IPO/tax/tariffs/trade wars/sabotage; bots participate.

- Alliance wars + call to arms (bots trigger them; Join / Send aid /
  Stay neutral buttons)
- 3 AI agents from top bot nations (thinking/plans/goals published,
  awake 13:00–01:00 GST, replaced on death)
- Province campaigns (direct strategy, 25/50/75/100% meter, story
  renders, war film)
- Tactics button menu + land/sea/air/combined formations
- Power scores rescaled big (Town ~52k–105k, Superpower 1.75M+)
- Website wars / logs / agents / updates with live polling
- War preview GIF (`.warpreview`, Pillow, real-border frontline)
- Living economy + loans/bank (Pen): `.market` stock exchange,
  print/forge/appraiser, front companies, timelapse, capital
  buildings; `.loan`/`.bank` credit cards, `.advisor` agent loop
- Tech branches, refugees, era crises (Pen): `.research`,
  `.refugees`, `.crisis`
- Fleets, squadrons, spectator, seasons (Pen): moving
  `.fleet`/`.squadron`, `.spectate`, big `.season` soft resets,
  `.language`, mobile dashboard
- Bot ideologies + 36 bot countries + proactive ideology pacts /
  frequent bot alliance wars
- `.ping` diagnostics + slash-command guardrail

## 🔨 In progress

- War livestream viewing on the website (war-preview GIF refreshed
  on new battles + live overlay + replay scrubber)
- Stable website link (named Cloudflare tunnel; quick-tunnel DNS
  can take ~10 minutes to propagate — don't restart repeatedly,
  a new URL resets propagation)
- Roadmap page (this doc + `/roadmap` + `.roadmap`)

## ⏭️ Next

- Named tunnel live on host (`CLOUDFLARE_TUNNEL_TOKEN` +
  `DASHBOARD_URL`)
- War film playable on the website war page
- Economy theatre reacting live to wars/agents

## 🔭 Later

- True frame streaming instead of GIF refresh
- Spectator predictions on live wars
- Season world wars with agent-led blocs
