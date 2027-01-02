"""Single source of truth for the NationBot roadmap.

Rendered on the website at /roadmap (web/dashboard.py), summarised
in-game by .roadmap, and mirrored for contributors in
docs/ROADMAP.md. Edit ROADMAP here first, then mirror the doc.

status: done | in_progress | next | later
progress: 0-100 (honest estimate, shown as a bar)
"""

ROADMAP = [
    {"id": "done", "title": "✅ Done", "items": [
        {"title": "Auto-attack + soldier market + faster bot wars",
         "detail": ".autoattack capped repeats of real .attack; "
                   ".attack <province> targeting; finite soldier "
                   "market (+4,000/h, bots/agents buy too); spoils "
                   "capped 2,500g; bot wars ~2x faster with "
                   "counter-attacks; bots trade market + shares.",
         "status": "done", "progress": 100},
        {"title": "Last territory bot-proof + offline defence",
         "detail": "Bots can never take a player's final "
                   "province (no AI wipe, meter cap 92%); "
                   "multi-territory offline defence scales "
                   "x1.30-x1.80, losses/loot shrink, campaign "
                   "gains halved.",
         "status": "done", "progress": 100},
        {"title": "Leader reply visible + /leaders page",
         "detail": "Discord/app results open with a quoted "
                   "'leader says' reply (embed + content); "
                   "/leaders + /api/leaders list every pact "
                   "leader with personality, memory, discussion "
                   "log and a logged-in talk form.",
         "status": "done", "progress": 100},
        {"title": "Pact discussion + AI leader memory",
         "detail": ".pact discuss/.pact talk menu (war/peace/aid/"
                   "counterattack/trade/message) + /app Diplomacy "
                   "panel; bot leaders judge from ideology + "
                   "relationship/grievance/promise memory, human "
                   "leaders get Accept/Decline proposals, "
                   "counterattack plans use the real tactics sim.",
         "status": "done", "progress": 100},
        {"title": "Dropshipping + niche companies",
         "detail": ".dropship AI-gated products/sponsors/store "
                   "upgrades; .corp one company per niche, "
                   "factories/staff/IPO/tax/tariffs/trade wars/"
                   "sabotage; bots participate.",
         "status": "done", "progress": 100},
        {"title": "Alliance wars + call to arms",
         "detail": "Pact-vs-pact wars, bots can trigger them, human "
                   "allies get THE GREAT X–Y WAR NEEDS YOU with "
                   "Join / Send aid / Stay neutral buttons.",
         "status": "done", "progress": 100},
        {"title": "3 AI agents (top bot nations)",
         "detail": "Personas, published thinking/optimal plans/goals, "
                   "one action per 2 min, hunts human nations, awake 13:00–01:00 GST, "
                   "replaced on death. .aiagents + /agents filter.",
         "status": "done", "progress": 100},
        {"title": "Province campaigns",
         "detail": "Direct strategy per province or it won't work, "
                   "25/50/75/100% capture meter, much harder capture, "
                   "story stage renders, war film at the end.",
         "status": "done", "progress": 100},
        {"title": "Tactics button menu + formations",
         "detail": ".tactics menu: land/sea/air/combined formations "
                   "with real win%/loss simulation vs AI pick.",
         "status": "done", "progress": 100},
        {"title": "Power scores rescaled big",
         "detail": "Town ~52k–105k power, Superpower 1.75M–3.5M, "
                   "bot + dashboard consistent.",
         "status": "done", "progress": 100},
        {"title": "Website wars, logs, agents, updates",
         "detail": "/wars, /logs, /agents, /updates on the dashboard "
                   "tunnel, live polling.",
         "status": "done", "progress": 100},
        {"title": "War preview GIF (.warpreview)",
         "detail": "Pillow map animation: real shared-border "
                   "frontline, flag unit markers gliding, troop "
                   "numbers ticking, date counter, 30fps 12s loop.",
         "status": "done", "progress": 100},
        {"title": "Living economy + loans/bank (Pen)",
         "detail": ".market stock exchange, print/forge/appraiser, "
                   "front companies, timelapse, capital buildings; "
                   ".loan/.bank credit cards, .advisor agent loop.",
         "status": "done", "progress": 100},
        {"title": "Tech branches, refugees, era crises (Pen)",
         "detail": ".research branching tree with doctrines, "
                   ".refugees flows, .crisis era events.",
         "status": "done", "progress": 100},
        {"title": "Fleets, squadrons, spectator, seasons (Pen)",
         "detail": "Moving .fleet/.squadron task forces, "
                   ".spectate live wars, big .season soft resets, "
                   ".language picker, mobile dashboard.",
         "status": "done", "progress": 100},
        {"title": "Bot ideologies, 36 countries, alliance world",
         "detail": "Bots spawn with ideologies driving behaviour, "
                   "36 bot countries, proactive ideology pacts and "
                   "frequent bot alliance wars with call to arms.",
         "status": "done", "progress": 100},
        {"title": "Mega-fix: stronger wins, live both sides, pact seizure/aid",
         "detail": "Battle modifier stack capped, bots buffed, "
                   "agents every 2 min attack humans, live war "
                   "front follows real battles both ways with "
                   "both win chances, kill pact leader = seize "
                   "leadership, .pact aid, more tactics options.",
         "status": "done", "progress": 100},
        {"title": "Ping diagnostics + slash guardrail",
         "detail": ".ping//ping host-vs-code verdict; slash groups "
                   "keep top-level commands under Discord's 100 cap.",
         "status": "done", "progress": 100},
    ]},
    {"id": "in_progress", "title": "🔨 In progress", "items": [
        {"title": "War livestream viewing",
         "detail": "Watch a war like a video/livestream on the "
                   "website: looping war-preview GIF refreshed on new "
                   "battles, live ticker/meters overlay, replay "
                   "scrubber over the war timeline.",
         "status": "in_progress", "progress": 80},
        {"title": "Stable website link",
         "detail": "Cloudflare Worker front door "
                   "(nationbot.multibots.workers.dev) proxies to "
                   "the quick tunnel; bot auto-updates BACKEND_URL "
                   "and every player link (.map/.dashboard/.link) "
                   "shows the stable hostname.",
         "status": "in_progress", "progress": 100},
        {"title": "Roadmap page",
         "detail": "This page + .roadmap in-game, single source in "
                   "bot/roadmap.py.",
         "status": "in_progress", "progress": 90},
    ]},
    {"id": "next", "title": "⏭️ Next", "items": [
        {"title": "Own domain (optional)",
         "detail": "Workers hostname already stable; a custom "
                   "domain + named tunnel would remove the quick-"
                   "tunnel backend hop entirely.",
         "status": "next", "progress": 0},
        {"title": "War film on website",
         "detail": "Play the end-of-war film (.warfilm) on the war "
                   "page, not only in Discord.",
         "status": "next", "progress": 0},
        {"title": "Economy theatre",
         "detail": "Market shocks, war bonds and headlines reacting "
                   "live to wars and agent actions on the dashboard.",
         "status": "next", "progress": 20},
    ]},
    {"id": "later", "title": "🔭 Later", "items": [
        {"title": "True frame streaming",
         "detail": "Server-sent war frames instead of GIF refresh "
                   "if render cost/host bandwidth allows.",
         "status": "later", "progress": 0},
        {"title": "Spectator predictions",
         "detail": "Bet/predict on live wars from Discord + website.",
         "status": "later", "progress": 0},
        {"title": "Season world wars",
         "detail": "Scheduled alliance-vs-alliance seasons with "
                   "agent-led blocs and a final war film.",
         "status": "later", "progress": 0},
    ]},
]

STATUS_LABELS = {
    "done": "Done", "in_progress": "In progress",
    "next": "Next", "later": "Later",
}


def roadmap_payload():
    """JSON-safe roadmap with counts + overall progress."""
    sections = []
    total = done = 0
    for section in ROADMAP:
        items = []
        for item in section["items"]:
            total += 1
            done += item["status"] == "done"
            items.append({**item,
                          "status_label": STATUS_LABELS[item["status"]]})
        sections.append({"id": section["id"],
                         "title": section["title"], "items": items})
    return {"sections": sections, "total": total, "done": done,
            "overall_pct": round(100 * done / total) if total else 0}


def roadmap_summary_lines(limit=8):
    """Short lines for the .roadmap Discord embed."""
    lines = []
    for section in ROADMAP:
        lines.append(f"**{section['title']}**")
        for item in section["items"][:limit]:
            lines.append(f"• {item['title']} — {item['progress']}%")
    return lines
