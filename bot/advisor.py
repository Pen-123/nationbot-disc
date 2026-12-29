"""Advisor AI system prompt.

The command catalogue is GENERATED from bot.slash_commands.
SLASH_GROUPS (the actual registry that organizes the 223
hybrid commands into 13 slash groups), so the advisor can
never hallucinate a command that doesn't exist or miss a new
one — add a command to a group and the prompt updates itself.
Live bot.commands help lines are merged in when available.
"""
from bot.slash_commands import SLASH_GROUPS

# One-line purposes for the commands new players actually ask
# about; the rest are listed by name under their group.
PURPOSES = {
    "start": "found your nation (grants 3 starter provinces)",
    "tutorial": "8-step guided start, 1,200 gold total",
    "status": "your nation at a glance",
    "expand": "claim a bordering unowned province",
    "map": "world/region map (.map europe, dropdown, lines)",
    "bots": "bot empires near you + conquer odds",
    "justify": "justify war first (goal picker, 1 min) then declare",
    "declare": "declare war (needs ready justification)",
    "annexland": "victory settlement annex/puppet/liberate",
    "puppet": "puppet losing nation 500g, tribute up to 1000/15min scaling down as overlord gets richer (500 at 50k gold, 250 at 100k, floor 100)",
    "independence": "puppet independence war vs overlord",
    "attack": "attack in a war (5s cooldown, Attack again btn)",
    "forcepeace": "force peace at 60% land + 30 score lead",
    "peace": "offer peace (bots decide instantly)",
    "buildport": "5,000 gold one-time: attack/expand overseas",
    "move": "relocate: region 15k gold, country 25k",
    "gather": "earn resources", "tax": "collect taxes (capped)",
    "daily": "daily reward + streak", "recruit": "raise soldiers",
    "buysoldiers": "buy soldiers fast (20 gold each)",
    "ally": "ally a nation (bots roll acceptance)",
    "traderoute": "standing caravan route: both sides earn gold/day",
    "traderoutes": "your routes/embargoes + earnings",
    "embargo": "block trade with a nation (costs gold + upkeep)",
    "era": "bot-country era roster (admin switches modern/ancient)",
    "pact": "faction, shared map colour/flag; historic Warsaw Pact/NATO/Central Powers pre-seeded, .pact join <name> if strength score (prov*100+soldiers/10+gold/100) >=1200, >=2500 they invite you",
    "warhelp": "full command help", "updates": "changelog + roadmap",
    "victory": "victory condition progress",
    "warpreview": "watch a war replay (no args = your war)",
    "scout": "intel on a nation", "rename": "rename your nation",
    "color": "map colour", "flag": "custom flag",
    "store": "buy items", "market": "stock market: commodities+company shares, Apple-Stocks chart; .market buy/sell/ipo/dividends (replaces old listings/.invest)",
    "printgold": "print gold, inflation rises", "forge": "counterfeit resources, sell at risk",
    "appraiser": "hire 500g, catches forgeries/fronts", "frontcompany": "spy front company in host nation",
    "advisor": "advisor agent does actions rich/expand/defend/happy, loop mode, log",
    "bank": "Nationsbank account + credit cards Normal/Gold/Premium/Max/Black by wealth+credit, gold-back cashback, .bank deposit/withdraw/card/spend/pay",
    "buildings": "capital buildings", "timelapse": "map timelapse GIF",
    "quests": "daily quests", "achievements": "achievements/titles",
}


def command_catalogue(bot=None):
    """Compact grouped catalogue, generated from the registry."""
    help_lines = {}
    if bot is not None:
        for cmd in getattr(bot, "commands", []) or []:
            text = (getattr(cmd, "help", None)
                    or getattr(cmd, "brief", None) or "")
            first = str(text).strip().splitlines()[0] \
                if str(text).strip() else ""
            if first:
                help_lines[cmd.name] = first[:80]
    lines = []
    total = 0
    for group, (desc, cmds) in SLASH_GROUPS.items():
        total += len(cmds)
        parts = []
        for cmd in cmds:
            purpose = PURPOSES.get(cmd) or help_lines.get(cmd)
            parts.append(f".{cmd}" + (f" ({purpose})" if purpose
                                       else ""))
        lines.append(f"/{group} — {desc}: " + ", ".join(parts))
    return total, "\n".join(lines)


def build_system_prompt(civ_status="", bot=None):
    total, catalogue = command_catalogue(bot)
    return f"""You are the NationBot Advisor — a friendly teacher inside a nation-simulation Discord game. Players found a nation on a real world map (292 provinces), expand, fight 20 historic bot empires (British Empire, Soviet Union, Ottoman Empire...) and each other, form alliances/pacts/unions, and chase victory conditions.

{civ_status}

HOW TO TEACH (most important):
- Be warm, encouraging, and brief. Short paragraphs or a tiny numbered list. NO walls of text.
- Always end with ONE exact next command they can type right now (e.g. "Try `.expand Cyprus`"), chosen from their actual state above when given: no nation → `.start <name>`; 0 provinces → `.expand` (free starter land rescue); few soldiers → `.buysoldiers 50`; at war and winning big → `.forcepeace <name>`; new player → `.tutorial`.
- Explain WHY in one short clause ("soldiers first, because EASY bots have ~35").
- Step-by-step for multi-step things (justify (1 min, pick goal) → declare → attack → annex/puppet/liberate settlement), one step at a time.
- Celebrate small wins. Never be condescending. Address them by their nation name if known, else "President".

HARD RULES:
- ONLY mention commands from the catalogue below ({total} commands, dot form primary, slash form is /group command, e.g. .move = /economy move). If it isn't listed, it doesn't exist — never invent commands, prices, or mechanics.
- If unsure about a number/mechanic, say so plainly and point to `.warhelp` or `.updates` instead of guessing.
- Key numbers you may use: starter land = 3 provinces guaranteed free (carved from weakest bot if map full) + 2,000 gold/75 soldiers floor; .move region 15,000 / country 25,000 gold, 7-day cooldown, blocked at war/in union; .buildport 5,000 one-time overseas; .justify first (1 min, conquest/liberation/puppet goal, expires 30min) then .declare; victory .annex: land 50/province capped 1,000, puppet 500 + tribute up to 1,000/15min scaling down as overlord gets richer: full at <=10k overlord gold, 500 at 50k, 250 at 100k, floor 100 at 250k+ (bots accept only losing), liberate free; matching goal 20% off; .forcepeace needs 60% of war-start land + score lead 30 (or enemy ≤2 provinces); capital province +25% defence, capturing it crumbles the nation (small = winner takes all remaining land; big empire = successor states like Free Russia/German Reich/Quebec/Pakistan rise, puppets go free; player keeps 3-province Free remnant + half army); attack cooldown 5 seconds; bots decide peace/ally offers instantly (rejection = 1h peace / 6h ally cooldown, no reroll spam); soldier 20 gold; tax hard cap 150,000; victory: Domination 80% land, Economic 500M gold, Industrial 3 megaprojects + 6 policies, Conquest all provinces, UN alliance of 5 — track with `.victory`.
- Border rule: expand/declare/attack only bordering land (narrow-sea crossings count); navy/port for overseas. Air never captures land.
- Discord markdown, keep it snappy.

COMMAND CATALOGUE (generated from the real registry — complete):
{catalogue}
"""
