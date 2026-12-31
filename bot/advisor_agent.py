"""Advisor (nerfed): advice first, ONE confirmed action max.

"make me rich" no longer auto-taxes/gathers/manages the country:
the advisor returns a plan and executes nothing until the player
confirms exactly one allowlisted action (button or
`.advisor confirm <action>`), with cooldowns + a low spend cap.
No autonomous loop. Tax is passive hourly (bot/passive_tax.py);
the advisor cannot tax or gather at all.
State: civ["advisor_agent"] {goal, cooldowns, log[]}.
"""
from datetime import datetime, timedelta, timezone

from bot.war_goals import make_justification

ALLOWLIST = {"cheer", "festival", "advertise", "deposit",
             "recruit", "justify"}  # no tax/gather: passive/manual
GOALS = ("rich", "expand", "defend", "happy")
MAX_SPEND_PER_RUN = 1_000
COOLDOWNS_H = {"cheer": 1, "festival": 4,
               "advertise": 4, "deposit": 1, "recruit": 1,
               "justify": 6}
COSTS = {"cheer": 50, "festival": 500, "advertise": 200}


def _num(v, d=0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return float(d)


def _now(now):
    now = now or datetime.now(timezone.utc)
    return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now


def parse_goal(text):
    t = str(text or "").lower()
    if any(w in t for w in ("conquer", "expand", "invade", "war",
                            "take over", "attack")):
        return "expand"
    if any(w in t for w in ("defend", "protect", "army", "soldier",
                            "safe")):
        return "defend"
    if any(w in t for w in ("happy", "happiness", "people")):
        return "happy"
    return "rich"  # rich/money/manage/default


def is_action_request(text):
    t = str(text or "").lower()
    return any(p in t for p in (
        "make me rich", "make money", "conquer", "expand my",
        "manage my", "run my country", "do stuff", "take over",
        "grow my", "advisor loop", "loop mode"))


def validate_plan(plan):
    """Structured plan -> (ok, cleaned, errors). Allowlist only."""
    cleaned, errors = [], []
    if len(plan or []) > 1:
        errors.append("advisor executes ONE confirmed action only")
    for step in (plan or [])[:1]:
        action = str((step or {}).get("action") or "").lower()
        if action not in ALLOWLIST:
            errors.append(f"not allowlisted: {action or '?'}")
            continue
        amount = int(_num((step or {}).get("amount")))
        if amount < 0 or amount > MAX_SPEND_PER_RUN:
            errors.append(f"amount over cap: {action} {amount}")
            continue
        cleaned.append({"action": action, "amount": amount,
                        "target": (step or {}).get("target")})
    return (bool(cleaned) and not errors), cleaned, errors


def plan_for(civ, goal):
    gold = int(_num((civ.get("resources") or {}).get("gold")))
    happy = int(_num((civ.get("population") or {}).get("happiness"), 50))
    soldiers = int(_num((civ.get("military") or {}).get("soldiers")))
    plan = []
    if happy < 70 and gold >= 500:
        plan.append({"action": "festival"})
    elif happy < 85 and gold >= 50:
        plan.append({"action": "cheer"})
    if goal == "rich":
        plan.append({"action": "advertise"})
        if gold > 2000:
            plan.append({"action": "deposit",
                         "amount": min(gold // 4, MAX_SPEND_PER_RUN)})
    if goal in ("expand", "defend") and gold > 1000:
        plan.append({"action": "recruit",
                     "amount": min(MAX_SPEND_PER_RUN, gold // 4)})
    if goal == "expand":
        plan.append({"action": "justify"})
    if goal == "happy" and not any(
            p["action"] in ("cheer", "festival") for p in plan):
        plan.append({"action": "cheer"})
    return plan


def weakest_target(civ, civs, uid):
    """Weakest bot not ally/pact/puppet-related. None if none."""
    allies = {str(x) for x in (civ.get("allies") or [])}
    my_pact = civ.get("pact_id")
    best = None
    for c in civs or []:
        cid = str(c.get("user_id") or "")
        if not cid or cid == str(uid) or not c.get("is_bot"):
            continue
        if cid in allies or (my_pact and c.get("pact_id") == my_pact):
            continue
        if str(c.get("puppet_of") or "") == str(uid):
            continue
        if str(civ.get("puppet_of") or "") == cid:
            continue
        power = (int(_num((c.get("military") or {}).get("soldiers")))
                 + 50 * len(c.get("owned_territories") or []))
        if best is None or power < best[0]:
            best = (power, c)
    return best[1] if best else None


ADVICE_TEXT = {
    "cheer": "🎉 Cheer (+5 happiness, 50g)",
    "festival": "🎪 Festival (+15 happiness, 500g)",
    "advertise": "📣 Advertise (+50 citizens, 200g)",
    "deposit": "🏦 Deposit spare gold to Nationsbank (≤1,000g)",
    "recruit": "⚔️ Recruit soldiers (≤1,000g)",
    "justify": "📜 Justify vs weakest safe bot (you still declare)",
}


def advise(db, uid, goal="rich", now=None):
    """Advice only: executes NOTHING, spends nothing."""
    civ0 = db.get_civilization(str(uid)) or {}
    if not civ0:
        return {"status": "error", "reason": "no_civ", "log": []}
    from bot import passive_tax
    tax = passive_tax.summary(civ0, now=now)
    steps = plan_for(civ0, goal)
    log = [f"🧾 Passive tax: {tax['rate_pct']}% = "
           f"~{tax['hourly']:,g}/hour into your treasury "
           f"(`.tax` / `.tax <0-30>` to change rate)"]
    log += [ADVICE_TEXT[s["action"]] for s in steps]
    if goal == "rich":
        log.append("💡 You run the economy: `.gather`, `.work`, "
                   "`.market`, `.dropship` — I only advise.")
    return {"status": "advice", "goal": goal, "log": log,
            "plan": steps, "spent": 0, "tax": tax,
            "confirm_hint": "Confirm ONE: `.advisor confirm "
                            "<action>` or the button below."}


def execute(db, uid, goal="rich", plan=None, now=None,
            confirmed_action=None):
    """No confirm = advice only. Confirm = exactly one action."""
    now, uid = _now(now), str(uid)
    civ0 = db.get_civilization(uid) or {}
    if not civ0:
        return {"status": "error", "reason": "no_civ", "log": []}
    if not confirmed_action and plan is None:
        return advise(db, uid, goal, now=now)
    if confirmed_action:
        action = str(confirmed_action).lower()
        suggested = {s["action"]: s for s in plan_for(civ0, goal)}
        plan = [suggested.get(action, {"action": action})]
    ok, plan, errors = validate_plan(plan)
    if errors:
        return {"status": "error", "reason": "invalid_plan",
                "errors": errors, "log": []}
    target = None
    if any(p["action"] == "justify" for p in plan):
        target = weakest_target(civ0, db.get_all_civilizations(), uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ", "log": []}, []
        res = dict(civ.get("resources") or {})
        pop = dict(civ.get("population") or {})
        mil = dict(civ.get("military") or {})
        state = dict(civ.get("advisor_agent") or {})
        cds = dict(state.get("cooldowns") or {})
        log, spent = [], 0
        for step in plan:
            a = step["action"]
            last = cds.get(a)
            if last:
                try:
                    ready = datetime.fromisoformat(last) + timedelta(
                        hours=COOLDOWNS_H[a])
                    if now < ready:
                        log.append(f"⏳ {a} on cooldown")
                        continue
                except ValueError:
                    pass
            gold = int(_num(res.get("gold")))
            if a in COSTS:
                cost = COSTS[a]
                if gold < cost or spent + cost > MAX_SPEND_PER_RUN:
                    log.append(f"⏭️ {a} skipped (gold/cap)")
                    continue
                res["gold"] = gold - cost
                spent += cost
                if a == "cheer":
                    pop["happiness"] = min(100, int(_num(
                        pop.get("happiness"), 50)) + 5)
                    log.append("🎉 Cheer: +5 happiness (50g)")
                elif a == "festival":
                    pop["happiness"] = min(100, int(_num(
                        pop.get("happiness"), 50)) + 15)
                    log.append("🎪 Festival: +15 happiness (500g)")
                else:
                    pop["citizens"] = int(_num(pop.get("citizens"))) + 50
                    log.append("📣 Advertise: +50 citizens (200g)")
            elif a == "deposit":
                amt = min(step["amount"], gold,
                          MAX_SPEND_PER_RUN - spent)
                if amt <= 0:
                    log.append("⏭️ deposit skipped")
                    continue
                res["gold"] = gold - amt
                spent += amt
                bank = dict(civ.get("bank") or {})
                bank["balance"] = int(_num(bank.get("balance"))) + amt
                civ = {**civ, "bank": bank}
                log.append(f"🏦 Deposited {amt:,}g to Nationsbank")
            elif a == "recruit":
                amt = min(step["amount"] or 1000, gold,
                          MAX_SPEND_PER_RUN - spent)
                n = amt // 20
                if n <= 0:
                    log.append("⏭️ recruit skipped (gold/cap)")
                    continue
                res["gold"] = gold - n * 20
                spent += n * 20
                mil["soldiers"] = int(_num(mil.get("soldiers"))) + n
                log.append(f"⚔️ Recruited {n} soldiers ({n*20:,}g)")
            elif a == "justify":
                if not target:
                    log.append("⏭️ justify skipped (no safe target)")
                    continue
                just = dict(civ.get("war_justifications") or {})
                just[str(target["user_id"])] = make_justification(
                    "conquest", now)
                civ = {**civ, "war_justifications": just}
                log.append(
                    f"📜 Justifying vs **{target.get('name')}** "
                    f"(weakest safe bot) — ready in 1 min, then "
                    f"YOU confirm: `.declare {target.get('name')}`")
            cds[a] = now.isoformat()
        state["loop"] = False
        state["cooldowns"] = cds
        entries = list(state.get("log") or [])[-19:]
        entries.append({"at": now.isoformat(), "goal": goal,
                        "actions": log})
        state["log"] = entries
        updates = {"resources": res, "population": pop,
                   "military": mil, "advisor_agent": state}
        if civ.get("bank") is not None:
            updates["bank"] = civ["bank"]
        if civ.get("war_justifications") is not None:
            updates["war_justifications"] = civ["war_justifications"]
        return ({"status": "ok", "goal": goal, "log": log,
                 "spent": spent},
                [("update", "civilizations", uid, updates)])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed",
                               "log": []}


def set_loop(db, uid, on, goal="rich", now=None):
    """Autonomous loop removed: always off."""
    now, uid = _now(now), str(uid)
    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        state = dict(civ.get("advisor_agent") or {})
        state["loop"] = False
        state["goal"] = goal if goal in GOALS else "rich"
        return ({"status": "ok", "loop": False,
                 "goal": state["goal"], "reason": "loop_removed"},
                [("update", "civilizations", uid,
                  {"advisor_agent": state})])
    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def loop_tick(db, now=None, limit=50):
    """No autonomous advisor actions, ever."""
    return []
