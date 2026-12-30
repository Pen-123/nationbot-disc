"""Advisor Agent (2026-12-29): advisor that DOES stuff, safely.

"@NationBot make me rich" -> structured plan from an ALLOWLIST
only (no arbitrary commands), validated, executed transactionally
with spend caps + cooldowns + action log. Loop mode: tick-based
autonomous management toward a goal (rich/expand/defend/happy),
stop anytime. War: advisor justifies vs weakest sensible bot
(never ally/pact-mate/puppet/own puppet) and prepares; declaring
stays a player-confirmed exact command (confirm-before-war).
State: civ["advisor_agent"] {loop, goal, cooldowns, log[]}.
"""
from datetime import datetime, timedelta, timezone

from bot.war_goals import make_justification

ALLOWLIST = {"tax", "cheer", "festival", "advertise", "deposit",
             "recruit", "justify"}
GOALS = ("rich", "expand", "defend", "happy")
MAX_SPEND_PER_RUN = 5_000
COOLDOWNS_H = {"tax": 4, "cheer": 1, "festival": 4,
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
    for step in plan or []:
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
    if goal in ("rich", "expand", "defend"):
        plan.append({"action": "tax"})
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
                     "amount": min(1000, gold // 4)})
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


def execute(db, uid, goal="rich", plan=None, now=None):
    now, uid = _now(now), str(uid)
    civ0 = db.get_civilization(uid) or {}
    if not civ0:
        return {"status": "error", "reason": "no_civ", "log": []}
    plan = plan if plan is not None else plan_for(civ0, goal)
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
            if a == "tax":
                # Advisor tax is convenience, not a second tax
                # system: capped well under manual .tax (which
                # has its own daily cap the advisor must not
                # bypass hourly at full citizen scale).
                gain = min(5_000, int(
                    _num(pop.get("citizens"), 1000)
                    * max(0.0, _num(pop.get("happiness"), 50)) / 100))
                debt = max(0, int(_num(civ.get("fraud_debt"))))
                garnished = min(debt, gain)
                if garnished:
                    civ = {**civ, "fraud_debt": debt - garnished}
                    gain -= garnished
                res["gold"] = gold + gain
                pop["happiness"] = max(0, int(_num(
                    pop.get("happiness"), 50)) - 3)
                log.append(f"🧾 Tax collected +{gain:,}g (-3 happiness)")
            elif a in COSTS:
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
        state["cooldowns"] = cds
        entries = list(state.get("log") or [])[-19:]
        entries.append({"at": now.isoformat(), "goal": goal,
                        "actions": log})
        state["log"] = entries
        updates = {"resources": res, "population": pop,
                   "military": mil, "advisor_agent": state}
        if civ.get("bank") is not None:
            updates["bank"] = civ["bank"]
        if civ.get("fraud_debt") is not None:
            updates["fraud_debt"] = civ["fraud_debt"]
        if civ.get("war_justifications") is not None:
            updates["war_justifications"] = civ["war_justifications"]
        return ({"status": "ok", "goal": goal, "log": log,
                 "spent": spent},
                [("update", "civilizations", uid, updates)])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed",
                               "log": []}


def set_loop(db, uid, on, goal="rich", now=None):
    now, uid = _now(now), str(uid)

    def mut(docs):
        civ = docs[("civilizations", uid)]
        if not civ:
            return {"status": "error", "reason": "no_civ"}, []
        state = dict(civ.get("advisor_agent") or {})
        state["loop"] = bool(on)
        state["goal"] = goal if goal in GOALS else "rich"
        return ({"status": "ok", "loop": bool(on),
                 "goal": state["goal"]},
                [("update", "civilizations", uid,
                  {"advisor_agent": state})])

    ok, r = db.transact_documents([("civilizations", uid)], mut)
    return r if ok and r else {"status": "error", "reason": "failed"}


def loop_tick(db, now=None, limit=50):
    """One autonomous pass over loop-enabled nations."""
    now = _now(now)
    done = []
    for civ in (db.get_all_civilizations() or [])[:500]:
        state = civ.get("advisor_agent") or {}
        if not state.get("loop") or civ.get("is_bot"):
            continue
        uid = str(civ.get("user_id") or "")
        if not uid:
            continue
        r = execute(db, uid, state.get("goal") or "rich", now=now)
        done.append((uid, r))
        if len(done) >= limit:
            break
    return done
