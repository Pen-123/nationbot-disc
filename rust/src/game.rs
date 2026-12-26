//! Core game operations, implemented for real against the document store
//! (either backend — see [`crate::db::Store`]). Numbers mirror the
//! Python bot wherever the commands overlap; deviations are called out
//! per function and in rust/README.md.

use crate::db::{DocumentStore, Store, Tx};
use crate::models::{prestige_pct, scale_pct, Civilization, Resources, TerritoryDoc};
use crate::provinces;
use crate::timeutil::{format_iso_utc, parse_iso_utc};
use anyhow::Result;
use rand::Rng;
use serde_json::{json, Value};
use std::collections::HashMap;

// ---- Balance constants mirrored from bot/config.py ----
pub const GATHER_COOLDOWN_SECS: i64 = 60; // COOLDOWNS["gather"] = 1 minute
pub const ATTACK_COOLDOWN_SECS: i64 = 120; // COOLDOWNS["attack"] = 2 minutes
pub const TAX_COOLDOWN_SECS: i64 = 300; // COOLDOWNS["tax"] = 5 minutes
pub const GATHER_CHANCE: f64 = 0.6; // ECONOMY["gather_chance"]
pub const GATHER_BASE_MIN: i64 = 5; // ECONOMY["gather_base_min"]
pub const GATHER_BASE_MAX: i64 = 20; // ECONOMY["gather_base_max"]
pub const GATHER_EMPLOYMENT_COEFF: f64 = 0.4;
pub const GATHER_CAP: i64 = 500_000; // CAPS["gather"]
pub const TAX_CAP: i64 = 150_000; // hard cap inside .tax (before ideology)

pub const CIVS: &str = "civilizations";
pub const TERRITORIES: &str = "territories";
pub const PRESTIGE: &str = "prestige";
pub const DAILY_STREAKS: &str = "daily_streaks";
/// bot/daily.py REWARDS: gold for cycle days 1-7.
pub const DAILY_REWARDS: [i64; 7] = [100, 125, 150, 175, 200, 250, 350];

fn cooldown_collection(user_id: &str) -> String {
    format!("civilizations/{user_id}/cooldowns")
}

/// Seconds remaining on a cooldown, or 0 if ready. Reads the same
/// subcollection document the Python bot writes.
fn cooldown_remaining(
    get: impl Fn(&str, &str) -> Result<Option<Value>>,
    user_id: &str,
    command: &str,
    cooldown_secs: i64,
    now: i64,
) -> Result<i64> {
    let doc = get(&cooldown_collection(user_id), command)?;
    let Some(doc) = doc else { return Ok(0) };
    let last = doc
        .get("last_used_unix")
        .and_then(Value::as_i64)
        .or_else(|| doc.get("last_used_at").and_then(Value::as_str).and_then(parse_iso_utc));
    Ok(match last {
        Some(last) => (last + cooldown_secs - now).max(0),
        None => 0,
    })
}

fn write_cooldown(tx: &Tx, user_id: &str, command: &str, now: i64) -> Result<()> {
    tx.put(
        &cooldown_collection(user_id),
        command,
        &json!({ "last_used_at": format_iso_utc(now), "last_used_unix": now }),
    )
}

pub fn get_civ(store: &Store, user_id: &str) -> Result<Option<Civilization>> {
    match store.get(CIVS, user_id)? {
        Some(value) => Ok(Some(serde_json::from_value(value)?)),
        None => Ok(None),
    }
}

fn civ_from(tx: &Tx, user_id: &str) -> Result<Option<Civilization>> {
    match tx.get(CIVS, user_id)? {
        Some(value) => Ok(Some(serde_json::from_value(value)?)),
        None => Ok(None),
    }
}

fn put_civ(tx: &Tx, user_id: &str, civ: &Civilization) -> Result<()> {
    tx.put(CIVS, user_id, &serde_json::to_value(civ)?)
}

/// Prestige points for one user (`prestige/{uid}.points`, 0 if absent).
pub fn prestige_points(store: &Store, user_id: &str) -> Result<i64> {
    Ok(store
        .get(PRESTIGE, user_id)?
        .and_then(|d| d.get("points").and_then(Value::as_i64))
        .unwrap_or(0))
}

fn prestige_points_tx(tx: &Tx, user_id: &str) -> Result<i64> {
    Ok(tx
        .get(PRESTIGE, user_id)?
        .and_then(|d| d.get("points").and_then(Value::as_i64))
        .unwrap_or(0))
}

// ---------------------------------------------------------------------
// .status
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct StatusReport {
    pub user_id: String,
    pub civ: Civilization,
    pub power: i64,
    pub prestige_points: i64,
}

pub fn status(store: &Store, user_id: &str) -> Result<Option<StatusReport>> {
    let Some(civ) = get_civ(store, user_id)? else {
        return Ok(None);
    };
    let points = prestige_points(store, user_id)?;
    Ok(Some(StatusReport {
        user_id: user_id.to_string(),
        power: civ.power_with(points),
        prestige_points: points,
        civ,
    }))
}

impl StatusReport {
    pub fn render(&self) -> String {
        let c = &self.civ;
        let mut out = format!(
            "🏛️ **{}**\n⚡ Power: {}\n🪙 Gold: {} · 🌾 Food: {} · 🪵 Wood: {} · 🪨 Stone: {}\n\
             👥 Citizens: {} (happiness {}) · 🪖 Soldiers: {} · 🕵️ Spies: {} · 🔬 Tech: {}\n\
             🗺️ Land: {} · Territories: {}",
            c.display_name(),
            self.power,
            c.resources.gold,
            c.resources.food,
            c.resources.wood,
            c.resources.stone,
            c.population.citizens,
            c.population.happiness,
            c.military.soldiers,
            c.military.spies,
            c.military.tech_level,
            c.territory.land_size,
            c.owned_territories.len(),
        );
        if self.prestige_points > 0 {
            out.push_str(&format!(
                "\n🌟 Prestige: {} pts (+{}% gather & power)",
                self.prestige_points,
                prestige_pct(self.prestige_points)
            ));
        }
        out
    }
}

// ---------------------------------------------------------------------
// .start (bot/commands/basic.py::start_civilization +
//         bot/database.py::create_civilization)
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum StartOutcome {
    Founded {
        name: String,
        event_text: String,
        special_message: String,
        hyper_item: Option<String>,
        resources: Resources,
        citizens: i64,
        happiness: i64,
    },
    AlreadyExists { name: String },
    MissingName,
}

/// Founding events, verbatim from Python (text, bonus resources).
const FOUNDING_EVENTS: [(&str, &[(&str, i64)]); 5] = [
    ("🏛️ **Golden Dawn**: Your people discovered ancient gold deposits!", &[("gold", 200)]),
    ("🌾 **Fertile Lands**: Blessed with rich soil for farming!", &[("food", 300)]),
    ("🏗️ **Master Builders**: Your citizens are natural architects!", &[("stone", 150), ("wood", 150)]),
    ("👥 **Population Boom**: Word of your great leadership spreads!", &[("population", 50)]),
    ("⚡ **Lightning Strike**: A divine sign brings good fortune!", &[("gold", 100), ("happiness", 20)]),
];

/// `.start <name>`: one transaction — exists-check + civ doc + starting
/// card selection (`civilizations/{uid}/cards/1`, same shape Python's
/// `generate_card_selection` writes; pool verbatim from config.CARD_POOL,
/// 5 sampled). Name bonuses: "ink" → luck_bonus 5, else "pen" →
/// diplomacy_bonus 5. 5% chance of a common hyper item on top of the
/// always-granted Anti-Nuke Shield.
pub fn start<R: Rng>(
    store: &Store,
    user_id: &str,
    name: &str,
    username: Option<&str>,
    display_name: Option<&str>,
    now: i64,
    rng: &mut R,
) -> Result<StartOutcome> {
    let name = name.trim();
    if name.is_empty() {
        return Ok(StartOutcome::MissingName);
    }
    // Roll outside the transaction (Python rolls before creating too).
    let (event_text, bonus) = FOUNDING_EVENTS[rng.random_range(0..FOUNDING_EVENTS.len())];
    let lower = name.to_lowercase();
    let (bonuses, special_message) = if lower.contains("ink") {
        (json!({"luck_bonus": 5}), "🖋️ *The pen will never forget your work.* (+5% luck)")
    } else if lower.contains("pen") {
        (json!({"diplomacy_bonus": 5}), "🖋️ *The pen is mightier than the sword.* (+5% diplomacy success)")
    } else {
        (json!({}), "")
    };
    let hyper_item = if rng.random_bool(0.05) {
        let items = ["Lucky Charm", "Propaganda Kit", "Mercenary Contract"];
        Some(items[rng.random_range(0..items.len())].to_string())
    } else {
        None
    };
    let mut resources = Resources { gold: 500, food: 300, wood: 100, stone: 100, ..Default::default() };
    let (mut citizens, mut happiness) = (100i64, 50i64);
    for (key, amount) in bonus {
        match *key {
            "gold" => resources.gold += amount,
            "food" => resources.food += amount,
            "wood" => resources.wood += amount,
            "stone" => resources.stone += amount,
            "population" => citizens += amount,
            "happiness" => happiness += amount,
            _ => {}
        }
    }
    // Sample 5 starting cards like generate_card_selection(user, 1).
    let mut pool: Vec<Value> = card_pool();
    let mut cards = Vec::new();
    for _ in 0..5.min(pool.len()) {
        let idx = rng.random_range(0..pool.len());
        cards.push(pool.remove(idx));
    }

    let now_iso = format_iso_utc(now);
    store.transaction(|tx| {
        if let Some(existing) = civ_from(tx, user_id)? {
            return Ok(StartOutcome::AlreadyExists { name: existing.name });
        }
        let mut hyper_items = vec![json!("Anti-Nuke Shield")];
        if let Some(item) = &hyper_item {
            hyper_items.push(json!(item));
        }
        // Exact create_civilization document shape.
        let doc = json!({
            "name": name,
            "ideology": null,
            "resources": {
                "gold": resources.gold, "food": resources.food,
                "stone": resources.stone, "wood": resources.wood,
            },
            "population": {
                "citizens": citizens, "happiness": happiness,
                "hunger": 0, "employed": 50,
            },
            "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
            "territory": {"land_size": 1000},
            "hyper_items": hyper_items,
            "bonuses": bonuses,
            "selected_cards": [],
            "region": null,
            "black_market_history": {},
            "job": "Unemployed",
            "owned_territories": [],
            "created_at": now_iso,
            "last_active": now_iso,
            "purchased_cards": [],
            "victory_achieved": false,
            "discord_username": username,
            "discord_display_name": display_name,
        });
        tx.put(CIVS, user_id, &doc)?;
        tx.put(
            &format!("civilizations/{user_id}/cards"),
            "1",
            &json!({
                "available_cards": cards,
                "status": "pending",
                "created_at": now_iso,
            }),
        )?;
        Ok(StartOutcome::Founded {
            name: name.to_string(),
            event_text: event_text.to_string(),
            special_message: special_message.to_string(),
            hyper_item: hyper_item.clone(),
            resources: resources.clone(),
            citizens,
            happiness,
        })
    })
}

/// config.CARD_POOL verbatim (starting card selection).
fn card_pool() -> Vec<Value> {
    serde_json::from_str::<Vec<Value>>(
        r#"[{"name": "Resource Boost", "type": "bonus", "effect": {"resource_production": 10}, "description": "+10% resource production"}, {"name": "Military Training", "type": "bonus", "effect": {"soldier_training_speed": 15}, "description": "+15% soldier training speed"}, {"name": "Trade Advantage", "type": "bonus", "effect": {"trade_profit": 10}, "description": "+10% trade profit"}, {"name": "Population Surge", "type": "bonus", "effect": {"population_growth": 10}, "description": "+10% population growth"}, {"name": "Tech Breakthrough", "type": "one_time", "effect": {"tech_level": 1}, "description": "+1 tech level (max 10)"}, {"name": "Gold Cache", "type": "one_time", "effect": {"gold": 500}, "description": "Gain 500 gold"}, {"name": "Food Reserves", "type": "one_time", "effect": {"food": 300}, "description": "Gain 300 food"}, {"name": "Mercenary Band", "type": "one_time", "effect": {"soldiers": 20}, "description": "Recruit 20 soldiers"}, {"name": "Spy Network", "type": "one_time", "effect": {"spies": 5}, "description": "Recruit 5 spies"}, {"name": "Fortification", "type": "bonus", "effect": {"defense_strength": 15}, "description": "+15% defense strength"}, {"name": "Stone Quarry", "type": "one_time", "effect": {"stone": 200}, "description": "Gain 200 stone"}, {"name": "Lumber Mill", "type": "one_time", "effect": {"wood": 200}, "description": "Gain 200 wood"}, {"name": "Intelligence Agency", "type": "bonus", "effect": {"spy_effectiveness": 20}, "description": "+20% spy effectiveness"}, {"name": "Economic Boom", "type": "one_time", "effect": {"gold": 800, "happiness": 10}, "description": "Gain 800 gold and +10 happiness"}, {"name": "Military Academy", "type": "bonus", "effect": {"soldier_training_speed": 25}, "description": "+25% soldier training speed"}]"#,
    )
    .expect("static card pool JSON")
}

// ---------------------------------------------------------------------
// .daily (bot/daily.py + bot/commands/tutorial.py::DailyCog)
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub struct DailyPreview {
    pub claimed_today: bool,
    pub streak: i64,
    pub best_streak: i64,
    pub next_streak: i64,
    pub cycle_day: i64,
    pub reward_today: i64,
    pub broken: bool,
}

fn cycle_day_for_streak(streak: i64) -> i64 {
    (streak.max(1) - 1) % 7 + 1
}

fn reward_for_streak(streak: i64) -> i64 {
    DAILY_REWARDS[(cycle_day_for_streak(streak) - 1) as usize]
}

/// UTC date (YYYY-MM-DD) for a unix timestamp.
pub fn utc_date(now: i64) -> String {
    format_iso_utc(now)[..10].to_string()
}

/// bot/daily.py::preview, pure over the profile doc.
pub fn daily_preview(profile: Option<&Value>, today: &str, yesterday: &str) -> DailyPreview {
    let get = |k: &str| profile.and_then(|p| p.get(k)).and_then(Value::as_i64).unwrap_or(0);
    let streak = get("streak");
    let best = get("best_streak");
    let last = profile
        .and_then(|p| p.get("last_claim_date"))
        .and_then(Value::as_str);
    if last == Some(today) {
        return DailyPreview {
            claimed_today: true,
            streak,
            best_streak: best.max(streak),
            next_streak: streak,
            cycle_day: cycle_day_for_streak(streak),
            reward_today: reward_for_streak(streak),
            broken: false,
        };
    }
    let alive = last == Some(yesterday) && streak > 0;
    let next_streak = if alive { streak + 1 } else { 1 };
    DailyPreview {
        claimed_today: false,
        streak: if alive { streak } else { 0 },
        best_streak: best,
        next_streak,
        cycle_day: cycle_day_for_streak(next_streak),
        reward_today: reward_for_streak(next_streak),
        broken: last.is_some() && !alive,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DailyOutcome {
    /// Bare `.daily`: calendar preview, nothing written.
    Preview(DailyPreview),
    Claimed { streak: i64, best_streak: i64, cycle_day: i64, gold: i64 },
    AlreadyClaimed { streak: i64, best_streak: i64, cycle_day: i64 },
    NoCivilization,
}

/// `.daily` previews; `.daily claim` claims in one transaction
/// (bot/daily.py::claim_daily): no civ consumes nothing, same-day
/// re-claim pays 0, streak extends only from yesterday (UTC).
pub fn daily(store: &Store, user_id: &str, claim: bool, now: i64) -> Result<DailyOutcome> {
    let today = utc_date(now);
    let yesterday = utc_date(now - 86_400);
    if !claim {
        if get_civ(store, user_id)?.is_none() {
            return Ok(DailyOutcome::NoCivilization);
        }
        let profile = store.get(DAILY_STREAKS, user_id)?;
        return Ok(DailyOutcome::Preview(daily_preview(
            profile.as_ref(),
            &today,
            &yesterday,
        )));
    }
    store.transaction(|tx| {
        let Some(mut civ) = civ_from(tx, user_id)? else {
            return Ok(DailyOutcome::NoCivilization);
        };
        let profile = tx.get(DAILY_STREAKS, user_id)?;
        let info = daily_preview(profile.as_ref(), &today, &yesterday);
        if info.claimed_today {
            return Ok(DailyOutcome::AlreadyClaimed {
                streak: info.streak,
                best_streak: info.best_streak,
                cycle_day: info.cycle_day,
            });
        }
        let streak = info.next_streak;
        let gold = info.reward_today;
        let best = info.best_streak.max(streak);
        let total_claims = profile
            .as_ref()
            .and_then(|p| p.get("total_claims"))
            .and_then(Value::as_i64)
            .unwrap_or(0)
            + 1;
        let now_iso = format_iso_utc(now);
        // Merge into the existing profile doc (Python merge=True) so
        // unknown fields survive.
        let mut new_profile = profile.clone().unwrap_or_else(|| json!({}));
        if let Some(obj) = new_profile.as_object_mut() {
            obj.insert("user_id".into(), json!(user_id));
            obj.insert("streak".into(), json!(streak));
            obj.insert("best_streak".into(), json!(best));
            obj.insert("last_claim_date".into(), json!(today));
            obj.insert("total_claims".into(), json!(total_claims));
            obj.insert("updated_at".into(), json!(now_iso));
        }
        tx.put(DAILY_STREAKS, user_id, &new_profile)?;
        civ.resources.gold += gold;
        civ.last_active = Some(now_iso);
        put_civ(tx, user_id, &civ)?;
        Ok(DailyOutcome::Claimed {
            streak,
            best_streak: best,
            cycle_day: info.cycle_day,
            gold,
        })
    })
}

// ---------------------------------------------------------------------
// .gather (bot/commands/economy.py::gather_resources)
// ---------------------------------------------------------------------

/// Territory modifier from Python `bot/utils.py::get_territory_modifier`.
pub fn territory_modifier(land_size: i64) -> f64 {
    if land_size <= 0 {
        return 1.0;
    }
    let factor = 0.8 * (land_size as f64 / 1000.0 + 1.0).log10();
    (1.0 + factor).min(3.0)
}

/// Luck modifier for gather: Python `calculate_total_modifier(uid,
/// "luck")` = ideology luck_modifier × region (no region has a luck
/// modifier) + bonuses.luck_bonus/100. Applied only when > 1.0.
fn luck_modifier(civ: &Civilization) -> f64 {
    let ideology = match civ.ideology.as_deref() {
        Some("fascism") => 0.90,
        Some("destruction") => 0.90,
        _ => 1.0,
    };
    let name_bonus = civ
        .extra
        .get("bonuses")
        .and_then(|b| b.get("luck_bonus"))
        .and_then(Value::as_f64)
        .unwrap_or(0.0)
        / 100.0;
    ideology + name_bonus
}

/// Pure gather roll (seedable RNG), Python formula: per resource 60%
/// chance of base 5–20 × employment/territory/tech, capped, then luck
/// (if >1), then wonder gather_pct, then prestige pct — Python's order.
pub fn roll_gather<R: Rng>(civ: &Civilization, prestige_points: i64, rng: &mut R) -> Resources {
    let employment_factor = 1.0 + (civ.employment_rate() / 100.0) * GATHER_EMPLOYMENT_COEFF;
    let territory_factor = territory_modifier(civ.territory.land_size);
    let tech_multiplier = 1.0 + civ.military.tech_level as f64 * 0.04;
    let luck = luck_modifier(civ);
    let wonder_pct = civ.wonder_buffs().gather_pct;
    let prestige = prestige_pct(prestige_points);
    let mut gathered = Resources::default();
    for slot in [
        &mut gathered.gold,
        &mut gathered.wood,
        &mut gathered.stone,
        &mut gathered.food,
    ] {
        if rng.random_bool(GATHER_CHANCE) {
            let base = rng.random_range(GATHER_BASE_MIN..=GATHER_BASE_MAX);
            let mut amount =
                (base as f64 * employment_factor * territory_factor * tech_multiplier) as i64;
            amount = amount.min((GATHER_CAP as f64 * tech_multiplier) as i64);
            if luck > 1.0 {
                amount = (amount as f64 * luck) as i64;
            }
            amount = scale_pct(amount, wonder_pct);
            amount = scale_pct(amount, prestige);
            *slot = amount;
        }
    }
    gathered
}

#[derive(Debug, Clone, PartialEq)]
pub enum GatherOutcome {
    Gathered(Resources),
    NothingFound,
    OnCooldown { retry_in_secs: i64 },
    NoCivilization,
}

/// `.gather`: cooldown check + credit + cooldown write in ONE
/// transaction, so two simultaneous gathers cannot both pay out.
/// (Python sets the cooldown before the roll too, and testing-mode /
/// civil-war hooks are not ported — see README.)
pub fn gather<R: Rng>(store: &Store, user_id: &str, now: i64, rng: &mut R) -> Result<GatherOutcome> {
    store.transaction(|tx| {
        let Some(mut civ) = civ_from(tx, user_id)? else {
            return Ok(GatherOutcome::NoCivilization);
        };
        let remaining = cooldown_remaining(
            |c, id| tx.get(c, id),
            user_id,
            "gather",
            GATHER_COOLDOWN_SECS,
            now,
        )?;
        if remaining > 0 {
            return Ok(GatherOutcome::OnCooldown { retry_in_secs: remaining });
        }
        let points = prestige_points_tx(tx, user_id)?;
        let gathered = roll_gather(&civ, points, rng);
        write_cooldown(tx, user_id, "gather", now)?;
        if gathered.total() == 0 {
            return Ok(GatherOutcome::NothingFound);
        }
        civ.resources.add(&gathered);
        civ.last_active = Some(format_iso_utc(now));
        put_civ(tx, user_id, &civ)?;
        Ok(GatherOutcome::Gathered(gathered))
    })
}

// ---------------------------------------------------------------------
// .census (bot/commands/economy.py::show_census) — read-only snapshot
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct CensusReport {
    pub civ: Civilization,
    pub employment_rate: f64,
}

pub fn census(store: &Store, user_id: &str) -> Result<Option<CensusReport>> {
    Ok(get_civ(store, user_id)?.map(|civ| CensusReport {
        employment_rate: civ.employment_rate(),
        civ,
    }))
}

// ---------------------------------------------------------------------
// .tax (bot/commands/economy.py::collect_taxes)
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum TaxOutcome {
    Collected {
        gold: i64,
        happiness_cost: i64,
        capped: bool,
        population_loss: i64,
        soldier_loss: i64,
        riot: bool,
    },
    OnCooldown { retry_in_secs: i64 },
    NoCivilization,
}

/// Pure tax amount before side effects (Python order): base × happiness
/// × employment × territory, wonder tax_pct, hard cap 150,000, then
/// ideology multiplier (so fascism can exceed the cap, like Python).
/// Returns (gold, capped).
pub fn tax_amount(civ: &Civilization) -> (i64, bool) {
    let tech = civ.military.tech_level;
    let happiness = civ.population.happiness;
    let base_tax = civ.population.citizens as f64 * (1.0 + tech as f64 * 0.25);
    let happiness_modifier = (happiness as f64 / 100.0).max(0.0);
    let employment_factor = 1.0 + (civ.employment_rate() / 100.0) * 0.2;
    let land = civ.territory.land_size;
    let territory_factor = if land <= 0 {
        1.0
    } else {
        (1.0 + 0.15 * (land as f64 / 1000.0 + 1.0).log10()).min(1.5)
    };
    let mut total =
        (base_tax * happiness_modifier * employment_factor * territory_factor) as i64;
    total = scale_pct(total, civ.wonder_buffs().tax_pct);
    let capped = total > TAX_CAP;
    total = total.min(TAX_CAP);
    match civ.ideology.as_deref() {
        Some("democracy") => total = (total as f64 * 1.05) as i64,
        Some("fascism") => total = (total as f64 * 1.1) as i64,
        Some("communism") => total = (total as f64 * 0.8) as i64,
        _ => {}
    }
    (total, capped)
}

fn tax_happiness_cost(gold: i64, ideology: Option<&str>) -> i64 {
    let mut cost = if gold >= 120_000 {
        -30
    } else if gold >= 80_000 {
        -20
    } else if gold >= 40_000 {
        -12
    } else if gold >= 10_000 {
        -7
    } else {
        -3
    };
    if ideology == Some("fascism") {
        cost -= 5;
    }
    cost
}

/// `.tax`: 5-minute cooldown + credit + happiness/population/soldier
/// side effects in ONE transaction (Python does them as separate
/// writes; the numbers/rolls are identical). Daily-limit decorator is
/// a no-op in Python; civil-war hook not ported.
pub fn tax<R: Rng>(store: &Store, user_id: &str, now: i64, rng: &mut R) -> Result<TaxOutcome> {
    store.transaction(|tx| {
        let Some(mut civ) = civ_from(tx, user_id)? else {
            return Ok(TaxOutcome::NoCivilization);
        };
        let remaining = cooldown_remaining(
            |c, id| tx.get(c, id),
            user_id,
            "tax",
            TAX_COOLDOWN_SECS,
            now,
        )?;
        if remaining > 0 {
            return Ok(TaxOutcome::OnCooldown { retry_in_secs: remaining });
        }
        let (gold, capped) = tax_amount(&civ);
        let happiness = civ.population.happiness;
        let happiness_cost = tax_happiness_cost(gold, civ.ideology.as_deref());
        let mut population_loss = 0i64;
        let mut soldier_loss = 0i64;
        let mut riot = false;
        if gold >= 40_000 {
            let loss_chance = (0.15 + gold as f64 / 300_000.0).min(0.75);
            if rng.random_bool(loss_chance) {
                population_loss =
                    ((civ.population.citizens as f64 * rng.random_range(0.02..0.07)) as i64).max(1);
                riot = true;
            }
        }
        if happiness + happiness_cost < 30 {
            population_loss += ((civ.population.citizens as f64 * 0.04) as i64).max(1);
            riot = true;
        }
        if gold >= 80_000 && happiness + happiness_cost < 50 && rng.random_bool(0.5) {
            soldier_loss =
                ((civ.military.soldiers as f64 * rng.random_range(0.05..0.12)) as i64).max(1);
        }
        write_cooldown(tx, user_id, "tax", now)?;
        civ.resources.gold += gold;
        // update_population clamps: happiness [-100,100], citizens >= 0,
        // employed <= citizens.
        civ.population.happiness = (happiness + happiness_cost).clamp(-100, 100);
        civ.population.citizens = (civ.population.citizens - population_loss).max(0);
        civ.population.employed = civ.population.employed.min(civ.population.citizens);
        civ.military.soldiers = (civ.military.soldiers - soldier_loss).max(0);
        civ.last_active = Some(format_iso_utc(now));
        put_civ(tx, user_id, &civ)?;
        Ok(TaxOutcome::Collected {
            gold,
            happiness_cost,
            capped,
            population_loss,
            soldier_loss,
            riot,
        })
    })
}

// ---------------------------------------------------------------------
// .leaderboard / .map / .overview
// ---------------------------------------------------------------------

/// `.leaderboard`: top civs by power (wonder+prestige included; one
/// bulk `all(prestige)` read, like Python `get_powers_for_civs`).
pub fn leaderboard(store: &Store, limit: usize) -> Result<Vec<(String, Civilization, i64)>> {
    let points: HashMap<String, i64> = store
        .all(PRESTIGE)?
        .into_iter()
        .map(|(id, doc)| {
            (
                id,
                doc.get("points").and_then(Value::as_i64).unwrap_or(0),
            )
        })
        .collect();
    let mut rows: Vec<(String, Civilization, i64)> = store
        .all(CIVS)?
        .into_iter()
        .filter_map(|(id, value)| {
            let civ: Civilization = serde_json::from_value(value).ok()?;
            let power = civ.power_with(points.get(&id).copied().unwrap_or(0));
            Some((id, civ, power))
        })
        .collect();
    rows.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.1.name.cmp(&b.1.name)));
    rows.truncate(limit);
    Ok(rows)
}

pub fn render_leaderboard(rows: &[(String, Civilization, i64)]) -> String {
    if rows.is_empty() {
        return "No civilizations yet.".to_string();
    }
    let mut out = String::from("🏆 **Leaderboard**\n");
    for (i, (_, civ, power)) in rows.iter().enumerate() {
        out.push_str(&format!("{}. {} — ⚡ {}\n", i + 1, civ.display_name(), power));
    }
    out.trim_end().to_string()
}

/// `.map` (text form): territory ownership summary.
#[derive(Debug, Clone, PartialEq)]
pub struct MapSummary {
    pub total_territories: usize,
    pub claimed: usize,
    pub top_owners: Vec<(String, usize)>,
}

pub fn map_summary(store: &Store, top: usize) -> Result<MapSummary> {
    let territories = store.all(TERRITORIES)?;
    let mut counts: HashMap<String, usize> = HashMap::new();
    let mut claimed = 0;
    for (_, value) in &territories {
        let doc: TerritoryDoc = serde_json::from_value(value.clone()).unwrap_or_default();
        if let Some(owner) = doc.owner_id.filter(|o| !o.is_empty()) {
            claimed += 1;
            *counts.entry(owner).or_default() += 1;
        }
    }
    let mut owners: Vec<(String, usize)> = Vec::new();
    for (owner_id, count) in counts {
        let name = get_civ(store, &owner_id)?
            .map(|c| c.display_name())
            .unwrap_or(owner_id);
        owners.push((name, count));
    }
    owners.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    owners.truncate(top);
    Ok(MapSummary {
        total_territories: territories.len(),
        claimed,
        top_owners: owners,
    })
}

impl MapSummary {
    pub fn render(&self) -> String {
        let mut out = format!(
            "🗺️ **World Map** — {}/{} territories claimed\n",
            self.claimed, self.total_territories
        );
        if self.top_owners.is_empty() {
            out.push_str("No territory is claimed yet.");
        }
        for (name, count) in &self.top_owners {
            out.push_str(&format!("• {name}: {count} territories\n"));
        }
        out.trim_end().to_string()
    }
}

/// `.overview`: Python returns the public AI country-page link
/// (`{WEBSITE_URL}/{slug}`, slug from the civ name). Rust mirrors that
/// and adds world stats fields (civ count, territories, top civ,
/// totals) since the exec embed has room Python's plain message
/// doesn't use. Python's 15s discord.py cooldown is in-memory gateway
/// state and is not replicated in exec mode.
#[derive(Debug, Clone)]
pub struct OverviewReport {
    pub civ_name: String,
    pub slug: String,
    pub url: Option<String>,
    pub civ_count: usize,
    pub territories_claimed: usize,
    pub territories_total: usize,
    pub top_civ: Option<(String, i64)>,
    pub total_gold: i64,
    pub total_citizens: i64,
    pub total_soldiers: i64,
}

/// Python slug: `re.sub(r'[^a-z0-9]+', '-', name.lower()).strip('-')[:48]`,
/// falling back to the last 12 chars of the user id.
pub fn overview_slug(name: &str, user_id: &str) -> String {
    let mut slug = String::new();
    let mut last_dash = true; // strips leading dashes
    for ch in name.to_lowercase().chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() {
            slug.push(ch);
            last_dash = false;
        } else if !last_dash {
            slug.push('-');
            last_dash = true;
        }
    }
    let slug: String = slug.trim_end_matches('-').chars().take(48).collect();
    let slug = slug.trim_end_matches('-').to_string();
    if slug.is_empty() {
        let tail: String = user_id.chars().rev().take(12).collect::<String>()
            .chars().rev().collect();
        tail
    } else {
        slug
    }
}

pub fn overview(store: &Store, user_id: &str, website_url: Option<&str>) -> Result<Option<OverviewReport>> {
    let Some(civ) = get_civ(store, user_id)? else {
        return Ok(None);
    };
    let slug = overview_slug(&civ.name, user_id);
    let url = website_url
        .map(str::trim)
        .filter(|u| !u.is_empty())
        .map(|u| format!("{}/{slug}", u.trim_end_matches('/')));
    let civs = store.all(CIVS)?;
    let points: HashMap<String, i64> = store
        .all(PRESTIGE)?
        .into_iter()
        .map(|(id, doc)| (id, doc.get("points").and_then(Value::as_i64).unwrap_or(0)))
        .collect();
    let (mut total_gold, mut total_citizens, mut total_soldiers) = (0i64, 0i64, 0i64);
    let mut top: Option<(String, i64)> = None;
    for (id, value) in &civs {
        if let Ok(c) = serde_json::from_value::<Civilization>(value.clone()) {
            total_gold += c.resources.gold;
            total_citizens += c.population.citizens;
            total_soldiers += c.military.soldiers;
            let power = c.power_with(points.get(id).copied().unwrap_or(0));
            if top.as_ref().map(|(_, p)| power > *p).unwrap_or(true) {
                top = Some((c.display_name(), power));
            }
        }
    }
    let territories = store.all(TERRITORIES)?;
    let claimed = territories
        .iter()
        .filter(|(_, v)| {
            v.get("owner_id")
                .and_then(Value::as_str)
                .map(|o| !o.is_empty())
                .unwrap_or(false)
        })
        .count();
    Ok(Some(OverviewReport {
        civ_name: civ.name.clone(),
        slug,
        url,
        civ_count: civs.len(),
        territories_claimed: claimed,
        territories_total: territories.len(),
        top_civ: top,
        total_gold,
        total_citizens,
        total_soldiers,
    }))
}

// ---------------------------------------------------------------------
// .attack (simplified battle; full Python war system not ported)
// ---------------------------------------------------------------------

/// Pure battle resolution: attacker wins when their power, scaled by a
/// 0.85–1.15 luck roll, beats the defender's. Ties defend.
pub fn battle_attacker_wins(attacker_power: i64, defender_power: i64, roll: f64) -> bool {
    attacker_power as f64 * roll > defender_power as f64
}

#[derive(Debug, Clone, PartialEq)]
pub enum AttackOutcome {
    Victory { gold_looted: i64, defender_soldiers_lost: i64 },
    Defeat { attacker_soldiers_lost: i64 },
    OnCooldown { retry_in_secs: i64 },
    NoCivilization,
    TargetNotFound,
    SelfAttack,
    NoSoldiers,
}

/// Simplified `.attack @user`: one transaction over both civs — winner
/// loots 5% of the loser's gold (capped 2,500), loser loses 10% of
/// soldiers. Power includes wonder+prestige buffs on both sides.
pub fn attack<R: Rng>(
    store: &Store,
    attacker_id: &str,
    defender_id: &str,
    now: i64,
    rng: &mut R,
) -> Result<AttackOutcome> {
    if attacker_id == defender_id {
        return Ok(AttackOutcome::SelfAttack);
    }
    let roll: f64 = rng.random_range(0.85..1.15);
    store.transaction(|tx| {
        let Some(mut attacker) = civ_from(tx, attacker_id)? else {
            return Ok(AttackOutcome::NoCivilization);
        };
        let Some(mut defender) = civ_from(tx, defender_id)? else {
            return Ok(AttackOutcome::TargetNotFound);
        };
        let remaining = cooldown_remaining(
            |c, id| tx.get(c, id),
            attacker_id,
            "attack",
            ATTACK_COOLDOWN_SECS,
            now,
        )?;
        if remaining > 0 {
            return Ok(AttackOutcome::OnCooldown { retry_in_secs: remaining });
        }
        if attacker.military.soldiers <= 0 {
            return Ok(AttackOutcome::NoSoldiers);
        }
        let attacker_power = attacker.power_with(prestige_points_tx(tx, attacker_id)?);
        let defender_power = defender.power_with(prestige_points_tx(tx, defender_id)?);
        write_cooldown(tx, attacker_id, "attack", now)?;
        if battle_attacker_wins(attacker_power, defender_power, roll) {
            let loot = (defender.resources.gold / 20).clamp(0, 2_500);
            let lost = defender.military.soldiers / 10;
            defender.resources.gold -= loot;
            defender.military.soldiers -= lost;
            attacker.resources.gold += loot;
            put_civ(tx, attacker_id, &attacker)?;
            put_civ(tx, defender_id, &defender)?;
            Ok(AttackOutcome::Victory {
                gold_looted: loot,
                defender_soldiers_lost: lost,
            })
        } else {
            let lost = (attacker.military.soldiers / 10).max(1);
            attacker.military.soldiers -= lost;
            put_civ(tx, attacker_id, &attacker)?;
            Ok(AttackOutcome::Defeat { attacker_soldiers_lost: lost })
        }
    })
}

// ---------------------------------------------------------------------
// .conquer <territory>
//
// Python has no `.conquer` command; the routed name maps to `.expand`
// mechanics (bot/commands/territory.py::expand + conquer_territory):
// claim an unowned province for area-scaled resource+soldier costs,
// 25% repel chance (30% of costs lost), overseas needs a navy,
// navy/airforce cost reductions, +5% cost per owned province, land
// grows by the province area, ownership + history written atomically.
// Deviations: already-owned-by-someone-else is a clean game error
// BEFORE charging (Python expand charges, then _add_province fails);
// no available-countries listing for a missing name.
// ---------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
pub enum ConquerOutcome {
    Conquered {
        territory: String,
        area: i64,
        cost: Resources,
        soldier_cost: i64,
        reduction_reason: String,
        overseas: bool,
    },
    Repelled {
        territory: String,
        lost: Resources,
        lost_soldiers: i64,
    },
    MissingName,
    UnknownTerritory { query: String },
    AlreadyOwnedByYou { territory: String },
    AlreadyOwned { territory: String, owner_name: String },
    OverseasNoNavy { territory: String },
    CannotAfford { territory: String, cost: Resources, soldier_cost: i64 },
    NotEnoughSoldiers { territory: String, needed: i64, have: i64 },
    NoCivilization,
}

/// config.EXPANSION soldier cost from area.
pub fn base_soldier_cost(area: i64) -> i64 {
    let base = if area >= 1_000_000 {
        (area / 2000).max(10)
    } else {
        (area / 595).max(10)
    };
    base.min(5000)
}

fn owned_territory_names(civ: &Civilization) -> Vec<String> {
    civ.owned_territories
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect()
}

fn has_units(doc: Option<&Value>, keys: &[&str]) -> bool {
    doc.map(|d| {
        keys.iter()
            .map(|k| d.get(k).and_then(Value::as_i64).unwrap_or(0))
            .sum::<i64>()
            > 0
    })
    .unwrap_or(false)
}

pub fn conquer<R: Rng>(
    store: &Store,
    user_id: &str,
    query: &str,
    now: i64,
    rng: &mut R,
) -> Result<ConquerOutcome> {
    if query.trim().is_empty() {
        return Ok(ConquerOutcome::MissingName);
    }
    let Some((territory, subregion, area)) = provinces::match_province(query) else {
        return Ok(ConquerOutcome::UnknownTerritory { query: query.trim().to_string() });
    };
    let repel_roll = rng.random_bool(0.25);
    store.transaction(|tx| {
        let Some(mut civ) = civ_from(tx, user_id)? else {
            return Ok(ConquerOutcome::NoCivilization);
        };
        let owned = owned_territory_names(&civ);
        if owned.iter().any(|t| t == territory) {
            return Ok(ConquerOutcome::AlreadyOwnedByYou { territory: territory.into() });
        }
        let terr_doc = tx.get(TERRITORIES, territory)?;
        let prev_owner = terr_doc
            .as_ref()
            .and_then(|d| d.get("owner_id"))
            .and_then(Value::as_str)
            .filter(|o| !o.is_empty())
            .map(str::to_string);
        if let Some(owner) = &prev_owner {
            if owner != user_id {
                let owner_name = civ_from(tx, owner)?
                    .map(|c| c.display_name())
                    .unwrap_or_else(|| "another civilization".to_string());
                return Ok(ConquerOutcome::AlreadyOwned {
                    territory: territory.into(),
                    owner_name,
                });
            }
            return Ok(ConquerOutcome::AlreadyOwnedByYou { territory: territory.into() });
        }

        // Overseas: owned continents non-empty and target continent not
        // among them (Python _is_overseas).
        let owned_continents: Vec<&str> = owned
            .iter()
            .filter_map(|t| {
                provinces::PROVINCES
                    .iter()
                    .find(|(name, _, _)| name == t)
                    .and_then(|(_, sub, _)| provinces::continent_of(sub))
            })
            .collect();
        let target_continent = provinces::continent_of(subregion);
        let overseas = !owned_continents.is_empty()
            && !target_continent.map(|c| owned_continents.contains(&c)).unwrap_or(false);
        let navy_doc = tx.get("navy", user_id)?;
        let air_doc = tx.get("airforce", user_id)?;
        let has_navy = has_units(navy_doc.as_ref(), &["frigate", "destroyer", "battleship", "aircraft_carrier", "submarine"]);
        let has_air = has_units(air_doc.as_ref(), &["fighter", "attacker", "bomber"]);
        if overseas && !has_navy {
            return Ok(ConquerOutcome::OverseasNoNavy { territory: territory.into() });
        }

        // Costs: Python expand formula.
        let province_count = provinces::PROVINCES
            .iter()
            .filter(|(_, sub, _)| *sub == subregion)
            .count() as i64;
        let cost_multiplier = ((area as f64 / 1000.0).sqrt()).min(20.0);
        let base = Resources {
            gold: 300 + 100 / province_count.max(1),
            food: 100 + 50 / province_count.max(1),
            wood: 20 + 10 / province_count.max(1),
            stone: 20 + 10 / province_count.max(1),
            ..Default::default()
        };
        let scale = |v: i64| (v as f64 * cost_multiplier * 0.75) as i64;
        let mut cost = Resources {
            gold: scale(base.gold),
            food: scale(base.food),
            wood: scale(base.wood),
            stone: scale(base.stone),
            ..Default::default()
        };
        let mut soldier_cost = base_soldier_cost(area);
        // Reductions (Python _apply_expansion_reductions).
        let (reduction, reduction_reason) = if overseas {
            (0.75, "🛳️ Navy (25% off – overseas)")
        } else if has_air {
            (0.5, "✈️ Airforce (50% off – land)")
        } else if has_navy {
            (0.75, "🛳️ Navy (25% off – land)")
        } else {
            (1.0, "No reduction (land)")
        };
        if reduction != 1.0 {
            let red = |v: i64| ((v as f64 * reduction).round() as i64).max(1);
            cost = Resources {
                gold: red(cost.gold),
                food: red(cost.food),
                wood: red(cost.wood),
                stone: red(cost.stone),
                ..Default::default()
            };
            soldier_cost = red(soldier_cost);
        }
        if !owned.is_empty() {
            let scale_factor = 1.0 + owned.len() as f64 * 0.05;
            let up = |v: i64| ((v as f64 * scale_factor) as i64).max(1);
            cost = Resources {
                gold: up(cost.gold),
                food: up(cost.food),
                wood: up(cost.wood),
                stone: up(cost.stone),
                ..Default::default()
            };
            soldier_cost = up(soldier_cost);
        }

        // Repel roll comes before the afford check in Python; the 30%
        // loss is spent transactionally here (clamped at balances —
        // Python spend_resources fails silently if unaffordable, then
        // still deducts soldiers; clamping is the sane equivalent).
        if repel_roll {
            let lost = Resources {
                gold: (cost.gold as f64 * 0.3) as i64,
                food: (cost.food as f64 * 0.3) as i64,
                wood: (cost.wood as f64 * 0.3) as i64,
                stone: (cost.stone as f64 * 0.3) as i64,
                ..Default::default()
            };
            let lost_soldiers = ((soldier_cost as f64 * 0.3) as i64).max(1);
            civ.resources.gold = (civ.resources.gold - lost.gold).max(0);
            civ.resources.food = (civ.resources.food - lost.food).max(0);
            civ.resources.wood = (civ.resources.wood - lost.wood).max(0);
            civ.resources.stone = (civ.resources.stone - lost.stone).max(0);
            civ.military.soldiers = (civ.military.soldiers - lost_soldiers).max(0);
            civ.last_active = Some(format_iso_utc(now));
            put_civ(tx, user_id, &civ)?;
            return Ok(ConquerOutcome::Repelled {
                territory: territory.into(),
                lost,
                lost_soldiers,
            });
        }

        if civ.resources.gold < cost.gold
            || civ.resources.food < cost.food
            || civ.resources.wood < cost.wood
            || civ.resources.stone < cost.stone
        {
            return Ok(ConquerOutcome::CannotAfford {
                territory: territory.into(),
                cost,
                soldier_cost,
            });
        }
        if civ.military.soldiers < soldier_cost {
            return Ok(ConquerOutcome::NotEnoughSoldiers {
                territory: territory.into(),
                needed: soldier_cost,
                have: civ.military.soldiers,
            });
        }

        // Pay + transfer ownership + history, one transaction
        // (Python conquer_territory + update_territory land_size).
        civ.resources.gold -= cost.gold;
        civ.resources.food -= cost.food;
        civ.resources.wood -= cost.wood;
        civ.resources.stone -= cost.stone;
        civ.military.soldiers -= soldier_cost;
        civ.territory.land_size += area;
        civ.owned_territories.push(json!(territory));
        civ.last_active = Some(format_iso_utc(now));
        put_civ(tx, user_id, &civ)?;
        let now_iso = format_iso_utc(now);
        tx.put(
            TERRITORIES,
            territory,
            &json!({
                "owner_id": user_id,
                "conquered_at": now_iso,
                "previous_owner": prev_owner,
            }),
        )?;
        // Python uses an auto-id; synthesize a unique one.
        let history_id = format!(
            "rs-{}-{}-{}",
            now,
            user_id,
            territory.to_lowercase().replace(' ', "-")
        );
        tx.put(
            "territory_history",
            &history_id,
            &json!({
                "user_id": user_id,
                "territory_name": territory,
                "action": "conquered",
                "claimed_at": now_iso,
            }),
        )?;
        Ok(ConquerOutcome::Conquered {
            territory: territory.into(),
            area,
            cost,
            soldier_cost,
            reduction_reason: reduction_reason.to_string(),
            overseas,
        })
    })
}
