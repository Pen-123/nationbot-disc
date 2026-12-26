//! Core game operations, implemented for real against the document store.
//! Numbers mirror the Python bot (`bot/config.py`, `bot/commands/economy.py`)
//! wherever the prototype overlaps it.

use crate::db::{DocumentStore, SqliteStore, Tx};
use crate::models::{Civilization, Resources, TerritoryDoc};
use crate::timeutil::{format_iso_utc, parse_iso_utc};
use anyhow::Result;
use rand::Rng;
use serde_json::{json, Value};
use std::collections::HashMap;

// ---- Balance constants mirrored from bot/config.py ----
pub const GATHER_COOLDOWN_SECS: i64 = 60; // COOLDOWNS["gather"] = 1 minute
pub const ATTACK_COOLDOWN_SECS: i64 = 120; // COOLDOWNS["attack"] = 2 minutes
pub const GATHER_CHANCE: f64 = 0.6; // ECONOMY["gather_chance"]
pub const GATHER_BASE_MIN: i64 = 5; // ECONOMY["gather_base_min"]
pub const GATHER_BASE_MAX: i64 = 20; // ECONOMY["gather_base_max"]
pub const GATHER_EMPLOYMENT_COEFF: f64 = 0.4;
pub const GATHER_CAP: i64 = 500_000; // CAPS["gather"]

pub const CIVS: &str = "civilizations";
pub const TERRITORIES: &str = "territories";

fn cooldown_collection(user_id: &str) -> String {
    format!("civilizations/{user_id}/cooldowns")
}

/// Seconds remaining on a cooldown, or 0 if ready. Reads the same
/// subcollection document the Python bot writes.
fn cooldown_remaining(get: impl Fn(&str, &str) -> Result<Option<Value>>,
                      user_id: &str, command: &str, cooldown_secs: i64, now: i64) -> Result<i64> {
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

pub fn get_civ(store: &dyn DocumentStore, user_id: &str) -> Result<Option<Civilization>> {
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

/// `.status` data assembly: the civ plus derived power.
#[derive(Debug, Clone)]
pub struct StatusReport {
    pub user_id: String,
    pub civ: Civilization,
    pub power: i64,
}

pub fn status(store: &dyn DocumentStore, user_id: &str) -> Result<Option<StatusReport>> {
    Ok(get_civ(store, user_id)?.map(|civ| StatusReport {
        user_id: user_id.to_string(),
        power: civ.power(),
        civ,
    }))
}

impl StatusReport {
    pub fn render(&self) -> String {
        let c = &self.civ;
        format!(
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
        )
    }
}

/// Territory modifier from Python `bot/utils.py::get_territory_modifier`.
pub fn territory_modifier(land_size: i64) -> f64 {
    if land_size <= 0 {
        return 1.0;
    }
    let factor = 0.8 * (land_size as f64 / 1000.0 + 1.0).log10();
    (1.0 + factor).min(3.0)
}

/// Pure gather roll (seedable RNG for tests), mirroring the Python formula:
/// per resource, 60% chance of base 5–20 scaled by employment, territory
/// and tech multipliers, capped. Wonder/prestige/luck modifiers are
/// Python-side extras not yet ported (see README).
pub fn roll_gather<R: Rng>(civ: &Civilization, rng: &mut R) -> Resources {
    let employment_factor = 1.0 + (civ.employment_rate() / 100.0) * GATHER_EMPLOYMENT_COEFF;
    let territory_factor = territory_modifier(civ.territory.land_size);
    let tech_multiplier = 1.0 + civ.military.tech_level as f64 * 0.04;
    let mut gathered = Resources::default();
    for slot in [
        &mut gathered.gold,
        &mut gathered.wood,
        &mut gathered.stone,
        &mut gathered.food,
    ] {
        if rng.random_bool(GATHER_CHANCE) {
            let base = rng.random_range(GATHER_BASE_MIN..=GATHER_BASE_MAX);
            let amount =
                (base as f64 * employment_factor * territory_factor * tech_multiplier) as i64;
            *slot = amount.min((GATHER_CAP as f64 * tech_multiplier) as i64);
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

/// `.gather`: cooldown check + credit + cooldown write in ONE transaction,
/// so two simultaneous gathers cannot both pay out.
pub fn gather<R: Rng>(store: &SqliteStore, user_id: &str, now: i64, rng: &mut R) -> Result<GatherOutcome> {
    // Roll outside the transaction; the credit decision is re-checked inside.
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
            return Ok(GatherOutcome::OnCooldown {
                retry_in_secs: remaining,
            });
        }
        let gathered = roll_gather(&civ, rng);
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

/// `.leaderboard`: top civs by power, ties broken by name for stability.
pub fn leaderboard(store: &dyn DocumentStore, limit: usize) -> Result<Vec<(String, Civilization, i64)>> {
    let mut rows: Vec<(String, Civilization, i64)> = store
        .all(CIVS)?
        .into_iter()
        .filter_map(|(id, value)| {
            let civ: Civilization = serde_json::from_value(value).ok()?;
            let power = civ.power();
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

/// `.map` (text form): territory ownership summary. Image rendering from
/// `data/map_polygons.json` is a documented TODO; ownership data is real.
#[derive(Debug, Clone, PartialEq)]
pub struct MapSummary {
    pub total_territories: usize,
    pub claimed: usize,
    /// (owner display name, territory count), biggest first.
    pub top_owners: Vec<(String, usize)>,
}

pub fn map_summary(store: &dyn DocumentStore, top: usize) -> Result<MapSummary> {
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

/// Pure battle resolution: attacker wins when their power, scaled by a
/// 0.85–1.15 luck roll, beats the defender's. Deterministic given `roll`.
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
/// loots 5% of the loser's gold (capped 2,500, mirroring tribute bounds),
/// loser loses 10% of soldiers. Full Python war system (territory
/// capture, war score, battle reports) is not ported; see README.
pub fn attack<R: Rng>(
    store: &SqliteStore,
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
            return Ok(AttackOutcome::OnCooldown {
                retry_in_secs: remaining,
            });
        }
        if attacker.military.soldiers <= 0 {
            return Ok(AttackOutcome::NoSoldiers);
        }
        write_cooldown(tx, attacker_id, "attack", now)?;
        if battle_attacker_wins(attacker.power(), defender.power(), roll) {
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
            Ok(AttackOutcome::Defeat {
                attacker_soldiers_lost: lost,
            })
        }
    })
}
