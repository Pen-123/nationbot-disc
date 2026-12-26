//! Typed models mirroring the Python/Firestore civilization document shape
//! (see `bot/database.py::create_civilization` in the Python bot).
//!
//! Every struct keeps unknown fields in a flattened `extra` map so a
//! read-modify-write from Rust never drops fields the Python bot owns
//! (wonders, cards, hyper items, ...). Missing fields default like the
//! Python `setdefault` calls in `get_all_civilizations`.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Resources {
    #[serde(default)]
    pub gold: i64,
    #[serde(default)]
    pub food: i64,
    #[serde(default)]
    pub wood: i64,
    #[serde(default)]
    pub stone: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Resources {
    pub fn total(&self) -> i64 {
        // Python power uses sum(resources.values()) — extra resource
        // keys count too.
        self.gold
            + self.food
            + self.wood
            + self.stone
            + self
                .extra
                .values()
                .map(|v| v.as_i64().unwrap_or(0))
                .sum::<i64>()
    }
    pub fn add(&mut self, other: &Resources) {
        self.gold += other.gold;
        self.food += other.food;
        self.wood += other.wood;
        self.stone += other.stone;
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Population {
    #[serde(default = "default_citizens")]
    pub citizens: i64,
    #[serde(default = "default_happiness")]
    pub happiness: i64,
    #[serde(default)]
    pub hunger: i64,
    #[serde(default)]
    pub employed: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_citizens() -> i64 {
    100
}
fn default_happiness() -> i64 {
    50
}

impl Default for Population {
    fn default() -> Self {
        Self {
            citizens: default_citizens(),
            happiness: default_happiness(),
            hunger: 0,
            employed: 50,
            extra: Map::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Military {
    #[serde(default = "default_soldiers")]
    pub soldiers: i64,
    #[serde(default = "default_spies")]
    pub spies: i64,
    #[serde(default = "default_tech")]
    pub tech_level: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_soldiers() -> i64 {
    10
}
fn default_spies() -> i64 {
    2
}
fn default_tech() -> i64 {
    1
}

impl Default for Military {
    fn default() -> Self {
        Self {
            soldiers: default_soldiers(),
            spies: default_spies(),
            tech_level: default_tech(),
            extra: Map::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Territory {
    #[serde(default = "default_land")]
    pub land_size: i64,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

fn default_land() -> i64 {
    1000
}

impl Default for Territory {
    fn default() -> Self {
        Self {
            land_size: default_land(),
            extra: Map::new(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Civilization {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub ideology: Option<String>,
    #[serde(default)]
    pub resources: Resources,
    #[serde(default)]
    pub population: Population,
    #[serde(default)]
    pub military: Military,
    #[serde(default)]
    pub territory: Territory,
    #[serde(default)]
    pub discord_username: Option<String>,
    #[serde(default)]
    pub discord_display_name: Option<String>,
    #[serde(default)]
    pub owned_territories: Vec<Value>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub last_active: Option<String>,
    /// Everything else the Python bot stores (bonuses, hyper_items, cards,
    /// wonders, job, region, ...) — preserved verbatim on write-back.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl Civilization {
    pub fn new(name: &str) -> Self {
        Self {
            name: name.to_string(),
            resources: Resources {
                gold: 500,
                food: 300,
                wood: 100,
                stone: 100,
                extra: Map::new(),
            },
            ..Default::default()
        }
    }

    /// Employment rate as a percentage, mirroring the Python helper usage
    /// in `.gather` (`get_employment_rate(user_id) / 100`).
    pub fn employment_rate(&self) -> f64 {
        if self.population.citizens <= 0 {
            return 0.0;
        }
        self.population.employed as f64 / self.population.citizens as f64 * 100.0
    }

    /// Owned wonder ids (valid ones, deduped, WONDERS order) from the
    /// Python-owned `wonders` field — `bot/wonders.py::owned_ids`.
    pub fn wonder_ids(&self) -> Vec<&'static str> {
        let raw: Vec<&str> = self
            .extra
            .get("wonders")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        WONDER_BUFFS
            .iter()
            .map(|(id, _)| *id)
            .filter(|id| raw.contains(id))
            .collect()
    }

    /// Stacked wonder buffs — `bot/wonders.py::wonder_buffs`.
    pub fn wonder_buffs(&self) -> WonderBuffs {
        let mut total = WonderBuffs::default();
        for id in self.wonder_ids() {
            if let Some((_, buff)) = WONDER_BUFFS.iter().find(|(w, _)| *w == id) {
                total.gather_pct += buff.gather_pct;
                total.tax_pct += buff.tax_pct;
                total.happiness_points += buff.happiness_points;
                total.power_pct += buff.power_pct;
                total.quest_pct += buff.quest_pct;
            }
        }
        total
    }

    /// Power with no prestige points (wonder buffs included).
    pub fn power(&self) -> i64 {
        self.power_with(0)
    }

    /// Power score: exact Python `CivilizationManager.power_from_civ`,
    /// including wonder happiness/power buffs and the prestige buff
    /// (+1%/point, capped at +25 — `bot/prestige.py::prestige_pct`).
    /// Pure: callers fetch prestige points from the store.
    pub fn power_with(&self, prestige_points: i64) -> i64 {
        let buffs = self.wonder_buffs();
        let resource_power = self.resources.total() / 25;
        let population_power = self.population.citizens;
        let military_power = self.military.soldiers * 3 + self.military.spies * 5;
        let tech_power = self.military.tech_level * 50;
        let territory_power = self.territory.land_size / 500;
        let happiness_power = (self.population.happiness + buffs.happiness_points).max(0);
        let defense_bonus = self
            .extra
            .get("bonuses")
            .and_then(|b| b.get("defense_strength"))
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let total = resource_power
            + population_power
            + military_power
            + tech_power
            + territory_power
            + happiness_power;
        (total as f64
            * (1.0
                + (defense_bonus + buffs.power_pct as f64 + prestige_pct(prestige_points) as f64)
                    / 100.0)) as i64
    }

    pub fn display_name(&self) -> String {
        match &self.discord_username {
            Some(u) if !u.is_empty() => format!("{} (@{})", self.name, u),
            _ => self.name.clone(),
        }
    }
}

/// A document in the `territories` collection: id is the territory name.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TerritoryDoc {
    #[serde(default)]
    pub owner_id: Option<String>,
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Stacked wonder buff totals (`bot/wonders.py::BUFF_KEYS`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct WonderBuffs {
    pub gather_pct: i64,
    pub tax_pct: i64,
    pub happiness_points: i64,
    pub power_pct: i64,
    pub quest_pct: i64,
}

/// The 8 wonders' buffs, verbatim from `bot/wonders.py::WONDERS`
/// (costs/names live in Python; Rust only needs the buff math).
pub const WONDER_BUFFS: [(&str, WonderBuffs); 8] = [
    ("hanging_gardens", WonderBuffs { gather_pct: 0, tax_pct: 0, happiness_points: 10, power_pct: 0, quest_pct: 0 }),
    ("great_pyramid", WonderBuffs { gather_pct: 0, tax_pct: 0, happiness_points: 0, power_pct: 15, quest_pct: 0 }),
    ("colossus", WonderBuffs { gather_pct: 20, tax_pct: 0, happiness_points: 0, power_pct: 0, quest_pct: 0 }),
    ("lighthouse", WonderBuffs { gather_pct: 0, tax_pct: 20, happiness_points: 0, power_pct: 0, quest_pct: 0 }),
    ("great_library", WonderBuffs { gather_pct: 0, tax_pct: 0, happiness_points: 0, power_pct: 0, quest_pct: 25 }),
    ("statue_of_zeus", WonderBuffs { gather_pct: 0, tax_pct: 0, happiness_points: 10, power_pct: 10, quest_pct: 0 }),
    ("mausoleum", WonderBuffs { gather_pct: 0, tax_pct: 0, happiness_points: 0, power_pct: 20, quest_pct: 0 }),
    ("orbital_spire", WonderBuffs { gather_pct: 10, tax_pct: 10, happiness_points: 5, power_pct: 10, quest_pct: 10 }),
];

/// `bot/wonders.py::scale` / `bot/prestige.py::apply_prestige`:
/// apply a +% buff, floored, never negative.
pub fn scale_pct(amount: i64, pct: i64) -> i64 {
    if pct == 0 {
        return amount;
    }
    ((amount as f64 * (1.0 + pct as f64 / 100.0)) as i64).max(0)
}

/// `bot/prestige.py::prestige_pct`: +1% per point, capped at +25.
pub fn prestige_pct(points: i64) -> i64 {
    points.clamp(0, 25)
}
