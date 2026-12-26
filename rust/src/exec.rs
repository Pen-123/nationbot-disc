//! `--exec` JSON protocol: the Python bot (gateway process) routes
//! supported prefix commands here when a guild enables Rust mode
//! (`/rust`, admin-only, experimental). One invocation = one command.
//!
//! stdout is exactly one JSON object:
//! ```json
//! {"ok": true, "title": "...", "description": "...",
//!  "fields": [{"name": "...", "value": "...", "inline": true}],
//!  "error_kind": null, "fallback_safe": false}
//! ```
//! Exit 0 for every game outcome (including cooldown / no civ:
//! `ok=false`, `error_kind="game_..."`, `fallback_safe=false` — Python
//! must NOT re-run the command, Rust already decided). Nonzero only for
//! infra errors (`error_kind="infra_..."`, `fallback_safe=true` — nothing
//! was written, Python may safely run its own implementation).

use crate::db::SqliteStore;
use crate::game::{self, AttackOutcome, GatherOutcome};
use rand::Rng;
use serde::Serialize;

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ExecField {
    pub name: String,
    pub value: String,
    pub inline: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ExecResponse {
    pub ok: bool,
    pub title: String,
    pub description: String,
    pub fields: Vec<ExecField>,
    pub error_kind: Option<String>,
    /// True only when nothing was executed/written and the caller may
    /// safely fall back to the Python implementation.
    pub fallback_safe: bool,
}

impl ExecResponse {
    fn ok(title: &str, description: String) -> Self {
        Self {
            ok: true,
            title: title.to_string(),
            description,
            fields: Vec::new(),
            error_kind: None,
            fallback_safe: false,
        }
    }

    fn game_error(kind: &str, title: &str, description: String) -> Self {
        Self {
            ok: false,
            title: title.to_string(),
            description,
            fields: Vec::new(),
            error_kind: Some(format!("game_{kind}")),
            fallback_safe: false,
        }
    }

    pub fn infra_error(kind: &str, description: String) -> Self {
        Self {
            ok: false,
            title: "🦀 Rust engine unavailable".to_string(),
            description,
            fields: Vec::new(),
            error_kind: Some(format!("infra_{kind}")),
            fallback_safe: true,
        }
    }

    fn field(mut self, name: &str, value: String, inline: bool) -> Self {
        self.fields.push(ExecField {
            name: name.to_string(),
            value,
            inline,
        });
        self
    }
}

pub const SUPPORTED: [&str; 6] = ["status", "gather", "leaderboard", "lb", "map", "attack"];

fn fmt(n: i64) -> String {
    let sign = if n < 0 { "-" } else { "" };
    let digits = n.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(ch);
    }
    format!("{sign}{out}")
}

/// Run one routed command against the store. Game outcomes (including
/// errors like cooldown) return `Ok(response)`; only store/infra
/// failures return `Err`, which the caller maps to an infra response —
/// note a failed transaction rolls back, so that is fallback-safe too.
pub fn run_exec<R: Rng>(
    store: &SqliteStore,
    command: &str,
    user_id: &str,
    target_id: Option<&str>,
    now: i64,
    rng: &mut R,
) -> anyhow::Result<ExecResponse> {
    let response = match command {
        "status" => match game::status(store, user_id)? {
            Some(report) => {
                let c = &report.civ;
                ExecResponse::ok(
                    &format!("🏛️ {}", c.display_name()),
                    format!("⚡ Power: **{}**", fmt(report.power)),
                )
                .field(
                    "Resources",
                    format!(
                        "🪙 {} gold · 🌾 {} food\n🪵 {} wood · 🪨 {} stone",
                        fmt(c.resources.gold),
                        fmt(c.resources.food),
                        fmt(c.resources.wood),
                        fmt(c.resources.stone)
                    ),
                    true,
                )
                .field(
                    "Nation",
                    format!(
                        "👥 {} citizens (happiness {})\n🪖 {} soldiers · 🕵️ {} spies · 🔬 tech {}",
                        fmt(c.population.citizens),
                        c.population.happiness,
                        fmt(c.military.soldiers),
                        fmt(c.military.spies),
                        c.military.tech_level
                    ),
                    true,
                )
                .field(
                    "Territory",
                    format!(
                        "🗺️ {} land · {} territories",
                        fmt(c.territory.land_size),
                        c.owned_territories.len()
                    ),
                    false,
                )
            }
            None => ExecResponse::game_error(
                "no_civilization",
                "❌ No civilization",
                "You need to start a civilization first! Use `.start` (Python).".to_string(),
            ),
        },
        "gather" => match game::gather(store, user_id, now, rng)? {
            GatherOutcome::Gathered(g) => ExecResponse::ok(
                "🔍 Gather",
                format!(
                    "Your scouts return with: 🪙 {} gold · 🌾 {} food · 🪵 {} wood · 🪨 {} stone",
                    fmt(g.gold),
                    fmt(g.food),
                    fmt(g.wood),
                    fmt(g.stone)
                ),
            ),
            GatherOutcome::NothingFound => ExecResponse::ok(
                "🔍 Gather",
                "Your scouts searched but found nothing of value this time.".to_string(),
            ),
            GatherOutcome::OnCooldown { retry_in_secs } => ExecResponse::game_error(
                "cooldown",
                "⏳ Gather on cooldown",
                format!("Try again in {retry_in_secs}s."),
            ),
            GatherOutcome::NoCivilization => ExecResponse::game_error(
                "no_civilization",
                "❌ No civilization",
                "You need to start a civilization first! Use `.start` (Python).".to_string(),
            ),
        },
        "leaderboard" | "lb" => {
            let rows = game::leaderboard(store, 10)?;
            if rows.is_empty() {
                ExecResponse::ok("🏆 Leaderboard", "No civilizations yet.".to_string())
            } else {
                let mut desc = String::new();
                for (i, (_, civ, power)) in rows.iter().enumerate() {
                    desc.push_str(&format!(
                        "{}. {} — ⚡ {}\n",
                        i + 1,
                        civ.display_name(),
                        fmt(*power)
                    ));
                }
                ExecResponse::ok("🏆 Leaderboard", desc.trim_end().to_string())
            }
        }
        "map" => {
            let summary = game::map_summary(store, 10)?;
            let mut desc = format!(
                "{}/{} territories claimed",
                summary.claimed, summary.total_territories
            );
            if summary.top_owners.is_empty() {
                desc.push_str("\nNo territory is claimed yet.");
            }
            for (name, count) in &summary.top_owners {
                desc.push_str(&format!("\n• {name}: {count} territories"));
            }
            ExecResponse::ok("🗺️ World Map", desc)
        }
        "attack" => {
            let Some(target) = target_id.filter(|t| !t.is_empty()) else {
                return Ok(ExecResponse::game_error(
                    "missing_target",
                    "❌ Attack",
                    "Usage: `.attack @player`".to_string(),
                ));
            };
            match game::attack(store, user_id, target, now, rng)? {
                AttackOutcome::Victory {
                    gold_looted,
                    defender_soldiers_lost,
                } => ExecResponse::ok(
                    "⚔️ Victory!",
                    format!(
                        "Looted 🪙 {} gold; the defender lost {} soldiers.",
                        fmt(gold_looted),
                        fmt(defender_soldiers_lost)
                    ),
                ),
                AttackOutcome::Defeat {
                    attacker_soldiers_lost,
                } => ExecResponse::ok(
                    "💀 Defeat",
                    format!("You lost {} soldiers.", fmt(attacker_soldiers_lost)),
                ),
                AttackOutcome::OnCooldown { retry_in_secs } => ExecResponse::game_error(
                    "cooldown",
                    "⏳ Attack on cooldown",
                    format!("Try again in {retry_in_secs}s."),
                ),
                AttackOutcome::NoCivilization => ExecResponse::game_error(
                    "no_civilization",
                    "❌ No civilization",
                    "You need a civilization first! Use `.start` (Python).".to_string(),
                ),
                AttackOutcome::TargetNotFound => ExecResponse::game_error(
                    "target_not_found",
                    "❌ Attack",
                    "That player has no civilization.".to_string(),
                ),
                AttackOutcome::SelfAttack => ExecResponse::game_error(
                    "self_attack",
                    "❌ Attack",
                    "You cannot attack yourself.".to_string(),
                ),
                AttackOutcome::NoSoldiers => ExecResponse::game_error(
                    "no_soldiers",
                    "❌ Attack",
                    "You have no soldiers. Recruit some first (`.recruit`, Python).".to_string(),
                ),
            }
        }
        other => ExecResponse::infra_error(
            "unsupported_command",
            format!("Rust engine does not support `{other}` yet."),
        ),
    };
    Ok(response)
}

#[derive(Debug, Clone, PartialEq)]
pub struct ExecArgs {
    pub command: String,
    pub user_id: String,
    pub guild_id: Option<String>,
    pub target_id: Option<String>,
}

/// Parse `--exec <command> --user-id <id> [--guild-id <id>]
/// [--target-id <id>]` (the part after `--exec`).
pub fn parse_exec_args(args: &[String]) -> Result<ExecArgs, String> {
    let mut command: Option<String> = None;
    let mut user_id: Option<String> = None;
    let mut guild_id: Option<String> = None;
    let mut target_id: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--user-id" | "--guild-id" | "--target-id" => {
                let flag = args[i].clone();
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| format!("{flag} needs a value"))?
                    .clone();
                match flag.as_str() {
                    "--user-id" => user_id = Some(value),
                    "--guild-id" => guild_id = Some(value),
                    _ => target_id = Some(value),
                }
                i += 2;
            }
            other if !other.starts_with("--") && command.is_none() => {
                command = Some(other.to_lowercase());
                i += 1;
            }
            other => return Err(format!("unexpected argument: {other}")),
        }
    }
    Ok(ExecArgs {
        command: command.ok_or("missing command")?,
        user_id: user_id.ok_or("missing --user-id")?,
        guild_id,
        target_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DocumentStore;
    use crate::models::Civilization;
    use rand::SeedableRng;

    fn seeded() -> SqliteStore {
        let store = SqliteStore::in_memory().unwrap();
        let mut france = Civilization::new("Napoleonic France");
        france.resources.gold = 12_400;
        france.military.soldiers = 320;
        let mut rome = Civilization::new("Roman Empire");
        rome.resources.gold = 9_800;
        rome.military.soldiers = 410;
        for (id, civ) in [("111", &france), ("222", &rome)] {
            store
                .put(game::CIVS, id, &serde_json::to_value(civ).unwrap())
                .unwrap();
        }
        store
            .put(
                game::TERRITORIES,
                "France",
                &serde_json::json!({"owner_id": "111"}),
            )
            .unwrap();
        store
    }

    fn rng() -> rand::rngs::StdRng {
        rand::rngs::StdRng::seed_from_u64(42)
    }

    #[test]
    fn exec_status_json_shape() {
        let store = seeded();
        let resp = run_exec(&store, "status", "111", None, 1_000, &mut rng()).unwrap();
        assert!(resp.ok);
        assert!(!resp.fallback_safe);
        assert!(resp.error_kind.is_none());
        let json = serde_json::to_value(&resp).unwrap();
        assert_eq!(json["ok"], true);
        assert!(json["title"].as_str().unwrap().contains("Napoleonic France"));
        assert_eq!(json["fields"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn exec_no_civ_is_game_error_no_fallback() {
        let store = seeded();
        let resp = run_exec(&store, "status", "999", None, 1_000, &mut rng()).unwrap();
        assert!(!resp.ok);
        assert_eq!(resp.error_kind.as_deref(), Some("game_no_civilization"));
        assert!(!resp.fallback_safe);
    }

    #[test]
    fn exec_gather_then_cooldown() {
        let store = seeded();
        let first = run_exec(&store, "gather", "111", None, 10_000, &mut rng()).unwrap();
        assert!(first.ok, "{first:?}");
        let second = run_exec(&store, "gather", "111", None, 10_000, &mut rng()).unwrap();
        assert!(!second.ok);
        assert_eq!(second.error_kind.as_deref(), Some("game_cooldown"));
        assert!(!second.fallback_safe);
    }

    #[test]
    fn exec_leaderboard_map_attack() {
        let store = seeded();
        let lb = run_exec(&store, "lb", "111", None, 1_000, &mut rng()).unwrap();
        assert!(lb.ok && lb.description.contains("Napoleonic France"));
        let map = run_exec(&store, "map", "111", None, 1_000, &mut rng()).unwrap();
        assert!(map.ok && map.description.contains("1/1"));
        let atk = run_exec(&store, "attack", "111", Some("222"), 1_000, &mut rng()).unwrap();
        assert!(atk.ok, "{atk:?}");
        let missing = run_exec(&store, "attack", "111", None, 1_000, &mut rng()).unwrap();
        assert_eq!(missing.error_kind.as_deref(), Some("game_missing_target"));
        let self_atk =
            run_exec(&store, "attack", "111", Some("111"), 1_000, &mut rng()).unwrap();
        assert_eq!(self_atk.error_kind.as_deref(), Some("game_self_attack"));
    }

    #[test]
    fn exec_unsupported_is_infra_fallback_safe() {
        let store = seeded();
        let resp = run_exec(&store, "tax", "111", None, 1_000, &mut rng()).unwrap();
        assert!(!resp.ok && resp.fallback_safe);
        assert_eq!(
            resp.error_kind.as_deref(),
            Some("infra_unsupported_command")
        );
    }

    #[test]
    fn parse_args() {
        let args: Vec<String> = ["attack", "--user-id", "111", "--guild-id", "5",
            "--target-id", "222"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let parsed = parse_exec_args(&args).unwrap();
        assert_eq!(parsed.command, "attack");
        assert_eq!(parsed.user_id, "111");
        assert_eq!(parsed.target_id.as_deref(), Some("222"));
        assert!(parse_exec_args(&["status".to_string()]).is_err());
    }
}
