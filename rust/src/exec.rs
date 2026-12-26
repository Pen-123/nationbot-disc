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
//!
//! Arguments beyond the target ride in `--args-json '<JSON array of
//! strings>'`: the raw remainder as one string for start/conquer
//! (multiword names), `["claim"]` or `[]` for daily. `--username` /
//! `--display-name` carry the author's Discord identity for `.start`.

use crate::db::Store;
use crate::game::{
    self, AttackOutcome, ConquerOutcome, DailyOutcome, GatherOutcome, StartOutcome, TaxOutcome,
    DAILY_REWARDS,
};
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

/// Exactly the routed set (mirrors Python `bot/engine.py`
/// SUPPORTED_COMMANDS). `lb` is the leaderboard alias.
pub const SUPPORTED: [&str; 12] = [
    "status",
    "gather",
    "leaderboard",
    "lb",
    "map",
    "attack",
    "start",
    "daily",
    "census",
    "tax",
    "overview",
    "conquer",
];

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

fn no_civ() -> ExecResponse {
    ExecResponse::game_error(
        "no_civilization",
        "❌ No civilization",
        "You need to start a civilization first! Use `.start <name>`.".to_string(),
    )
}

fn cooldown(cmd: &str, retry_in_secs: i64) -> ExecResponse {
    ExecResponse::game_error(
        "cooldown",
        &format!("⏳ {cmd} on cooldown"),
        format!("Try again in {retry_in_secs}s."),
    )
}

/// Everything one routed command needs besides the store/clock/RNG.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecContext {
    pub target_id: Option<String>,
    /// Raw string args (`--args-json`): start/conquer = [full rest],
    /// daily = ["claim"] or [].
    pub args: Vec<String>,
    pub username: Option<String>,
    pub display_name: Option<String>,
}

/// Run one routed command against the store. Game outcomes (including
/// errors like cooldown) return `Ok(response)`; only store/infra
/// failures return `Err`, which the caller maps to an infra response —
/// note a failed transaction rolls back, so that is fallback-safe too.
pub fn run_exec<R: Rng>(
    store: &Store,
    command: &str,
    user_id: &str,
    ctx: &ExecContext,
    now: i64,
    rng: &mut R,
) -> anyhow::Result<ExecResponse> {
    let response = match command {
        "status" => match game::status(store, user_id)? {
            Some(report) => {
                let c = &report.civ;
                let mut resp = ExecResponse::ok(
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
                );
                if report.prestige_points > 0 {
                    resp = resp.field(
                        "Prestige",
                        format!(
                            "🌟 {} pts (+{}% gather & power)",
                            report.prestige_points,
                            crate::models::prestige_pct(report.prestige_points)
                        ),
                        true,
                    );
                }
                let wonders = c.wonder_ids();
                if !wonders.is_empty() {
                    resp = resp.field(
                        "Wonders",
                        format!("🏛️ {}/8: {}", wonders.len(), wonders.join(", ")),
                        false,
                    );
                }
                resp
            }
            None => no_civ(),
        },
        "start" => {
            let name = ctx.args.first().map(String::as_str).unwrap_or("");
            match game::start(
                store,
                user_id,
                name,
                ctx.username.as_deref(),
                ctx.display_name.as_deref(),
                now,
                rng,
            )? {
                StartOutcome::Founded {
                    name,
                    event_text,
                    special_message,
                    hyper_item,
                    resources,
                    citizens,
                    happiness,
                } => {
                    let mut desc = event_text;
                    if !special_message.is_empty() {
                        desc.push_str(&format!("\n{special_message}"));
                    }
                    let mut resp = ExecResponse::ok(&format!("🏛️ The Founding of {name}"), desc)
                        .field(
                            "Starting resources",
                            format!(
                                "🪙 {} gold · 🌾 {} food · 🪵 {} wood · 🪨 {} stone\n\
                                 👥 {} citizens (happiness {}) · 🪖 10 soldiers · 🕵️ 2 spies",
                                fmt(resources.gold),
                                fmt(resources.food),
                                fmt(resources.wood),
                                fmt(resources.stone),
                                fmt(citizens),
                                happiness
                            ),
                            false,
                        );
                    if let Some(item) = hyper_item {
                        resp = resp.field(
                            "🎁 Rare Discovery!",
                            format!(
                                "Your scouts found a **{item}**! This powerful item unlocks special abilities."
                            ),
                            false,
                        );
                    }
                    resp.field(
                        "📋 Next Steps",
                        "Choose your government ideology with `.ideology <type>`\n\
                         Select your region with `.regions`\n\
                         View your status with `.status`"
                            .to_string(),
                        false,
                    )
                }
                StartOutcome::AlreadyExists { name } => ExecResponse::game_error(
                    "already_exists",
                    "❌ Already founded",
                    format!("You already have a civilization (**{name}**)! Use `.status` to view it."),
                ),
                StartOutcome::MissingName => ExecResponse::game_error(
                    "missing_name",
                    "❌ Start",
                    "Please provide a civilization name: `.start <civilization_name>`".to_string(),
                ),
            }
        }
        "daily" => {
            let claim = ctx
                .args
                .first()
                .map(|a| a.trim().eq_ignore_ascii_case("claim"))
                .unwrap_or(false);
            match game::daily(store, user_id, claim, now)? {
                DailyOutcome::Preview(info) => {
                    let calendar: Vec<String> = DAILY_REWARDS
                        .iter()
                        .enumerate()
                        .map(|(i, reward)| {
                            let day = i as i64 + 1;
                            let marker = if day < info.cycle_day {
                                "✅"
                            } else if day == info.cycle_day {
                                if info.claimed_today { "✅" } else { "🎁" }
                            } else {
                                "⬜"
                            };
                            format!("{marker} Day {day}: 🪙 {}", fmt(*reward))
                        })
                        .collect();
                    let desc = if info.claimed_today {
                        format!(
                            "✅ Already claimed today — your {}-day streak is safe until 00:00 UTC tomorrow.",
                            info.streak
                        )
                    } else if info.streak > 0 {
                        format!(
                            "🔥 {}-day streak (best {}). Claim today for 🪙 {} gold with `.daily claim`.",
                            info.streak,
                            info.best_streak,
                            fmt(info.reward_today)
                        )
                    } else {
                        format!(
                            "Claim today for 🪙 {} gold with `.daily claim` and start a streak!",
                            fmt(info.reward_today)
                        )
                    };
                    ExecResponse::ok("📅 Daily Login Streak", desc)
                        .field("7-day calendar", calendar.join("\n"), false)
                }
                DailyOutcome::Claimed { streak, best_streak, cycle_day, gold } => {
                    ExecResponse::ok(
                        "📅 Daily Login Streak",
                        format!(
                            "🎁 **Daily reward claimed:** +🪙 {} gold\n\
                             🔥 {}-day streak (cycle day {}/7, best {})",
                            fmt(gold),
                            streak,
                            cycle_day,
                            best_streak
                        ),
                    )
                }
                DailyOutcome::AlreadyClaimed { streak, .. } => ExecResponse::ok(
                    "📅 Daily Login Streak",
                    format!(
                        "✅ Already claimed today — your {streak}-day streak is safe until 00:00 UTC tomorrow."
                    ),
                ),
                DailyOutcome::NoCivilization => ExecResponse::game_error(
                    "no_civilization",
                    "❌ No civilization",
                    "You need to start a civilization first! Use `.start <name>`. Your streak won't be consumed."
                        .to_string(),
                ),
            }
        }
        "census" => match game::census(store, user_id)? {
            Some(report) => {
                let c = &report.civ;
                ExecResponse::ok(
                    "📊 National Census Report",
                    format!("Status of {}", c.name),
                )
                .field(
                    "💰 Resources",
                    format!(
                        "🪙 Gold: {}\n🌾 Food: {}\n🪵 Wood: {}\n🪨 Stone: {}",
                        fmt(c.resources.gold),
                        fmt(c.resources.food),
                        fmt(c.resources.wood),
                        fmt(c.resources.stone)
                    ),
                    true,
                )
                .field(
                    "👥 Population",
                    format!(
                        "👥 Citizens: {}\n💼 Employed: {}\n📈 Rate: {:.1}%\n😊 Happiness: {}%\n🍽️ Hunger: {}%",
                        fmt(c.population.citizens),
                        fmt(c.population.employed),
                        report.employment_rate,
                        c.population.happiness,
                        c.population.hunger
                    ),
                    true,
                )
            }
            None => no_civ(),
        },
        "tax" => match game::tax(store, user_id, now, rng)? {
            TaxOutcome::Collected {
                gold,
                happiness_cost,
                capped,
                population_loss,
                soldier_loss,
                riot,
            } => {
                let mut resp = ExecResponse::ok(
                    "💰 Tax Collection",
                    format!("Collected {} gold in taxes.", fmt(gold)),
                )
                .field("Social Cost", format!("😡 Happiness: {happiness_cost}"), true);
                if capped {
                    resp = resp.field(
                        "⚠️ Hard Cap",
                        format!("Tax capped at {} per collection.", fmt(game::TAX_CAP)),
                        false,
                    );
                }
                if population_loss > 0 {
                    resp = resp.field(
                        "💀 Population Loss",
                        format!("{} citizens emigrated!", fmt(population_loss)),
                        false,
                    );
                }
                if soldier_loss > 0 {
                    resp = resp.field(
                        "⚔️ Desertion",
                        format!("{} soldiers deserted!", fmt(soldier_loss)),
                        false,
                    );
                }
                if riot {
                    resp = resp.field("🔥 Tax Revolt", "Riots broke out!".to_string(), false);
                }
                resp
            }
            TaxOutcome::OnCooldown { retry_in_secs } => cooldown("Tax", retry_in_secs),
            TaxOutcome::NoCivilization => no_civ(),
        },
        "overview" => {
            let website = std::env::var("WEBSITE_URL").ok();
            match game::overview(store, user_id, website.as_deref())? {
                Some(report) => {
                    let desc = match &report.url {
                        Some(url) => format!(
                            "🌐 **{} overview:** {url}\nAnyone with the link can view the AI-generated country overview.",
                            report.civ_name
                        ),
                        None => format!(
                            "🌐 **{} overview** (website URL not configured — set WEBSITE_URL)",
                            report.civ_name
                        ),
                    };
                    let mut resp = ExecResponse::ok("🌐 Country Overview", desc)
                        .field(
                            "World",
                            format!(
                                "🏛️ {} civilizations\n🗺️ {}/{} territories claimed",
                                fmt(report.civ_count as i64),
                                fmt(report.territories_claimed as i64),
                                fmt(report.territories_total as i64)
                            ),
                            true,
                        )
                        .field(
                            "Totals",
                            format!(
                                "🪙 {} gold\n👥 {} citizens\n🪖 {} soldiers",
                                fmt(report.total_gold),
                                fmt(report.total_citizens),
                                fmt(report.total_soldiers)
                            ),
                            true,
                        );
                    if let Some((name, power)) = &report.top_civ {
                        resp = resp.field(
                            "Top civilization",
                            format!("👑 {name} — ⚡ {}", fmt(*power)),
                            false,
                        );
                    }
                    resp
                }
                None => no_civ(),
            }
        }
        "conquer" => {
            let query = ctx.args.first().map(String::as_str).unwrap_or("");
            match game::conquer(store, user_id, query, now, rng)? {
                ConquerOutcome::Conquered {
                    territory,
                    area,
                    cost,
                    soldier_cost,
                    reduction_reason,
                    overseas,
                } => ExecResponse::ok(
                    "🏹 Conquest Successful!",
                    format!("Your civilization has conquered **{territory}**!"),
                )
                .field(
                    "Cost",
                    format!(
                        "🪙 {} gold · 🌾 {} food · 🪵 {} wood · 🪨 {} stone\n⚔️ {} soldiers",
                        fmt(cost.gold),
                        fmt(cost.food),
                        fmt(cost.wood),
                        fmt(cost.stone),
                        fmt(soldier_cost)
                    ),
                    true,
                )
                .field("Area Added", format!("+{} km²", fmt(area)), true)
                .field("Reduction Applied", reduction_reason, false)
                .field(
                    "Overseas",
                    if overseas { "✅" } else { "❌" }.to_string(),
                    true,
                ),
                ConquerOutcome::Repelled { territory, lost, lost_soldiers } => {
                    ExecResponse::ok(
                        "🛡️ Expansion Repelled!",
                        format!("The defenders of **{territory}** have repelled your invasion!"),
                    )
                    .field(
                        "Lost Resources",
                        format!(
                            "🪙 {} gold · 🌾 {} food · 🪵 {} wood · 🪨 {} stone",
                            fmt(lost.gold),
                            fmt(lost.food),
                            fmt(lost.wood),
                            fmt(lost.stone)
                        ),
                        true,
                    )
                    .field("Lost Soldiers", format!("⚔️ {}", fmt(lost_soldiers)), true)
                }
                ConquerOutcome::MissingName => ExecResponse::game_error(
                    "missing_territory",
                    "❌ Conquer",
                    "Usage: `.conquer <territory>` (e.g. `.conquer France`)".to_string(),
                ),
                ConquerOutcome::UnknownTerritory { query } => ExecResponse::game_error(
                    "unknown_territory",
                    "❌ Conquer",
                    format!("Unknown country: `{query}`."),
                ),
                ConquerOutcome::AlreadyOwnedByYou { territory } => ExecResponse::game_error(
                    "already_owned",
                    "❌ Conquer",
                    format!("You already own **{territory}**."),
                ),
                ConquerOutcome::AlreadyOwned { territory, owner_name } => {
                    ExecResponse::game_error(
                        "already_owned",
                        "❌ Conquer",
                        format!("**{territory}** is already owned by **{owner_name}**."),
                    )
                }
                ConquerOutcome::OverseasNoNavy { territory } => ExecResponse::game_error(
                    "overseas_no_navy",
                    "❌ Conquer",
                    format!("**{territory}** is overseas! You need a navy to expand there."),
                ),
                ConquerOutcome::CannotAfford { territory, cost, soldier_cost } => {
                    ExecResponse::game_error(
                        "cannot_afford",
                        "❌ Conquer",
                        format!(
                            "Cannot afford to claim **{territory}**. Requires: 🪙 {} gold, 🌾 {} food, 🪵 {} wood, 🪨 {} stone, ⚔️ {} soldiers.",
                            fmt(cost.gold),
                            fmt(cost.food),
                            fmt(cost.wood),
                            fmt(cost.stone),
                            fmt(soldier_cost)
                        ),
                    )
                }
                ConquerOutcome::NotEnoughSoldiers { territory, needed, have } => {
                    ExecResponse::game_error(
                        "not_enough_soldiers",
                        "❌ Conquer",
                        format!(
                            "You need at least {} soldiers to claim **{territory}**! You have {}.",
                            fmt(needed),
                            fmt(have)
                        ),
                    )
                }
                ConquerOutcome::NoCivilization => no_civ(),
            }
        }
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
            GatherOutcome::OnCooldown { retry_in_secs } => cooldown("Gather", retry_in_secs),
            GatherOutcome::NoCivilization => no_civ(),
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
            let Some(target) = ctx.target_id.as_deref().filter(|t| !t.is_empty()) else {
                return Ok(ExecResponse::game_error(
                    "missing_target",
                    "❌ Attack",
                    "Usage: `.attack @player`".to_string(),
                ));
            };
            match game::attack(store, user_id, target, now, rng)? {
                AttackOutcome::Victory { gold_looted, defender_soldiers_lost } => {
                    ExecResponse::ok(
                        "⚔️ Victory!",
                        format!(
                            "Looted 🪙 {} gold; the defender lost {} soldiers.",
                            fmt(gold_looted),
                            fmt(defender_soldiers_lost)
                        ),
                    )
                }
                AttackOutcome::Defeat { attacker_soldiers_lost } => ExecResponse::ok(
                    "💀 Defeat",
                    format!("You lost {} soldiers.", fmt(attacker_soldiers_lost)),
                ),
                AttackOutcome::OnCooldown { retry_in_secs } => cooldown("Attack", retry_in_secs),
                AttackOutcome::NoCivilization => no_civ(),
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
                    "You have no soldiers. Recruit some first (`.recruit`).".to_string(),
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
    pub ctx: ExecContext,
}

/// Parse `--exec <command> --user-id <id> [--guild-id <id>]
/// [--target-id <id>] [--args-json '<json array>']
/// [--username <name>] [--display-name <name>]` (the part after
/// `--exec`).
pub fn parse_exec_args(args: &[String]) -> Result<ExecArgs, String> {
    let mut command: Option<String> = None;
    let mut user_id: Option<String> = None;
    let mut guild_id: Option<String> = None;
    let mut ctx = ExecContext::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            flag @ ("--user-id" | "--guild-id" | "--target-id" | "--args-json" | "--username"
            | "--display-name") => {
                let value = args
                    .get(i + 1)
                    .ok_or_else(|| format!("{flag} needs a value"))?
                    .clone();
                match flag {
                    "--user-id" => user_id = Some(value),
                    "--guild-id" => guild_id = Some(value),
                    "--target-id" => ctx.target_id = Some(value),
                    "--username" => ctx.username = Some(value),
                    "--display-name" => ctx.display_name = Some(value),
                    "--args-json" => {
                        ctx.args = serde_json::from_str::<Vec<String>>(&value)
                            .map_err(|e| format!("--args-json is not a JSON string array: {e}"))?;
                    }
                    _ => unreachable!(),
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
        ctx,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{DocumentStore, PipelineTransport, SqliteStore, TursoStore};
    use crate::models::Civilization;
    use rand::SeedableRng;
    use serde_json::{json, Value};

    fn seeded() -> Store {
        let store = Store::Sqlite(SqliteStore::in_memory().unwrap());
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
            .put(game::TERRITORIES, "France", &json!({"owner_id": "111"}))
            .unwrap();
        store
    }

    fn rng() -> rand::rngs::StdRng {
        rand::rngs::StdRng::seed_from_u64(42)
    }

    fn ctx() -> ExecContext {
        ExecContext::default()
    }

    fn ctx_args(args: &[&str]) -> ExecContext {
        ExecContext {
            args: args.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn exec_status_json_shape() {
        let store = seeded();
        let resp = run_exec(&store, "status", "111", &ctx(), 1_000, &mut rng()).unwrap();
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
        let resp = run_exec(&store, "status", "999", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(!resp.ok);
        assert_eq!(resp.error_kind.as_deref(), Some("game_no_civilization"));
        assert!(!resp.fallback_safe);
    }

    #[test]
    fn exec_gather_then_cooldown() {
        let store = seeded();
        let first = run_exec(&store, "gather", "111", &ctx(), 10_000, &mut rng()).unwrap();
        assert!(first.ok, "{first:?}");
        let second = run_exec(&store, "gather", "111", &ctx(), 10_000, &mut rng()).unwrap();
        assert!(!second.ok);
        assert_eq!(second.error_kind.as_deref(), Some("game_cooldown"));
        assert!(!second.fallback_safe);
    }

    #[test]
    fn exec_leaderboard_map_attack() {
        let store = seeded();
        let lb = run_exec(&store, "lb", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(lb.ok && lb.description.contains("Napoleonic France"));
        let map = run_exec(&store, "map", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(map.ok && map.description.contains("1/1"));
        let atk_ctx = ExecContext { target_id: Some("222".into()), ..Default::default() };
        let atk = run_exec(&store, "attack", "111", &atk_ctx, 1_000, &mut rng()).unwrap();
        assert!(atk.ok, "{atk:?}");
        let missing = run_exec(&store, "attack", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert_eq!(missing.error_kind.as_deref(), Some("game_missing_target"));
        let self_ctx = ExecContext { target_id: Some("111".into()), ..Default::default() };
        let self_atk = run_exec(&store, "attack", "111", &self_ctx, 1_000, &mut rng()).unwrap();
        assert_eq!(self_atk.error_kind.as_deref(), Some("game_self_attack"));
    }

    #[test]
    fn exec_start_daily_census_tax_overview_conquer() {
        let store = seeded();
        // start: new user, ink name bonus, username stored.
        let start_ctx = ExecContext {
            args: vec!["Ink Empire".into()],
            username: Some("pen".into()),
            display_name: Some("Pen".into()),
            ..Default::default()
        };
        let founded = run_exec(&store, "start", "333", &start_ctx, 1_700_000_000, &mut rng()).unwrap();
        assert!(founded.ok, "{founded:?}");
        assert!(founded.description.contains("pen will never forget"));
        let civ = game::get_civ(&store, "333").unwrap().unwrap();
        assert_eq!(civ.discord_username.as_deref(), Some("pen"));
        // again: already exists game error; missing name game error.
        let again = run_exec(&store, "start", "333", &start_ctx, 1_700_000_100, &mut rng()).unwrap();
        assert_eq!(again.error_kind.as_deref(), Some("game_already_exists"));
        let missing = run_exec(&store, "start", "444", &ctx(), 1_700_000_100, &mut rng()).unwrap();
        assert_eq!(missing.error_kind.as_deref(), Some("game_missing_name"));

        // daily: preview writes nothing, claim pays once.
        let preview = run_exec(&store, "daily", "333", &ctx(), 1_700_000_000, &mut rng()).unwrap();
        assert!(preview.ok && preview.description.contains("100"));
        assert!(store.get(game::DAILY_STREAKS, "333").unwrap().is_none());
        let gold_before = game::get_civ(&store, "333").unwrap().unwrap().resources.gold;
        let claim = run_exec(&store, "daily", "333", &ctx_args(&["claim"]), 1_700_000_000, &mut rng()).unwrap();
        assert!(claim.ok && claim.description.contains("+🪙 100"), "{claim:?}");
        let gold_after = game::get_civ(&store, "333").unwrap().unwrap().resources.gold;
        assert_eq!(gold_after, gold_before + 100);
        let reclaim = run_exec(&store, "daily", "333", &ctx_args(&["claim"]), 1_700_000_100, &mut rng()).unwrap();
        assert!(reclaim.ok && reclaim.description.contains("Already claimed"));
        assert_eq!(game::get_civ(&store, "333").unwrap().unwrap().resources.gold, gold_after);
        // no civ: doesn't consume.
        let ghost = run_exec(&store, "daily", "999", &ctx_args(&["claim"]), 1_700_000_000, &mut rng()).unwrap();
        assert_eq!(ghost.error_kind.as_deref(), Some("game_no_civilization"));
        assert!(store.get(game::DAILY_STREAKS, "999").unwrap().is_none());

        // census + tax + overview.
        let census = run_exec(&store, "census", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(census.ok && census.description.contains("Napoleonic France"));
        let tax = run_exec(&store, "tax", "111", &ctx(), 100_000, &mut rng()).unwrap();
        assert!(tax.ok, "{tax:?}");
        let tax2 = run_exec(&store, "tax", "111", &ctx(), 100_100, &mut rng()).unwrap();
        assert_eq!(tax2.error_kind.as_deref(), Some("game_cooldown"));
        let overview = run_exec(&store, "overview", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(overview.ok, "{overview:?}");
        assert!(overview.fields.iter().any(|f| f.value.contains("civilizations")));

        // conquer: France already owned by 111; unknown; missing.
        let owned = run_exec(&store, "conquer", "222", &ctx_args(&["france"]), 1_000, &mut rng()).unwrap();
        assert_eq!(owned.error_kind.as_deref(), Some("game_already_owned"));
        let unknown = run_exec(&store, "conquer", "222", &ctx_args(&["Atlantis"]), 1_000, &mut rng()).unwrap();
        assert_eq!(unknown.error_kind.as_deref(), Some("game_unknown_territory"));
        let missing = run_exec(&store, "conquer", "222", &ctx(), 1_000, &mut rng()).unwrap();
        assert_eq!(missing.error_kind.as_deref(), Some("game_missing_territory"));
    }

    #[test]
    fn exec_unsupported_is_infra_fallback_safe() {
        let store = seeded();
        let resp = run_exec(&store, "quests", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(!resp.ok && resp.fallback_safe);
        assert_eq!(resp.error_kind.as_deref(), Some("infra_unsupported_command"));
        assert_eq!(SUPPORTED.len(), 12);
    }

    #[test]
    fn parse_args() {
        let args: Vec<String> = [
            "attack", "--user-id", "111", "--guild-id", "5", "--target-id", "222",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let parsed = parse_exec_args(&args).unwrap();
        assert_eq!(parsed.command, "attack");
        assert_eq!(parsed.user_id, "111");
        assert_eq!(parsed.ctx.target_id.as_deref(), Some("222"));
        assert!(parse_exec_args(&["status".to_string()]).is_err());

        let args: Vec<String> = [
            "start",
            "--user-id",
            "111",
            "--args-json",
            "[\"Ink Empire\"]",
            "--username",
            "pen",
            "--display-name",
            "Pen",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let parsed = parse_exec_args(&args).unwrap();
        assert_eq!(parsed.ctx.args, ["Ink Empire"]);
        assert_eq!(parsed.ctx.username.as_deref(), Some("pen"));
        assert_eq!(parsed.ctx.display_name.as_deref(), Some("Pen"));
        // Bad args-json is a parse error (infra bad_args upstream).
        let bad: Vec<String> = ["daily", "--user-id", "1", "--args-json", "claim"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert!(parse_exec_args(&bad).is_err());
    }

    /// Fake Hrana transport: serves one civ doc for SELECTs on
    /// civilizations, empty otherwise. Proves exec runs over Turso.
    struct FakeTurso;

    impl PipelineTransport for FakeTurso {
        fn pipeline(&self, _url: &str, token: &str, payload: &Value) -> anyhow::Result<Value> {
            assert_eq!(token, "tok");
            let requests = payload["requests"].as_array().unwrap();
            let sql = requests[0]["stmt"]["sql"].as_str().unwrap_or("");
            let rows = if sql.contains("SELECT data") {
                let args = requests[0]["stmt"]["args"].as_array().unwrap();
                if args[0]["value"] == "civilizations" {
                    let civ = Civilization::new("Remote Empire");
                    json!([[{"type": "text",
                             "value": serde_json::to_string(&civ).unwrap()}]])
                } else {
                    json!([])
                }
            } else {
                json!([])
            };
            Ok(json!({
                "baton": null, "base_url": null,
                "results": [
                    {"type": "ok", "response": {"type": "execute",
                        "result": {"cols": [], "rows": rows,
                                   "affected_row_count": 0,
                                   "last_insert_rowid": null}}},
                    {"type": "ok", "response": {"type": "close"}}
                ]
            }))
        }
    }

    #[test]
    fn exec_status_over_mock_turso() {
        let store = Store::Turso(TursoStore::with_transport(
            "libsql://example.turso.io",
            "tok",
            Box::new(FakeTurso),
        ));
        let resp = run_exec(&store, "status", "111", &ctx(), 1_000, &mut rng()).unwrap();
        assert!(resp.ok, "{resp:?}");
        assert!(resp.title.contains("Remote Empire"));
    }
}
