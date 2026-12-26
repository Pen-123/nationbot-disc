//! Integration tests: temp (in-memory) SQLite DB seeded with fake civs,
//! exercising the same code paths the Discord commands call.

use nationbot_rs::db::{DocumentStore, SqliteStore};
use nationbot_rs::game::{self, AttackOutcome, GatherOutcome};
use nationbot_rs::models::Civilization;
use nationbot_rs::timeutil::{format_iso_utc, parse_iso_utc};
use rand::{Rng, SeedableRng};
use serde_json::json;

fn seeded() -> SqliteStore {
    let store = SqliteStore::in_memory().unwrap();
    let mut a = Civilization::new("Alpha");
    a.resources.gold = 1_000;
    a.military.soldiers = 100;
    let mut b = Civilization::new("Beta");
    b.resources.gold = 500;
    b.military.soldiers = 10;
    store.put(game::CIVS, "1", &serde_json::to_value(&a).unwrap()).unwrap();
    store.put(game::CIVS, "2", &serde_json::to_value(&b).unwrap()).unwrap();
    store
}

#[test]
fn parses_python_shaped_civ_doc_and_preserves_unknown_fields() {
    // Shape copied from bot/database.py::create_civilization, including
    // fields the Rust model does not type (hyper_items, bonuses, cards).
    let doc = json!({
        "name": "Napoleonic France",
        "ideology": null,
        "resources": {"gold": 500, "food": 300, "stone": 100, "wood": 100},
        "population": {"citizens": 100, "happiness": 50, "hunger": 0, "employed": 50},
        "military": {"soldiers": 10, "spies": 2, "tech_level": 1},
        "territory": {"land_size": 1000},
        "hyper_items": ["Anti-Nuke Shield"],
        "bonuses": {"defense_strength": 15},
        "selected_cards": [],
        "region": null,
        "black_market_history": {},
        "job": "Unemployed",
        "owned_territories": ["France"],
        "created_at": "2026-12-26T10:00:00",
        "last_active": "2026-12-26T10:00:00",
        "purchased_cards": [],
        "victory_achieved": false,
        "discord_username": "pen",
        "discord_display_name": "Pen",
        "wonders": ["great_pyramid"]
    });
    let civ: Civilization = serde_json::from_value(doc).unwrap();
    assert_eq!(civ.name, "Napoleonic France");
    assert_eq!(civ.resources.gold, 500);
    assert_eq!(civ.display_name(), "Napoleonic France (@pen)");
    // Unknown Python-owned fields survive a round-trip.
    let back = serde_json::to_value(&civ).unwrap();
    assert_eq!(back["hyper_items"][0], "Anti-Nuke Shield");
    assert_eq!(back["wonders"][0], "great_pyramid");
    assert_eq!(back["job"], "Unemployed");
    assert_eq!(back["bonuses"]["defense_strength"], 15);
}

#[test]
fn missing_fields_default_like_python() {
    let civ: Civilization = serde_json::from_value(json!({"name": "Sparse"})).unwrap();
    assert_eq!(civ.population.citizens, 100);
    assert_eq!(civ.military.soldiers, 10);
    assert_eq!(civ.territory.land_size, 1000);
    assert_eq!(civ.resources.gold, 0);
}

#[test]
fn status_assembly_and_power_formula() {
    let store = seeded();
    let report = game::status(&store, "1").unwrap().unwrap();
    // resources (1000+300+100+100)/25=60, citizens 100, military 100*3+2*5=310,
    // tech 50, land 1000/500=2, happiness 50 => 572
    assert_eq!(report.power, 572);
    assert!(report.render().contains("Alpha"));
    assert!(game::status(&store, "nobody").unwrap().is_none());
}

#[test]
fn gather_credits_and_enforces_cooldown_transactionally() {
    let store = seeded();
    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    let before = game::get_civ(&store, "1").unwrap().unwrap().resources.total();

    let first = game::gather(&store, "1", 1_000_000, &mut rng).unwrap();
    let gained = match first {
        GatherOutcome::Gathered(g) => g.total(),
        GatherOutcome::NothingFound => 0,
        other => panic!("unexpected {other:?}"),
    };
    let after = game::get_civ(&store, "1").unwrap().unwrap().resources.total();
    assert_eq!(after, before + gained, "credit must land exactly once");

    // Immediate retry: cooldown, no double credit.
    let second = game::gather(&store, "1", 1_000_030, &mut rng).unwrap();
    assert_eq!(second, GatherOutcome::OnCooldown { retry_in_secs: 30 });
    let after2 = game::get_civ(&store, "1").unwrap().unwrap().resources.total();
    assert_eq!(after2, after);

    // After the 60s cooldown it works again; unknown user is handled.
    let third = game::gather(&store, "1", 1_000_061, &mut rng).unwrap();
    assert!(matches!(
        third,
        GatherOutcome::Gathered(_) | GatherOutcome::NothingFound
    ));
    assert_eq!(
        game::gather(&store, "ghost", 1_000_061, &mut rng).unwrap(),
        GatherOutcome::NoCivilization
    );
}

#[test]
fn gather_respects_python_style_cooldown_doc() {
    // Cooldown written by the Python bot: ISO string only, no unix field.
    let store = seeded();
    store
        .put(
            "civilizations/1/cooldowns",
            "gather",
            &json!({"last_used_at": format_iso_utc(2_000_000)}),
        )
        .unwrap();
    let mut rng = rand::rngs::StdRng::seed_from_u64(1);
    assert_eq!(
        game::gather(&store, "1", 2_000_045, &mut rng).unwrap(),
        GatherOutcome::OnCooldown { retry_in_secs: 15 }
    );
}

#[test]
fn leaderboard_orders_by_power() {
    let store = seeded();
    let mut c = Civilization::new("Gamma");
    c.military.soldiers = 5_000;
    store.put(game::CIVS, "3", &serde_json::to_value(&c).unwrap()).unwrap();
    let rows = game::leaderboard(&store, 10).unwrap();
    let names: Vec<&str> = rows.iter().map(|(_, civ, _)| civ.name.as_str()).collect();
    assert_eq!(names, ["Gamma", "Alpha", "Beta"]);
    assert!(rows[0].2 > rows[1].2 && rows[1].2 > rows[2].2);
    assert_eq!(game::leaderboard(&store, 2).unwrap().len(), 2);
}

#[test]
fn map_summary_counts_owners() {
    let store = seeded();
    for (name, owner) in [("France", Some("1")), ("Spain", Some("1")), ("Italy", Some("2")), ("Egypt", None)] {
        store
            .put(game::TERRITORIES, name, &json!({"owner_id": owner}))
            .unwrap();
    }
    let summary = game::map_summary(&store, 10).unwrap();
    assert_eq!(summary.total_territories, 4);
    assert_eq!(summary.claimed, 3);
    assert_eq!(summary.top_owners[0], ("Alpha".to_string(), 2));
}

#[test]
fn battle_pure_function_is_deterministic() {
    assert!(game::battle_attacker_wins(1_000, 500, 0.85));
    assert!(!game::battle_attacker_wins(500, 1_000, 1.15));
    assert!(!game::battle_attacker_wins(500, 500, 1.0)); // ties defend
}

#[test]
fn attack_victory_loots_and_cools_down() {
    let store = seeded();
    // Seed search: find an RNG seed whose first roll is favourable, then
    // the whole outcome is deterministic. Alpha (power 572) vs Beta (~305)
    // wins on any roll in 0.85..1.15, so any seed works.
    let mut rng = rand::rngs::StdRng::seed_from_u64(9);
    let outcome = game::attack(&store, "1", "2", 3_000_000, &mut rng).unwrap();
    match outcome {
        AttackOutcome::Victory { gold_looted, .. } => {
            assert_eq!(gold_looted, 25); // 5% of Beta's 500
        }
        other => panic!("expected victory, got {other:?}"),
    }
    assert_eq!(game::get_civ(&store, "1").unwrap().unwrap().resources.gold, 1_025);
    assert_eq!(game::get_civ(&store, "2").unwrap().unwrap().resources.gold, 475);
    // Second attack inside 120s: cooldown, gold unchanged.
    let again = game::attack(&store, "1", "2", 3_000_060, &mut rng).unwrap();
    assert_eq!(again, AttackOutcome::OnCooldown { retry_in_secs: 60 });
    assert_eq!(game::get_civ(&store, "2").unwrap().unwrap().resources.gold, 475);
    // Edge cases.
    assert_eq!(
        game::attack(&store, "1", "1", 3_000_200, &mut rng).unwrap(),
        AttackOutcome::SelfAttack
    );
    assert_eq!(
        game::attack(&store, "1", "ghost", 3_000_200, &mut rng).unwrap(),
        AttackOutcome::TargetNotFound
    );
}

#[test]
fn attack_defeat_costs_soldiers() {
    let store = seeded();
    let mut rng = rand::rngs::StdRng::seed_from_u64(3);
    // Beta (10 soldiers) attacks Alpha: loses on any roll.
    let outcome = game::attack(&store, "2", "1", 4_000_000, &mut rng).unwrap();
    assert_eq!(
        outcome,
        AttackOutcome::Defeat { attacker_soldiers_lost: 1 }
    );
    assert_eq!(game::get_civ(&store, "2").unwrap().unwrap().military.soldiers, 9);
}

#[test]
fn failed_transaction_rolls_back() {
    let store = seeded();
    let result: anyhow::Result<()> = store.transaction(|tx| {
        tx.put(game::CIVS, "1", &json!({"name": "Corrupted"}))?;
        anyhow::bail!("simulated failure");
    });
    assert!(result.is_err());
    assert_eq!(game::get_civ(&store, "1").unwrap().unwrap().name, "Alpha");
}

#[test]
fn iso_time_round_trip() {
    for ts in [0, 1_700_000_000, 1_767_225_600] {
        assert_eq!(parse_iso_utc(&format_iso_utc(ts)), Some(ts));
    }
    assert_eq!(parse_iso_utc("2026-12-26T10:00:00"), Some(1_798_279_200));
    assert_eq!(format_iso_utc(0), "1970-01-01T00:00:00");
}

#[test]
fn gather_roll_bounds() {
    let civ = Civilization::new("Bounds");
    let mut rng = rand::rngs::StdRng::seed_from_u64(123);
    for _ in 0..1_000 {
        let g = game::roll_gather(&civ, &mut rng);
        for amount in [g.gold, g.wood, g.stone, g.food] {
            assert!((0..=100).contains(&amount), "amount {amount} out of bounds");
        }
    }
    // RNG trait sanity (also keeps the import honest).
    let _: f64 = rng.random();
}
