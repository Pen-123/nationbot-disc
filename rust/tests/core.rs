//! Integration tests: temp (in-memory) SQLite DB seeded with fake civs,
//! exercising the same code paths the Discord commands call.

use nationbot_rs::db::{DocumentStore, SqliteStore, Store};
use nationbot_rs::game::{
    self, AttackOutcome, ConquerOutcome, DailyOutcome, GatherOutcome, StartOutcome, TaxOutcome,
};
use nationbot_rs::models::Civilization;
use nationbot_rs::timeutil::{format_iso_utc, parse_iso_utc};
use rand::{Rng, SeedableRng};
use serde_json::json;

fn seeded() -> Store {
    let store = Store::Sqlite(SqliteStore::in_memory().unwrap());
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
        let g = game::roll_gather(&civ, 0, &mut rng);
        for amount in [g.gold, g.wood, g.stone, g.food] {
            assert!((0..=100).contains(&amount), "amount {amount} out of bounds");
        }
    }
    // RNG trait sanity (also keeps the import honest).
    let _: f64 = rng.random();
}

#[test]
fn wonder_and_prestige_buffs_in_power_and_gather() {
    // Alpha base power 572 (see status test). Great Pyramid +15% power,
    // Hanging Gardens +10 happiness: total 582 * 1.15 = 669.
    let mut civ = Civilization::new("Buffed");
    civ.resources.gold = 1_000;
    civ.military.soldiers = 100;
    civ.extra.insert(
        "wonders".into(),
        json!(["great_pyramid", "hanging_gardens", "not_a_wonder"]),
    );
    assert_eq!(civ.wonder_ids(), ["hanging_gardens", "great_pyramid"]);
    assert_eq!(civ.power(), 669);
    // Prestige +10 pts = +10% more: 582 * 1.25 = 727.
    assert_eq!(civ.power_with(10), 727);
    // Prestige caps at +25: 582 * 1.40 = 814.
    assert_eq!(civ.power_with(100), 814);

    // Gather: Colossus +20% and prestige 25 (+25%) scale every amount;
    // compare same-seed rolls with/without buffs.
    let plain = Civilization::new("Plain");
    let mut buffed = Civilization::new("Buffed");
    buffed.extra.insert("wonders".into(), json!(["colossus"]));
    let mut r1 = rand::rngs::StdRng::seed_from_u64(7);
    let mut r2 = rand::rngs::StdRng::seed_from_u64(7);
    let a = game::roll_gather(&plain, 0, &mut r1);
    let b = game::roll_gather(&buffed, 25, &mut r2);
    for (x, y) in [(a.gold, b.gold), (a.wood, b.wood), (a.stone, b.stone), (a.food, b.food)] {
        let expected = ((x as f64 * 1.2) as i64 as f64 * 1.25) as i64;
        assert_eq!(y, expected);
    }
}

#[test]
fn start_founds_civ_with_python_shape() {
    let store = Store::Sqlite(SqliteStore::in_memory().unwrap());
    let mut rng = rand::rngs::StdRng::seed_from_u64(3);
    let outcome = game::start(&store, "42", "Penland", Some("pen"), Some("Pen"), 1_700_000_000, &mut rng)
        .unwrap();
    assert!(matches!(outcome, StartOutcome::Founded { .. }), "{outcome:?}");
    let doc = store.get(game::CIVS, "42").unwrap().unwrap();
    assert_eq!(doc["name"], "Penland");
    assert_eq!(doc["bonuses"]["diplomacy_bonus"], 5);
    assert_eq!(doc["hyper_items"][0], "Anti-Nuke Shield");
    assert_eq!(doc["job"], "Unemployed");
    assert_eq!(doc["discord_username"], "pen");
    assert_eq!(doc["military"]["soldiers"], 10);
    // Starting card selection written like Python.
    let cards = store.get("civilizations/42/cards", "1").unwrap().unwrap();
    assert_eq!(cards["available_cards"].as_array().unwrap().len(), 5);
    assert_eq!(cards["status"], "pending");
    // Second start + missing name.
    assert!(matches!(
        game::start(&store, "42", "Other", None, None, 1_700_000_100, &mut rng).unwrap(),
        StartOutcome::AlreadyExists { .. }
    ));
    assert_eq!(
        game::start(&store, "43", "  ", None, None, 1_700_000_100, &mut rng).unwrap(),
        StartOutcome::MissingName
    );
}

#[test]
fn daily_streak_cycle_and_reset() {
    let store = seeded();
    let day = 86_400;
    let t0 = 1_700_000_000 - (1_700_000_000 % day) + 3600; // 01:00 UTC
    // Claim 8 days in a row: rewards 100,125,150,175,200,250,350,100.
    let mut total = 0;
    for i in 0..8 {
        match game::daily(&store, "1", true, t0 + i * day).unwrap() {
            DailyOutcome::Claimed { gold, streak, .. } => {
                assert_eq!(streak, i + 1);
                total += gold;
            }
            other => panic!("day {i}: {other:?}"),
        }
    }
    assert_eq!(total, 100 + 125 + 150 + 175 + 200 + 250 + 350 + 100);
    // Skip a day: streak resets to 1, best stays 8.
    match game::daily(&store, "1", true, t0 + 10 * day).unwrap() {
        DailyOutcome::Claimed { streak, best_streak, gold, .. } => {
            assert_eq!((streak, best_streak, gold), (1, 8, 100));
        }
        other => panic!("{other:?}"),
    }
    // Preview after claim shows claimed_today.
    match game::daily(&store, "1", false, t0 + 10 * day).unwrap() {
        DailyOutcome::Preview(info) => assert!(info.claimed_today && info.streak == 1),
        other => panic!("{other:?}"),
    }
}

#[test]
fn tax_formula_and_cooldown() {
    let store = seeded();
    // Alpha: citizens 100, tech 1, happiness 50, employed 50, land 1000.
    // base 125 * 0.5 * 1.1 * (1+0.15*log10(2)) = 125*.5*1.1*1.04515 = 71.85 -> 71
    let civ = game::get_civ(&store, "1").unwrap().unwrap();
    assert_eq!(game::tax_amount(&civ), (71, false));
    let mut rng = rand::rngs::StdRng::seed_from_u64(5);
    let gold_before = civ.resources.gold;
    match game::tax(&store, "1", 5_000_000, &mut rng).unwrap() {
        TaxOutcome::Collected { gold, happiness_cost, .. } => {
            assert_eq!(gold, 71);
            assert_eq!(happiness_cost, -3);
        }
        other => panic!("{other:?}"),
    }
    let after = game::get_civ(&store, "1").unwrap().unwrap();
    assert_eq!(after.resources.gold, gold_before + 71);
    assert_eq!(after.population.happiness, 47);
    assert_eq!(
        game::tax(&store, "1", 5_000_100, &mut rng).unwrap(),
        TaxOutcome::OnCooldown { retry_in_secs: 200 }
    );
    // Wonder tax buff + cap: huge civ with Lighthouse (+20%).
    let mut rich = Civilization::new("Rich");
    rich.population.citizens = 10_000_000;
    rich.population.happiness = 100;
    rich.population.employed = 10_000_000;
    rich.extra.insert("wonders".into(), json!(["lighthouse"]));
    let (gold, capped) = game::tax_amount(&rich);
    assert!(capped);
    assert_eq!(gold, 150_000);
}

#[test]
fn conquer_claims_unowned_and_charges() {
    let store = seeded();
    // Make Alpha rich + strong enough for a small province.
    let mut alpha = game::get_civ(&store, "1").unwrap().unwrap();
    alpha.resources.gold = 100_000;
    alpha.resources.food = 100_000;
    alpha.resources.wood = 100_000;
    alpha.resources.stone = 100_000;
    alpha.military.soldiers = 5_000;
    store.put(game::CIVS, "1", &serde_json::to_value(&alpha).unwrap()).unwrap();

    // Find a seed that does not repel (75% success).
    let mut outcome = None;
    for seed in 0..50 {
        let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
        let o = game::conquer(&store, "1", "monaco", 6_000_000, &mut rng).unwrap();
        if matches!(o, ConquerOutcome::Conquered { .. }) {
            outcome = Some(o);
            break;
        }
        // Repelled attempts charge 30%; top back up for the next try.
        let mut a = game::get_civ(&store, "1").unwrap().unwrap();
        a.resources.gold = 100_000;
        a.resources.food = 100_000;
        a.resources.wood = 100_000;
        a.resources.stone = 100_000;
        a.military.soldiers = 5_000;
        store.put(game::CIVS, "1", &serde_json::to_value(&a).unwrap()).unwrap();
    }
    let outcome = outcome.expect("some seed conquers Monaco");
    match outcome {
        ConquerOutcome::Conquered { territory, area, .. } => {
            assert_eq!(territory, "Monaco");
            assert_eq!(area, 2);
        }
        other => panic!("{other:?}"),
    }
    let terr = store.get(game::TERRITORIES, "Monaco").unwrap().unwrap();
    assert_eq!(terr["owner_id"], "1");
    let civ = game::get_civ(&store, "1").unwrap().unwrap();
    assert!(civ.owned_territories.iter().any(|t| t == "Monaco"));
    assert_eq!(civ.territory.land_size, 1002);
    // Own territory + substring matching + unknown.
    let mut rng = rand::rngs::StdRng::seed_from_u64(1);
    assert!(matches!(
        game::conquer(&store, "1", "Monaco", 6_000_100, &mut rng).unwrap(),
        ConquerOutcome::AlreadyOwnedByYou { .. }
    ));
    assert!(matches!(
        game::conquer(&store, "2", "Monaco", 6_000_100, &mut rng).unwrap(),
        ConquerOutcome::AlreadyOwned { .. }
    ));
    assert!(matches!(
        game::conquer(&store, "1", "Narnia", 6_000_100, &mut rng).unwrap(),
        ConquerOutcome::UnknownTerritory { .. }
    ));
}

#[test]
fn overview_slug_and_stats() {
    assert_eq!(game::overview_slug("Napoleonic France!", "123456789012345"), "napoleonic-france");
    assert_eq!(game::overview_slug("!!!", "123456789012345"), "456789012345");
    let store = seeded();
    store.put(game::TERRITORIES, "France", &json!({"owner_id": "1"})).unwrap();
    let report = game::overview(&store, "1", Some("https://example.com/"))
        .unwrap()
        .unwrap();
    assert_eq!(report.url.as_deref(), Some("https://example.com/alpha"));
    assert_eq!(report.civ_count, 2);
    assert_eq!(report.territories_claimed, 1);
    assert!(report.top_civ.is_some());
    assert!(game::overview(&store, "ghost", None).unwrap().is_none());
}
