//! nationbot-rs — Rust prototype of NationBot.
//!
//! Modes:
//!   nationbot-rs             run the Discord bot (needs DISCORD_TOKEN)
//!   nationbot-rs --selftest  seed a temp DB, run core ops, print results
//!   nationbot-rs --bench     local micro-benchmarks (no Discord)
//!   nationbot-rs --exec <cmd> --user-id <id> [--guild-id <id>]
//!                [--target-id <id>]
//!                            run one command, print one JSON object
//!                            (Python bot routes here in Rust mode)
//!   nationbot-rs --help      usage
//!
//! Env: DISCORD_TOKEN, DATABASE_PATH (default nationbot.db).
//! Turso remote (TURSO_DATABASE_URL / TURSO_AUTH_TOKEN) is detected and
//! reported, but the remote store is not implemented yet — see README.

use anyhow::Result;
use nationbot_rs::db::{DocumentStore, SqliteStore};
use nationbot_rs::exec::{self, ExecResponse};
use nationbot_rs::game::{self, AttackOutcome, GatherOutcome};
use nationbot_rs::models::Civilization;
use nationbot_rs::timeutil::now_unix;
use poise::serenity_prelude as serenity;
use rand::SeedableRng;
use std::sync::Arc;
use std::time::Instant;

struct Data {
    store: Arc<SqliteStore>,
}
type Error = Box<dyn std::error::Error + Send + Sync>;
type Context<'a> = poise::Context<'a, Data, Error>;

/// Show your civilization status
#[poise::command(prefix_command, slash_command)]
async fn status(ctx: Context<'_>) -> Result<(), Error> {
    let user_id = ctx.author().id.to_string();
    let reply = match game::status(ctx.data().store.as_ref(), &user_id)? {
        Some(report) => report.render(),
        None => "❌ You need to start a civilization first! (`.start` is not ported yet — \
                 create one with the Python bot, same database.)"
            .to_string(),
    };
    ctx.say(reply).await?;
    Ok(())
}

/// Gather resources (60s cooldown, same numbers as the Python bot)
#[poise::command(prefix_command, slash_command)]
async fn gather(ctx: Context<'_>) -> Result<(), Error> {
    let user_id = ctx.author().id.to_string();
    let outcome = {
        let mut rng = rand::rng();
        game::gather(&ctx.data().store, &user_id, now_unix(), &mut rng)?
    };
    let reply = match outcome {
        GatherOutcome::Gathered(g) => format!(
            "🔍 Your scouts return with: 🪙 {} gold · 🪵 {} wood · 🪨 {} stone · 🌾 {} food",
            g.gold, g.wood, g.stone, g.food
        ),
        GatherOutcome::NothingFound => {
            "🔍 Your scouts searched but found nothing of value this time.".to_string()
        }
        GatherOutcome::OnCooldown { retry_in_secs } => {
            format!("⏳ Gather is on cooldown — try again in {retry_in_secs}s.")
        }
        GatherOutcome::NoCivilization => {
            "❌ You need to start a civilization first!".to_string()
        }
    };
    ctx.say(reply).await?;
    Ok(())
}

/// Top civilizations by power
#[poise::command(prefix_command, slash_command, aliases("lb"))]
async fn leaderboard(ctx: Context<'_>) -> Result<(), Error> {
    let rows = game::leaderboard(ctx.data().store.as_ref(), 10)?;
    ctx.say(game::render_leaderboard(&rows)).await?;
    Ok(())
}

/// World map ownership summary
#[poise::command(prefix_command, slash_command)]
async fn map(ctx: Context<'_>) -> Result<(), Error> {
    let summary = game::map_summary(ctx.data().store.as_ref(), 10)?;
    ctx.say(summary.render()).await?;
    Ok(())
}

/// Attack another player's civilization (simplified battle)
#[poise::command(prefix_command, slash_command)]
async fn attack(
    ctx: Context<'_>,
    #[description = "Player to attack"] target: serenity::User,
) -> Result<(), Error> {
    let attacker_id = ctx.author().id.to_string();
    let defender_id = target.id.to_string();
    let outcome = {
        let mut rng = rand::rng();
        game::attack(&ctx.data().store, &attacker_id, &defender_id, now_unix(), &mut rng)
    };
    let reply = match outcome {
        Ok(AttackOutcome::Victory {
            gold_looted,
            defender_soldiers_lost,
        }) => format!(
            "⚔️ Victory over {}! Looted 🪙 {gold_looted} gold; they lost {defender_soldiers_lost} soldiers.",
            target.name
        ),
        Ok(AttackOutcome::Defeat {
            attacker_soldiers_lost,
        }) => format!("💀 Defeat. You lost {attacker_soldiers_lost} soldiers."),
        Ok(AttackOutcome::OnCooldown { retry_in_secs }) => {
            format!("⏳ Attack is on cooldown — try again in {retry_in_secs}s.")
        }
        Ok(AttackOutcome::NoCivilization) => "❌ You need a civilization first!".to_string(),
        Ok(AttackOutcome::TargetNotFound) => "❌ That player has no civilization.".to_string(),
        Ok(AttackOutcome::SelfAttack) => "❌ You cannot attack yourself.".to_string(),
        Ok(AttackOutcome::NoSoldiers) => "❌ You have no soldiers.".to_string(),
        Err(e) => format!("❌ {e}"),
    };
    ctx.say(reply).await?;
    Ok(())
}

fn seed_demo(store: &SqliteStore) -> Result<()> {
    let mut france = Civilization::new("Napoleonic France");
    france.discord_username = Some("pen".to_string());
    france.resources.gold = 12_400;
    france.military.soldiers = 320;
    france.population.citizens = 1_850;
    france.territory.land_size = 42_000;
    let mut rome = Civilization::new("Roman Empire");
    rome.resources.gold = 9_800;
    rome.military.soldiers = 410;
    let mut mongols = Civilization::new("Mongol Horde");
    mongols.military.soldiers = 900;
    mongols.population.citizens = 600;
    for (id, civ) in [("111", &france), ("222", &rome), ("333", &mongols)] {
        store.put(game::CIVS, id, &serde_json::to_value(civ)?)?;
    }
    for (name, owner) in [
        ("France", "111"),
        ("Spain", "111"),
        ("Italy", "222"),
        ("Greece", "222"),
        ("Mongolia", "333"),
        ("Siberia", "333"),
        ("Egypt", ""),
    ] {
        store.put(
            game::TERRITORIES,
            name,
            &serde_json::json!({ "owner_id": if owner.is_empty() { None } else { Some(owner) } }),
        )?;
    }
    Ok(())
}

fn selftest() -> Result<()> {
    println!("🧱 nationbot-rs selftest (temp in-memory DB, no Discord)");
    let store = SqliteStore::in_memory()?;
    seed_demo(&store)?;
    let now = now_unix();

    let report = game::status(&store, "111")?.expect("seeded civ");
    println!("\n--- .status (111) ---\n{}", report.render());

    let mut rng = rand::rngs::StdRng::seed_from_u64(42);
    println!("\n--- .gather (111) ---");
    println!("{:?}", game::gather(&store, "111", now, &mut rng)?);
    println!("again immediately: {:?}", game::gather(&store, "111", now, &mut rng)?);
    println!(
        "after cooldown:    {:?}",
        game::gather(&store, "111", now + 61, &mut rng)?
    );

    println!("\n--- .leaderboard ---");
    println!("{}", game::render_leaderboard(&game::leaderboard(&store, 10)?));

    println!("\n--- .map ---");
    println!("{}", game::map_summary(&store, 10)?.render());

    println!("\n--- .attack 333 -> 222 ---");
    println!("{:?}", game::attack(&store, "333", "222", now, &mut rng)?);

    println!("\n✅ selftest OK");
    Ok(())
}

fn bench() -> Result<()> {
    println!("🧱 nationbot-rs local micro-benchmark (SQLite :memory:, no Discord/network)");
    let store = SqliteStore::in_memory()?;
    for i in 0..100 {
        let mut civ = Civilization::new(&format!("Nation {i}"));
        civ.resources.gold = 1_000 + i * 37;
        civ.military.soldiers = 10 + i;
        store.put(game::CIVS, &i.to_string(), &serde_json::to_value(&civ)?)?;
    }
    let n = 10_000;

    let start = Instant::now();
    let mut checksum = 0i64;
    for i in 0..n {
        let report = game::status(&store, &(i % 100).to_string())?.expect("civ");
        checksum += report.power;
    }
    let status_secs = start.elapsed().as_secs_f64();
    println!(
        "status assembly: {n} ops in {status_secs:.3}s = {:.0} ops/s (checksum {checksum})",
        n as f64 / status_secs
    );

    let start = Instant::now();
    for _ in 0..1_000 {
        let rows = game::leaderboard(&store, 10)?;
        checksum += rows[0].2;
    }
    let lb_secs = start.elapsed().as_secs_f64();
    println!(
        "leaderboard (100 civs): 1000 ops in {lb_secs:.3}s = {:.0} ops/s (checksum {checksum})",
        1000.0 / lb_secs
    );

    let mut rng = rand::rngs::StdRng::seed_from_u64(7);
    let base = now_unix();
    let start = Instant::now();
    for i in 0..n {
        // Advance time past the cooldown each call: every op is a real
        // BEGIN IMMEDIATE transaction with credit + cooldown write.
        let _ = game::gather(&store, "1", base + i * 61, &mut rng)?;
    }
    let gather_secs = start.elapsed().as_secs_f64();
    println!(
        "gather transactions: {n} ops in {gather_secs:.3}s = {:.0} txn/s",
        n as f64 / gather_secs
    );
    Ok(())
}

/// `--exec` mode: exactly one JSON object on stdout. Exit 0 for game
/// outcomes, 1 for infra errors (fallback_safe=true in the JSON).
fn exec_mode(args: &[String]) -> i32 {
    let print = |resp: &ExecResponse| {
        println!("{}", serde_json::to_string(resp).unwrap_or_else(|_| "{}".into()));
    };
    let parsed = match exec::parse_exec_args(args) {
        Ok(p) => p,
        Err(e) => {
            print(&ExecResponse::infra_error("bad_args", e));
            return 1;
        }
    };
    // DB: local SQLite shared with the Python bot. Turso remote store is
    // not implemented yet — say so as a fallback-safe infra error rather
    // than silently opening an empty local file.
    let sqlite_path = std::env::var("SQLITE_DATABASE_PATH")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| std::env::var("DATABASE_PATH").ok().filter(|v| !v.trim().is_empty()));
    let Some(db_path) = sqlite_path else {
        let kind = if std::env::var("TURSO_DATABASE_URL").is_ok() {
            "turso_not_implemented"
        } else {
            "no_database_configured"
        };
        print(&ExecResponse::infra_error(
            kind,
            "Rust engine needs SQLITE_DATABASE_PATH/DATABASE_PATH pointing at the \
             shared SQLite database (Turso remote store not implemented yet)."
                .to_string(),
        ));
        return 1;
    };
    let store = match SqliteStore::open(&db_path) {
        Ok(s) => s,
        Err(e) => {
            print(&ExecResponse::infra_error(
                "database_open_failed",
                format!("Could not open shared database: {e}"),
            ));
            return 1;
        }
    };
    let mut rng = rand::rng();
    match exec::run_exec(
        &store,
        &parsed.command,
        &parsed.user_id,
        parsed.target_id.as_deref(),
        now_unix(),
        &mut rng,
    ) {
        Ok(resp) => {
            let code = if resp.fallback_safe { 1 } else { 0 };
            print(&resp);
            code
        }
        Err(e) => {
            // Transaction rolled back on error: nothing was written.
            print(&ExecResponse::infra_error(
                "execution_failed",
                format!("Rust engine error: {e}"),
            ));
            1
        }
    }
}

fn print_help() {
    println!(
        "nationbot-rs — NationBot Rust prototype\n\n\
         USAGE:\n  nationbot-rs             run Discord bot (DISCORD_TOKEN required)\n\
         \x20 nationbot-rs --selftest  seed temp DB and run core ops\n\
         \x20 nationbot-rs --bench     local micro-benchmarks\n\
         \x20 nationbot-rs --exec <cmd> --user-id <id> [--target-id <id>]\n\
         \x20                          run one command, print JSON (Rust-mode routing)\n\
         \x20 nationbot-rs --help      this text\n\n\
         ENV:\n  DISCORD_TOKEN       bot token (never commit it)\n\
         \x20 DATABASE_PATH       SQLite file (default: nationbot.db)\n\
         \x20 TURSO_DATABASE_URL / TURSO_AUTH_TOKEN  detected, remote store TODO (see rust/README.md)"
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("--help") | Some("-h") => {
            print_help();
            return Ok(());
        }
        Some("--selftest") => return selftest(),
        Some("--bench") => return bench(),
        Some("--exec") => std::process::exit(exec_mode(&args[1..])),
        Some(other) => {
            eprintln!("unknown argument: {other}\n");
            print_help();
            std::process::exit(2);
        }
        None => {}
    }

    if std::env::var("TURSO_DATABASE_URL").is_ok() {
        eprintln!(
            "note: TURSO_DATABASE_URL is set, but the Turso remote store is not \
             implemented in this prototype yet (see rust/README.md). Falling back \
             to local SQLite."
        );
    }
    let token = match std::env::var("DISCORD_TOKEN") {
        Ok(t) if !t.trim().is_empty() => t,
        _ => {
            eprintln!(
                "DISCORD_TOKEN is not set, so the bot cannot connect to Discord.\n\
                 Try `nationbot-rs --selftest` to see the core game ops locally, \
                 or set DISCORD_TOKEN (and DATABASE_PATH) to run the bot."
            );
            std::process::exit(1);
        }
    };
    let db_path = std::env::var("DATABASE_PATH").unwrap_or_else(|_| "nationbot.db".to_string());
    let store = Arc::new(SqliteStore::open(&db_path)?);
    println!("🧱 nationbot-rs starting (database: {db_path})");

    let framework = poise::Framework::builder()
        .options(poise::FrameworkOptions {
            commands: vec![status(), gather(), leaderboard(), map(), attack()],
            prefix_options: poise::PrefixFrameworkOptions {
                prefix: Some(".".to_string()),
                ..Default::default()
            },
            ..Default::default()
        })
        .setup(|ctx, _ready, framework| {
            Box::pin(async move {
                poise::builtins::register_globally(ctx, &framework.options().commands).await?;
                Ok(Data { store })
            })
        })
        .build();

    let intents = serenity::GatewayIntents::non_privileged()
        | serenity::GatewayIntents::MESSAGE_CONTENT;
    let mut client = serenity::ClientBuilder::new(token, intents)
        .framework(framework)
        .await?;
    client.start().await?;
    Ok(())
}
