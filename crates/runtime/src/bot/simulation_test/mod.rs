//! Deterministic simulation test of the live bot.
//!
//! A seed decides a plan (`plan.rs`): the market, the faults on the live
//! stream and at the venue, the strategy, the commands an operator sends
//! it, and when the process is killed and restarted. The real live loop
//! (`drive_live`) then runs on a simulated clock (`world.rs`), reading
//! envelopes from a simulated feed (`feed.rs`) built from a simulated
//! market (`market.rs`), and trading on one generic simulated venue
//! (`venue.rs`). Nothing leaves the run's thread: no threads, files,
//! sockets, or environment variables. The clock is the thread's, so a
//! sweep runs its seeds on several threads at once.
//!
//! The venue and market are the sources of truth, and every run is checked
//! against them:
//! - the strategy's position is the account's, less fills still on their
//!   way to it;
//! - after the last process shuts down, nothing rests at the venue;
//! - after every packet, every valid feed matches the market book at the feed's retained depth.
//!
//! Plain `cargo test` skips it. CI runs each scenario and seeds 1 through 20.
//! Set exactly one of `SEED`, `SEEDS` or `PLAN`.
//!
//! ```sh
//! # One seed's plan; a failure prints the plan:
//! SEED=0x2a cargo test -p monte-runtime --lib simulation_test -- --ignored --nocapture
//! # Every seed in a range, end excluded, in one process; a failure is
//! # printed as it happens, and the run fails at the end if any did.
//! # Seeds run on one thread per core; `THREADS=2` runs at most two at once.
//! # `--profile dst` runs optimized code with `debug_assert!` and integer
//! # overflow checks enabled, 6-8x faster than `dev`, and after the first
//! # build an edit rebuilds in seconds (see `[profile.dst]` in Cargo.toml).
//! # If a seed fails only under it, rerun it with `--release` to rule out
//! # its incremental cache (or with `dev` if a `debug_assert!` fired):
//! SEEDS=1..1000 cargo test --profile dst -p monte-runtime --lib simulation_test -- --ignored --nocapture
//! # A plan from a file: a failure's plan saved, or one in `scenarios/`. Tests run
//! # in `crates/runtime`, so give an absolute path or one relative to it:
//! PLAN=plan.json cargo test -p monte-runtime --lib simulation_test -- --ignored --nocapture
//! # Print each run's plan, then its record once it ends, in time order, each
//! # line tagged with its seed and stamped with simulated seconds since the
//! # run's start:
//! SIM_LOG=1 SEED=0x2a cargo test -p monte-runtime --lib simulation_test -- --ignored --nocapture
//! # Also run it a second time and check both runs agree:
//! CHECK_DETERMINISM=1 SEED=0x2a cargo test -p monte-runtime --lib simulation_test -- --ignored
//! ```
//!
//! `scenarios/` holds hand-written plans, each for one kind of fault. A
//! plan's seed still decides its run's draws, such as the market's path,
//! so a plan runs the same way every time.

use super::*;

mod book_truth;
mod feed;
mod feed_validity;
mod market;
mod plan;
mod regression_tests;
mod rng;
mod safety;
mod stream;
mod venue;
mod world;

pub(super) use feed::Crashed;
use plan::{Plan, TICK_SIZE};

#[test]
#[ignore = "run with SEED, SEEDS or PLAN and --ignored"]
fn simulation_test() {
    let determinism = env::var_os("CHECK_DETERMINISM").is_some();
    match (env::var("SEED"), env::var("SEEDS"), env::var("PLAN")) {
        (Ok(seed), Err(_), Err(_)) => run_plan(&Plan::from_seed(parse_seed(&seed)), determinism),
        (Err(_), Ok(seeds), Err(_)) => sweep(&seeds, determinism),
        (Err(_), Err(_), Ok(path)) => run_plan(&load_plan(Path::new(&path)), determinism),
        _ => panic!(
            "set exactly one of SEED (a seed, decimal or 0x hex), SEEDS (a range, such as \
             1..1000) or PLAN (a plan file)"
        ),
    }
}

fn run_plan(plan: &Plan, determinism: bool) {
    if let Err(problems) = check(plan, determinism) {
        panic!(
            "SEED={:#x} failed: {problems}\nSIM_LOG=1 prints the run's record.\nplan:\n{}",
            plan.seed,
            serde_json::to_string_pretty(plan).expect("a plan serializes")
        );
    }
}

/// Every seed in `seeds`, `START..END`, spread over `THREADS` threads (by
/// default, one per core). A run that panics fails like any other, and the
/// sweep goes on.
fn sweep(seeds: &str, determinism: bool) {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    let (start, end) = seeds
        .split_once("..")
        .map(|(start, end)| (parse_seed(start), parse_seed(end)))
        .unwrap_or_else(|| panic!("SEEDS={seeds}: expected START..END"));
    let count = end.saturating_sub(start);
    let threads = sweep_threads()
        .min(usize::try_from(count).unwrap_or(usize::MAX))
        .max(1);
    let next = AtomicU64::new(start);
    let failed = Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for thread in 0..threads {
            std::thread::Builder::new()
                .name(format!("sweep-{thread}"))
                .spawn_scoped(scope, || {
                    loop {
                        let seed = next.fetch_add(1, Ordering::Relaxed);
                        if seed >= end {
                            break;
                        }
                        let plan = Plan::from_seed(seed);
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            check(&plan, determinism)
                        }))
                        .unwrap_or_else(|payload| {
                            Err(format!("panicked: {}", panic_message(payload.as_ref())))
                        });
                        if let Err(problems) = result {
                            println!("SEED={seed:#x} failed: {problems}");
                            failed
                                .lock()
                                .expect("no sweep thread panics holding it")
                                .push(seed);
                        }
                    }
                })
                .expect("a sweep thread starts");
        }
    });
    // Threads finish seeds in any order; report them in seed order.
    let mut failed = failed
        .into_inner()
        .expect("no sweep thread panics holding it");
    failed.sort_unstable();
    assert!(
        failed.is_empty(),
        "{} of {count} seeds failed: {}",
        failed.len(),
        failed
            .iter()
            .map(|seed| format!("{seed:#x}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
}

/// `THREADS`, else one per core.
fn sweep_threads() -> usize {
    match env::var("THREADS") {
        Ok(threads) => threads
            .parse()
            .ok()
            .filter(|threads| *threads > 0)
            .unwrap_or_else(|| panic!("THREADS={threads}: expected a positive number")),
        Err(_) => std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get),
    }
}

fn load_plan(path: &Path) -> Plan {
    let text =
        fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let plan: Plan =
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    // The oracle keys each instrument's book and trade by source timestamp.
    assert!(
        plan.market.update_interval_ms.0 > 0,
        "{}: update_interval_ms must start at 1 ms or more",
        path.display()
    );
    plan
}

fn parse_seed(text: &str) -> u64 {
    match text.strip_prefix("0x") {
        Some(hex) => u64::from_str_radix(hex, 16),
        None => text.parse(),
    }
    .unwrap_or_else(|error| panic!("SEED={text}: {error}"))
}

/// The plan, as JSON a `PLAN` file can hold, then the record: one block per
/// run, so a sweep's seeds do not interleave.
fn print_record(plan: &Plan, record: &[String]) {
    let mut block = format!(
        "sim SEED={:#x} plan {}\n",
        plan.seed,
        serde_json::to_string(plan).expect("a plan serializes")
    );
    for line in record {
        let (_, text) = line.split_once(' ').unwrap_or_default();
        let seconds = (world::stamp_ns(line) - plan.run.start_ns) as f64 / 1e9;
        block += &format!("sim SEED={:#x} {seconds:>11.6}s {text}\n", plan.seed);
    }
    eprint!("{block}");
}

/// Run `plan` and check it against the venue; with `determinism`, run it
/// again and check both runs agree.
fn check(plan: &Plan, determinism: bool) -> Result<(), String> {
    let config = runtime_config(plan);
    let started = std::time::Instant::now();
    let run = world::run(plan, &config);
    if env::var_os("SIM_LOG").is_some() {
        print_record(plan, &run.record);
    }
    println!(
        "SEED={:#x} position={} crashes={} fills={} simulated={:.1}s wall={:.2}s",
        plan.seed,
        run.venue_position,
        run.processes - 1,
        run.fills,
        run.simulated_ns as f64 / 1e9,
        started.elapsed().as_secs_f64(),
    );
    let mut problems = Vec::new();
    let tolerance = 1e-9 * run.venue_position.abs().max(1.0);
    if (run.strategy_position - run.venue_position).abs() > tolerance {
        problems.push(format!(
            "the strategy's position is {}, the venue's {}",
            run.strategy_position, run.venue_position
        ));
    }
    if run.resting > 0 {
        problems.push(format!("{} orders rest after shutdown", run.resting));
    }
    let mut check_violations = |label: &str, run: &world::Run| {
        for (kind, violations) in [
            ("book-truth", &run.book_truth_violations),
            ("safety", &run.safety_violations),
        ] {
            if !violations.is_empty() {
                let preview = violations[..violations.len().min(5)].join(", ");
                problems.push(format!(
                    "{label}: {} {kind} violation(s): {preview}",
                    violations.len()
                ));
            }
        }
    };
    check_violations("first run", &run);
    if determinism {
        let again = world::run(plan, &config);
        check_violations("replay", &again);
        if let Some(line) = (0..run.record.len().max(again.record.len()))
            .find(|line| run.record.get(*line) != again.record.get(*line))
        {
            problems.push(format!(
                "nondeterministic: the runs differ first at record line {line}: {:?} vs {:?}",
                run.record.get(line),
                again.record.get(line)
            ));
        }
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("; "))
    }
}

/// A Quoter on the traded instrument, valued off the plan's instrument.
fn runtime_config(plan: &Plan) -> RuntimeConfig {
    let strategy = &plan.strategy;
    let traded = plan.market.traded_instrument.as_str();
    let reference = plan.market.reference_instrument.as_str();
    let venue = venue_config_json(traded);
    let config = serde_json::json!({
        "strategy_id": "Strategy:simulation",
        "venue": venue,
        "strategy": {
            "actors": [{
                "id": "Quoter:q",
                "type": "Quoter",
                "valuation": "Midpoint:fair",
                "instrument": traded,
                "post_only": strategy.post_only,
                "quantity": strategy.quantity,
                "iterations_widen": strategy.iterations_widen,
                "iterations_max": strategy.iterations_max,
                "baseline_edge_bps": strategy.baseline_edge_bps,
                "prop_skew_entry": strategy.prop_skew_entry,
                "prop_skew_exit": strategy.prop_skew_exit,
                "prop_maintain": strategy.prop_maintain,
                "price_change_mode": strategy.price_change_mode
            }],
            "signals": [{
                "id": "Midpoint:fair",
                "type": "Midpoint",
                "instrument": strategy.valuation_instrument
            }],
            "feeds": [{"instrument": traded}, {"instrument": reference}],
            "pnl_mark_signal": "Midpoint:fair",
            // Drawdown limits out of reach, so drawdown never stops the
            // strategy unless an operator lowers them. A short resume delay:
            // with the 10 s default, the pause at startup and after each
            // feed fault outlasts many plans, so they never quote.
            "pnl_monitor_params": {
                "drawdown_reduce": 1e12,
                "drawdown_shutdown": 1e12,
                "pnl_mark_resume_delay_seconds": 0.5
            }
        }
    });
    RuntimeConfig::from_json(&config.to_string()).expect("the plan's runtime config is valid")
}

/// The `venue` section of a runtime config for any sampled simulation traded
/// instrument.
fn venue_config_json(traded: &str) -> serde_json::Value {
    let (exchange, _) = traded
        .split_once('.')
        .expect("traded instrument names its venue");
    match exchange {
        "HYPERLIQUID" => serde_json::json!({
            "type": "Hyperliquid",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "native_id": "MON",
            "leverage": 1
        }),
        "HELLOTRADE" => serde_json::json!({
            "type": "HelloTrade",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "native_id": "MON-USD",
            "leverage": 1
        }),
        "COINBASE" => serde_json::json!({
            "type": "Coinbase",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "product_id": "MON-USD"
        }),
        "OKX" => serde_json::json!({
            "type": "Okx",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "native_id": "MON-USDT"
        }),
        "LIGHTER" => serde_json::json!({
            "type": "Lighter",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "market_index": 1,
            "account_index": 1,
            "api_key_index": 4
        }),
        "BINANCE" => serde_json::json!({
            "type": "Binance",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "symbol": "MONUSDT",
            "category": "perp",
            "leverage": 1
        }),
        "KRAKEN" => serde_json::json!({
            "type": "Kraken",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "native_id": "MON/USD"
        }),
        "BYBIT" => serde_json::json!({
            "type": "Bybit",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "symbol": "MONUSDT",
            "category": "linear",
            "leverage": 1
        }),
        "KURU2" => serde_json::json!({
            "type": "Kuru2",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "market_address": "0x0000000000000000000000000000000000000001",
            "account_id": 1
        }),
        "CRYSTAL" => serde_json::json!({
            "type": "Crystal",
            "instrument": traded,
            "tick_size": TICK_SIZE,
            "market_address": "0x0000000000000000000000000000000000000002",
            "deposited_balances": true
        }),
        other => panic!("unsupported simulation traded venue: {other} ({traded})"),
    }
}
