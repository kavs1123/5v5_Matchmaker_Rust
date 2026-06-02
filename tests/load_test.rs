//! # Load Test Simulation
//!
//! Proves the matchmaking engine can handle massive concurrent throughput.
//!
//! **Setup:**
//! - 4 background worker tasks polling at 100 ms intervals
//! - 1 load-generator injecting 10 000 players over ~5 seconds with
//!   random MMRs in [1000, 2000]
//!
//! **Assertions:**
//! - The engine forms at least 950 matches (≥95% match rate)
//! - The DashMap drains to fewer than 10 players (< 1 full lobby)
//! - Total accounted players (matched + remaining) == total injected

use std::sync::Arc;

use rand::RngExt;
use tokio::time::{Duration, Instant};

use matchmaker_5v5::matchmaker::Matchmaker;
use matchmaker_5v5::player::Player;

/// Number of players to inject during the load test.
const TOTAL_PLAYERS: u64 = 10_000;

/// Number of concurrent worker tasks.
const NUM_WORKERS: usize = 4;

/// Worker tick interval in milliseconds.
const WORKER_TICK_MS: u64 = 100;

/// Duration over which players are injected.
const INJECTION_WINDOW: Duration = Duration::from_secs(5);

/// Extra drain time after injection completes.
const DRAIN_WINDOW: Duration = Duration::from_secs(10);

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn load_test_10k_players() {
    // Wide tolerance (500 base + 20/s expansion) ensures nearly all
    // random MMRs in [1000, 2000] can match.
    let mm = Arc::new(Matchmaker::with_config(500, 20));
    let shutdown = Arc::new(tokio::sync::Notify::new());

    let start = Instant::now();

    // ── Spawn 4 worker tasks ────────────────────────────────────────────
    let mut worker_handles = Vec::with_capacity(NUM_WORKERS);
    for _ in 0..NUM_WORKERS {
        let mm = Arc::clone(&mm);
        let shutdown = Arc::clone(&shutdown);
        worker_handles.push(tokio::spawn(async move {
            mm.run_worker(WORKER_TICK_MS, shutdown).await;
        }));
    }

    // ── Load generator: inject 10 000 players over ~5 seconds ───────────
    // We split into 10 concurrent injector tasks, each responsible for
    // 1 000 players, staggering insertion with small sleeps to simulate
    // realistic arrival patterns.
    let injectors: u64 = 10;
    let per_injector = TOTAL_PLAYERS / injectors;
    let delay_per_player = INJECTION_WINDOW / (per_injector as u32);

    let mut inject_handles = Vec::with_capacity(injectors as usize);
    for chunk in 0..injectors {
        let mm = Arc::clone(&mm);
        inject_handles.push(tokio::spawn(async move {
            for i in 0..per_injector {
                let id = chunk * per_injector + i;
                // Scope the RNG so it doesn't live across the await point
                // (ThreadRng is !Send in rand 0.10).
                let mmr = {
                    let mut rng = rand::rng();
                    rng.random_range(1000..=2000)
                };
                mm.enqueue(Player::new(id, mmr));

                // Stagger injections to simulate realistic arrival.
                tokio::time::sleep(delay_per_player).await;
            }
        }));
    }

    // Wait for all injectors to finish.
    for h in inject_handles {
        h.await.expect("injector panicked");
    }

    let injection_elapsed = start.elapsed();
    println!(
        "Injection complete: {} players in {:.2}s",
        TOTAL_PLAYERS,
        injection_elapsed.as_secs_f64()
    );

    // ── Give workers time to drain the remaining pool ───────────────────
    // Measured from injection end, not from start, so debug-mode builds
    // get a full drain window regardless of how long injection took.
    let drain_deadline = Instant::now() + DRAIN_WINDOW;
    while Instant::now() < drain_deadline && mm.pool_size() >= 10 {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // ── Shut down workers ───────────────────────────────────────────────
    shutdown.notify_waiters();
    for h in worker_handles {
        h.await.expect("worker panicked");
    }

    let total_elapsed = start.elapsed();

    // ── Report ──────────────────────────────────────────────────────────
    let matches = mm.matches_formed();
    let remaining = mm.pool_size();
    let expected_matches = TOTAL_PLAYERS as usize / 10;

    println!("─────────────────────────────────────────────");
    println!("  Total time:       {:.2}s", total_elapsed.as_secs_f64());
    println!("  Players injected: {}", TOTAL_PLAYERS);
    println!("  Matches formed:   {}", matches);
    println!("  Expected matches: {}", expected_matches);
    println!("  Pool remaining:   {}", remaining);
    println!("  Match rate:       {:.1}%", matches as f64 / expected_matches as f64 * 100.0);
    println!(
        "  Throughput:       {:.0} matches/sec",
        matches as f64 / total_elapsed.as_secs_f64()
    );
    println!("─────────────────────────────────────────────");

    // ── Assertions ──────────────────────────────────────────────────────

    // 1. The engine must form the vast majority of possible matches.
    assert!(
        matches >= (expected_matches * 95) / 100,
        "expected at least 95% match rate ({} matches), got {}",
        (expected_matches * 95) / 100,
        matches,
    );

    // 2. Fewer than one full lobby should remain (< 10 players).
    //    The leftover players simply couldn't form a complete group
    //    from the random MMR distribution tail.
    assert!(
        remaining < 10,
        "pool should have fewer than 10 stragglers, has {remaining}"
    );

    // 3. Every player is accounted for: matched + remaining == injected.
    assert_eq!(
        matches * 10 + remaining,
        TOTAL_PLAYERS as usize,
        "matched ({} × 10) + remaining ({}) != injected ({})",
        matches,
        remaining,
        TOTAL_PLAYERS,
    );
}
