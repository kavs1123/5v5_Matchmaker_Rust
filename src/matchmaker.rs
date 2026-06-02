//! The top-level matchmaker that owns the concurrent player pool.
//!
//! [`Matchmaker`] uses a [`DashMap`] — a sharded, concurrent hash-map — as its
//! player pool.  Each shard has its own lock, so writers on different shards
//! never block each other, giving us near-linear throughput scaling with the
//! number of cores.
//!
//! ## Sliding-Window MMR Tolerance
//!
//! Rather than rigid MMR buckets, each ticket's acceptable range *expands*
//! over time:
//!
//! ```text
//! tolerance = base_delta + expansion_rate × seconds_waited
//! ```
//!
//! This continuously trades off match quality against queue time — fresh
//! players get tight matches, while long-waiters gradually loosen their
//! constraints until a game can be formed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use itertools::Itertools;
use tokio::time::Instant;

use crate::player::Player;
use crate::ticket::{Ticket, STATE_QUEUED, STATE_RESERVED};

/// Number of players required to form a full 5v5 lobby.
const LOBBY_SIZE: usize = 10;

/// The result of a successfully formed match, with optimally balanced teams.
#[derive(Debug)]
pub struct FormedMatch {
    /// The first team (5 players).
    pub team_a: Vec<Player>,
    /// The second team (5 players).
    pub team_b: Vec<Player>,
    /// Average MMR of team A.
    pub team_a_avg_mmr: f64,
    /// Average MMR of team B.
    pub team_b_avg_mmr: f64,
}

/// Splits 10 players into two optimally balanced teams of 5.
///
/// # Algorithm
///
/// Brute-force enumeration of all C(10, 5) = 252 ways to choose 5 players
/// for Team A.  The remaining 5 automatically form Team B.  The partition
/// with the smallest `|sum(A) - sum(B)|` wins.
///
/// # Complexity
///
/// Strictly **O(1)** relative to queue size — exactly 252 iterations
/// regardless of how many players are in the pool.
///
/// # Panics
///
/// Panics if `players.len() != 10`.
pub fn balance_teams(players: Vec<Player>) -> (Vec<Player>, Vec<Player>) {
    assert_eq!(players.len(), 10, "balance_teams requires exactly 10 players");

    let total_mmr: i32 = players.iter().map(|p| p.mmr).sum();

    // Find the 5-element subset of indices whose MMR sum is closest to
    // total_mmr / 2.  That minimises |sum(A) - sum(B)|.
    let mut best_diff = i32::MAX;
    let mut best_indices: Vec<usize> = Vec::new();

    for combo in (0..10usize).combinations(5) {
        let team_a_sum: i32 = combo.iter().map(|&i| players[i].mmr).sum();
        let team_b_sum = total_mmr - team_a_sum;
        let diff = (team_a_sum - team_b_sum).abs();

        if diff < best_diff {
            best_diff = diff;
            best_indices = combo;
            if diff == 0 {
                break; // perfect split — can't improve
            }
        }
    }

    // Partition players into the two teams by index.
    let team_a_set: std::collections::HashSet<usize> =
        best_indices.into_iter().collect();

    let mut team_a = Vec::with_capacity(5);
    let mut team_b = Vec::with_capacity(5);

    for (i, player) in players.into_iter().enumerate() {
        if team_a_set.contains(&i) {
            team_a.push(player);
        } else {
            team_b.push(player);
        }
    }

    (team_a, team_b)
}

/// High-performance 5v5 matchmaker backed by a sharded concurrent map.
///
/// # Concurrency Model
///
/// * **Player pool** — `Arc<DashMap<u64, Arc<Ticket>>>`: the `DashMap` shards
///   reads/writes across multiple internal locks so that concurrent `enqueue`
///   and future `match` operations rarely contend.  Each `Ticket` is wrapped
///   in an `Arc` so matcher threads can hold references without keeping a
///   shard lock open.
///
/// * **Matches formed** — `AtomicUsize`: a lock-free counter incremented with
///   a single `fetch_add` after a match is committed.  Zero contention for
///   readers, minimal contention for writers.
///
/// # MMR Tolerance
///
/// * `base_delta` — minimum MMR range even for a brand-new ticket.
/// * `expansion_rate` — additional MMR points added per second of wait time.
#[derive(Debug)]
pub struct Matchmaker {
    /// The concurrent player pool.  Keyed by player ID.
    pub pool: Arc<DashMap<u64, Arc<Ticket>>>,

    /// Lock-free counter of total matches formed since creation.
    pub matches_formed: AtomicUsize,

    /// Minimum MMR tolerance applied to every ticket regardless of wait time.
    pub base_delta: i32,

    /// MMR points added to tolerance per second of queue time.
    pub expansion_rate: i32,
}

impl Matchmaker {
    /// Creates a new matchmaker with default tolerance parameters
    /// (`base_delta = 20`, `expansion_rate = 5`).
    pub fn new() -> Self {
        Self {
            pool: Arc::new(DashMap::new()),
            matches_formed: AtomicUsize::new(0),
            base_delta: 20,
            expansion_rate: 5,
        }
    }

    /// Creates a new matchmaker with custom tolerance parameters.
    pub fn with_config(base_delta: i32, expansion_rate: i32) -> Self {
        Self {
            pool: Arc::new(DashMap::new()),
            matches_formed: AtomicUsize::new(0),
            base_delta,
            expansion_rate,
        }
    }

    /// Enqueues a player into the matchmaking pool.
    ///
    /// The player is wrapped in a [`Ticket`] (state = `QUEUED`) and inserted
    /// into the sharded map.  This operation only locks the single shard that
    /// the player's ID hashes to, so thousands of concurrent enqueues will
    /// spread across shards with minimal contention.
    ///
    /// Returns `true` if the player was freshly inserted, `false` if a ticket
    /// with the same player ID already existed (in which case the pool is
    /// **not** modified).
    pub fn enqueue(&self, player: Player) -> bool {
        let id = player.id;
        let ticket = Arc::new(Ticket::new(player));

        // `entry` API locks only the relevant shard.
        use dashmap::Entry;
        match self.pool.entry(id) {
            Entry::Vacant(slot) => {
                slot.insert(ticket);
                true
            }
            Entry::Occupied(_) => {
                // Player already in pool — reject the duplicate.
                false
            }
        }
    }

    // ── Sliding-Window Tolerance ────────────────────────────────────────

    /// Computes the current MMR tolerance for a ticket based on how long it
    /// has been waiting in the queue.
    ///
    /// ```text
    /// tolerance = base_delta + expansion_rate × seconds_waited
    /// ```
    ///
    /// The `now` parameter is accepted explicitly so callers (and tests) can
    /// control the reference instant.
    pub fn current_tolerance(&self, ticket: &Ticket, now: Instant) -> i32 {
        let waited = now.duration_since(ticket.player.joined_at);
        let seconds = waited.as_secs_f64();
        self.base_delta + (self.expansion_rate as f64 * seconds) as i32
    }

    // ── Candidate Lobby Search ──────────────────────────────────────────

    /// Scans the pool for a group of [`LOBBY_SIZE`] compatible, `QUEUED`
    /// tickets.
    ///
    /// # Algorithm
    ///
    /// 1. **Snapshot** — Iterate over the `DashMap`, cloning `Arc<Ticket>`
    ///    refs for every `QUEUED` ticket.  Because `DashMap::iter()` locks
    ///    only one shard at a time and we immediately clone the `Arc`, the
    ///    shard lock is held for nanoseconds — writes on other shards (and
    ///    even the same shard, once we move on) are never blocked.
    ///
    /// 2. **Sort by age** — Oldest tickets first, so the anchor is the
    ///    longest-waiting player.  This provides wait-time fairness.
    ///
    /// 3. **Anchor + expand** — For each candidate anchor, compute its
    ///    tolerance window and greedily collect up to 9 peers whose MMR
    ///    falls within that window.  The first anchor that produces a full
    ///    lobby wins.
    ///
    /// # Returns
    ///
    /// * `Some(Vec<Arc<Ticket>>)` of length [`LOBBY_SIZE`] if a viable lobby
    ///   was found.
    /// * `None` if no anchor can currently gather enough compatible players.
    ///
    /// # Note
    ///
    /// This method does **not** modify ticket states.  The caller is
    /// responsible for reserving the returned tickets (Phase 3).
    pub fn find_candidate_lobby(&self) -> Option<Vec<Arc<Ticket>>> {
        let now = Instant::now();

        // ── Step 1: snapshot all QUEUED tickets ─────────────────────────
        // DashMap::iter() acquires one shard lock at a time and releases it
        // before moving to the next shard, so concurrent writes are
        // effectively unblocked.
        let mut queued: Vec<Arc<Ticket>> = self
            .pool
            .iter()
            .filter(|entry| entry.value().state() == STATE_QUEUED)
            .map(|entry| Arc::clone(entry.value()))
            .collect();

        if queued.len() < LOBBY_SIZE {
            return None;
        }

        // ── Step 2: sort oldest-first for wait-time fairness ────────────
        queued.sort_by(|a, b| a.player.joined_at.cmp(&b.player.joined_at));

        // ── Step 3: try each candidate anchor ───────────────────────────
        for anchor_idx in 0..queued.len() {
            let anchor = &queued[anchor_idx];
            let anchor_mmr = anchor.player.mmr;
            let tolerance = self.current_tolerance(anchor, now);

            let mmr_lo = anchor_mmr - tolerance;
            let mmr_hi = anchor_mmr + tolerance;

            let mut lobby: Vec<Arc<Ticket>> = Vec::with_capacity(LOBBY_SIZE);
            lobby.push(Arc::clone(anchor));

            for (i, candidate) in queued.iter().enumerate() {
                if i == anchor_idx {
                    continue;
                }
                if candidate.player.mmr >= mmr_lo && candidate.player.mmr <= mmr_hi {
                    lobby.push(Arc::clone(candidate));
                    if lobby.len() == LOBBY_SIZE {
                        return Some(lobby);
                    }
                }
            }
            // Not enough peers for this anchor — try the next one.
        }

        None
    }

    // ── Two-Phase Commit Match Formation ─────────────────────────────────

    /// Attempts to atomically form a match from the current pool.
    ///
    /// # Two-Phase Commit Protocol
    ///
    /// 1. **Discover** — Call [`find_candidate_lobby`] to get 10 candidate
    ///    tickets.  This is a read-only snapshot; no state is modified.
    ///
    /// 2. **Phase 1: Reserve** — Iterate through the 10 candidates and
    ///    `compare_exchange` each ticket's state from `QUEUED` → `RESERVED`
    ///    using `Acquire` / `Relaxed` ordering.  If *any* CAS fails (another
    ///    thread got there first), **abort**: roll back every ticket we
    ///    already reserved back to `QUEUED` using `Release` ordering.
    ///
    /// 3. **Phase 2: Commit** — All 10 CAS operations succeeded.  Remove
    ///    each player from the `DashMap` and bump `matches_formed` with a
    ///    lock-free `fetch_add`.
    ///
    /// # Concurrency Guarantees
    ///
    /// * **No global lock** — the only synchronisation is per-ticket CAS on
    ///   the `AtomicU8` state and per-shard DashMap locks for removal.
    /// * **No double-booking** — if two threads find overlapping candidate
    ///   sets, at most one can win the CAS race on the shared ticket(s);
    ///   the loser rolls back cleanly.
    /// * **No orphaned reservations** — on abort, every successfully-
    ///   reserved ticket is restored to `QUEUED` before returning.
    ///
    /// # Returns
    ///
    /// `Some(FormedMatch)` with balanced teams if a match was committed,
    /// `None` if no lobby was found or the reservation phase was lost to
    /// a concurrent thread.
    pub fn attempt_match_formation(&self) -> Option<FormedMatch> {
        // ── Discover ────────────────────────────────────────────────────
        let candidates = match self.find_candidate_lobby() {
            Some(c) => c,
            None => return None,
        };

        // ── Phase 1: Reserve ────────────────────────────────────────────
        // Track how many tickets we've successfully reserved so we can
        // roll back exactly that many on failure.
        let mut reserved_count: usize = 0;

        for ticket in &candidates {
            let cas = ticket.state.compare_exchange(
                STATE_QUEUED,
                STATE_RESERVED,
                Ordering::Acquire,  // success: acquire visibility of prior writes
                Ordering::Relaxed,  // failure: we only need to know it failed
            );

            if cas.is_ok() {
                reserved_count += 1;
            } else {
                // ── Abort: roll back everything we reserved so far ───
                for rollback_ticket in &candidates[..reserved_count] {
                    rollback_ticket
                        .state
                        .store(STATE_QUEUED, Ordering::Release);
                }
                return None;
            }
        }

        // ── Phase 2: Commit ─────────────────────────────────────────────
        // All 10 tickets are now RESERVED by us.  Remove them from the
        // pool — each `remove` locks only the target shard.
        for ticket in &candidates {
            self.pool.remove(&ticket.player.id);
        }

        self.matches_formed.fetch_add(1, Ordering::Relaxed);

        // ── Phase 3: Balance Teams ──────────────────────────────────────
        let players: Vec<Player> = candidates
            .iter()
            .map(|t| t.player.clone())
            .collect();

        let (team_a, team_b) = balance_teams(players);

        let team_a_avg = team_a.iter().map(|p| p.mmr as f64).sum::<f64>() / 5.0;
        let team_b_avg = team_b.iter().map(|p| p.mmr as f64).sum::<f64>() / 5.0;

        println!(
            "[Match #{}] Team A avg MMR: {:.1} | Team B avg MMR: {:.1} | Δ = {:.1}",
            self.matches_formed(),
            team_a_avg,
            team_b_avg,
            (team_a_avg - team_b_avg).abs(),
        );

        Some(FormedMatch {
            team_a,
            team_b,
            team_a_avg_mmr: team_a_avg,
            team_b_avg_mmr: team_b_avg,
        })
    }

    /// Returns the number of players currently in the pool.
    pub fn pool_size(&self) -> usize {
        self.pool.len()
    }

    /// Returns the total number of matches formed (lock-free read).
    pub fn matches_formed(&self) -> usize {
        self.matches_formed.load(Ordering::Relaxed)
    }

    // ── Async Worker Loop ───────────────────────────────────────────────

    /// Runs a continuous matchmaking worker on a fixed interval.
    ///
    /// Each tick, the worker greedily calls [`attempt_match_formation`] in
    /// a loop until no more matches can be formed, then sleeps until the
    /// next interval fires.  Multiple workers can run concurrently — the
    /// two-phase CAS protocol ensures they never double-book.
    ///
    /// The worker runs until the provided `shutdown` token is cancelled.
    ///
    /// # Arguments
    ///
    /// * `tick_ms` — Interval between match-formation sweeps, in
    ///   milliseconds.
    /// * `shutdown` — A [`tokio_util::sync::CancellationToken`]-style
    ///   signal.  We use a simple `Arc<tokio::sync::Notify>` here for
    ///   zero extra dependencies.
    pub async fn run_worker(
        self: &Arc<Self>,
        tick_ms: u64,
        shutdown: Arc<tokio::sync::Notify>,
    ) {
        let mut interval = tokio::time::interval(
            std::time::Duration::from_millis(tick_ms),
        );

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    // Drain as many matches as possible this tick.
                    while self.attempt_match_formation().is_some() {}
                }
                _ = shutdown.notified() => {
                    // Do one final drain before exiting.
                    while self.attempt_match_formation().is_some() {}
                    return;
                }
            }
        }
    }
}

impl Default for Matchmaker {
    fn default() -> Self {
        Self::new()
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ticket::{STATE_QUEUED, STATE_RESERVED};
    use std::time::Duration;

    // ── Phase 1 tests (preserved) ───────────────────────────────────────

    #[test]
    fn enqueue_single_player() {
        let mm = Matchmaker::new();
        let player = Player::new(1, 1500);
        assert!(mm.enqueue(player));
        assert_eq!(mm.pool_size(), 1);
    }

    #[test]
    fn enqueue_rejects_duplicate() {
        let mm = Matchmaker::new();
        mm.enqueue(Player::new(42, 1200));
        // Same ID → should be rejected.
        assert!(!mm.enqueue(Player::new(42, 1300)));
        assert_eq!(mm.pool_size(), 1);
    }

    #[test]
    fn enqueue_multiple_players() {
        let mm = Matchmaker::new();
        for id in 0..100 {
            assert!(mm.enqueue(Player::new(id, 1000 + id as i32)));
        }
        assert_eq!(mm.pool_size(), 100);
    }

    #[test]
    fn ticket_starts_queued() {
        let mm = Matchmaker::new();
        mm.enqueue(Player::new(7, 2000));

        let ticket = mm.pool.get(&7).unwrap();
        assert_eq!(ticket.state(), STATE_QUEUED);
    }

    #[test]
    fn ticket_try_reserve_works() {
        let mm = Matchmaker::new();
        mm.enqueue(Player::new(7, 2000));

        let ticket = mm.pool.get(&7).unwrap();
        assert!(ticket.try_reserve());
        assert_eq!(ticket.state(), STATE_RESERVED);
        // Second reserve attempt must fail.
        assert!(!ticket.try_reserve());
    }

    #[test]
    fn ticket_release_returns_to_queued() {
        let mm = Matchmaker::new();
        mm.enqueue(Player::new(7, 2000));

        let ticket = mm.pool.get(&7).unwrap();
        ticket.try_reserve();
        ticket.release();
        assert_eq!(ticket.state(), STATE_QUEUED);
        // Can reserve again after release.
        assert!(ticket.try_reserve());
    }

    #[test]
    fn matches_formed_starts_at_zero() {
        let mm = Matchmaker::new();
        assert_eq!(mm.matches_formed(), 0);
    }

    #[tokio::test]
    async fn concurrent_enqueue_is_safe() {
        let mm = Arc::new(Matchmaker::new());
        let mut handles = Vec::new();

        for chunk_start in (0..1000).step_by(100) {
            let mm = Arc::clone(&mm);
            handles.push(tokio::spawn(async move {
                for id in chunk_start..chunk_start + 100 {
                    mm.enqueue(Player::new(id, 1500));
                }
            }));
        }

        for handle in handles {
            handle.await.unwrap();
        }

        assert_eq!(mm.pool_size(), 1000);
    }

    // ── Phase 2 tests: Sliding-Window Tolerance ─────────────────────────

    #[tokio::test]
    async fn tolerance_at_zero_wait() {
        // A freshly enqueued ticket should have tolerance ≈ base_delta.
        let mm = Matchmaker::with_config(20, 5);
        let now = Instant::now();
        let player = Player::with_joined_at(1, 1500, now);
        let ticket = Ticket::new(player);

        let tol = mm.current_tolerance(&ticket, now);
        assert_eq!(tol, 20, "tolerance at t=0 should equal base_delta");
    }

    #[tokio::test]
    async fn tolerance_expands_over_time() {
        let mm = Matchmaker::with_config(20, 5);
        let now = Instant::now();
        // Player joined 10 seconds ago.
        let joined = now - Duration::from_secs(10);
        let player = Player::with_joined_at(1, 1500, joined);
        let ticket = Ticket::new(player);

        // tolerance = 20 + 5 * 10 = 70
        let tol = mm.current_tolerance(&ticket, now);
        assert_eq!(tol, 70);
    }

    #[tokio::test]
    async fn tolerance_with_fractional_seconds() {
        let mm = Matchmaker::with_config(20, 10);
        let now = Instant::now();
        let joined = now - Duration::from_millis(2500); // 2.5 seconds
        let player = Player::with_joined_at(1, 1500, joined);
        let ticket = Ticket::new(player);

        // tolerance = 20 + (10 * 2.5) as i32 = 20 + 25 = 45
        let tol = mm.current_tolerance(&ticket, now);
        assert_eq!(tol, 45);
    }

    #[tokio::test]
    async fn find_candidate_lobby_returns_none_when_too_few() {
        let mm = Matchmaker::new();
        // Only 5 players — not enough for a 10-player lobby.
        for id in 1..=5 {
            mm.enqueue(Player::new(id, 1500));
        }
        assert!(mm.find_candidate_lobby().is_none());
    }

    #[tokio::test]
    async fn find_candidate_lobby_returns_10_compatible() {
        // base_delta = 100, expansion_rate = 0 → fixed ±100 window.
        let mm = Matchmaker::with_config(100, 0);

        // 10 players all within 100 MMR of each other (1450..1550).
        for id in 0..10 {
            mm.enqueue(Player::new(id, 1450 + (id as i32 * 10)));
        }

        let lobby = mm.find_candidate_lobby();
        assert!(lobby.is_some(), "should find a lobby with 10 close players");
        assert_eq!(lobby.unwrap().len(), 10);
    }

    #[tokio::test]
    async fn find_candidate_lobby_rejects_outliers() {
        // Tight tolerance: ±10 MMR, no expansion.
        let mm = Matchmaker::with_config(10, 0);

        // 9 players clustered at 1500.
        for id in 0..9 {
            mm.enqueue(Player::new(id, 1500));
        }
        // 1 outlier at 2000 — far outside anyone's tolerance.
        mm.enqueue(Player::new(99, 2000));

        assert!(
            mm.find_candidate_lobby().is_none(),
            "9 compatible + 1 outlier should not form a lobby"
        );
    }

    #[tokio::test]
    async fn find_candidate_lobby_anchor_is_oldest() {
        // base_delta = 50, no expansion.
        let mm = Matchmaker::with_config(50, 0);
        let now = Instant::now();

        // The oldest player (id=0) joined 60 s ago at MMR 1500.
        let oldest_joined = now - Duration::from_secs(60);
        mm.enqueue(Player::with_joined_at(0, 1500, oldest_joined));

        // 9 newer players within ±50 of 1500.
        for id in 1..10 {
            mm.enqueue(Player::with_joined_at(
                id,
                1480 + (id as i32 * 4), // 1484..1516
                now,
            ));
        }

        let lobby = mm.find_candidate_lobby().unwrap();
        // The first entry in the lobby should be the anchor (oldest player).
        assert_eq!(
            lobby[0].player.id, 0,
            "anchor should be the longest-waiting player"
        );
    }

    // ── Phase 3 tests: Two-Phase Commit Match Formation ─────────────────

    #[test]
    fn attempt_match_happy_path() {
        let mm = Matchmaker::with_config(1000, 0);
        for id in 0..10u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        assert!(mm.attempt_match_formation().is_some());
        assert_eq!(mm.matches_formed(), 1);
        assert_eq!(mm.pool_size(), 0, "all 10 players should be removed");
    }

    #[test]
    fn attempt_match_not_enough_players() {
        let mm = Matchmaker::with_config(1000, 0);
        for id in 0..5u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        assert!(mm.attempt_match_formation().is_none());
        assert_eq!(mm.matches_formed(), 0);
        assert_eq!(mm.pool_size(), 5, "pool should be untouched");
    }

    #[test]
    fn attempt_match_rolls_back_on_conflict() {
        // Simulate another thread having already reserved one ticket.
        let mm = Matchmaker::with_config(1000, 0);
        for id in 0..10u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        // Pre-reserve one ticket to poison the candidate set.
        {
            let ticket = mm.pool.get(&5).unwrap();
            assert!(ticket.try_reserve());
        }

        // attempt_match_formation should discover the conflict and roll back.
        let result = mm.attempt_match_formation();
        assert!(result.is_none(), "should fail because ticket 5 is already RESERVED");
        assert_eq!(mm.matches_formed(), 0);
        assert_eq!(mm.pool_size(), 10, "no players should be removed");

        // Every ticket that was temporarily reserved by the attempt must
        // be rolled back to QUEUED.  Only ticket 5 should remain RESERVED
        // (it was pre-reserved, not by our attempt).
        for id in 0..10u64 {
            let ticket = mm.pool.get(&id).unwrap();
            if id == 5 {
                assert_eq!(
                    ticket.state(), STATE_RESERVED,
                    "pre-reserved ticket should stay RESERVED"
                );
            } else {
                assert_eq!(
                    ticket.state(), STATE_QUEUED,
                    "ticket {id} should be rolled back to QUEUED"
                );
            }
        }
    }

    #[test]
    fn attempt_match_rollback_frees_for_retry() {
        let mm = Matchmaker::with_config(1000, 0);
        for id in 0..10u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        // Poison ticket 0 → first attempt fails.
        {
            let t = mm.pool.get(&0).unwrap();
            t.try_reserve();
        }
        assert!(mm.attempt_match_formation().is_none());

        // Release the poison → second attempt should succeed.
        {
            let t = mm.pool.get(&0).unwrap();
            t.release();
        }
        assert!(mm.attempt_match_formation().is_some());
        assert_eq!(mm.matches_formed(), 1);
        assert_eq!(mm.pool_size(), 0);
    }

    #[test]
    fn two_threads_race_no_double_booking() {
        // 10 players, 2 threads — at most ONE match can ever form.
        let mm = Arc::new(Matchmaker::with_config(1000, 0));
        for id in 0..10u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        let barrier = Arc::new(std::sync::Barrier::new(2));

        let mm1 = Arc::clone(&mm);
        let b1 = Arc::clone(&barrier);
        let h1 = std::thread::spawn(move || {
            b1.wait();
            mm1.attempt_match_formation()
        });

        let mm2 = Arc::clone(&mm);
        let b2 = Arc::clone(&barrier);
        let h2 = std::thread::spawn(move || {
            b2.wait();
            mm2.attempt_match_formation()
        });

        let r1 = h1.join().expect("thread 1 panicked");
        let r2 = h2.join().expect("thread 2 panicked");

        let total = mm.matches_formed();

        assert!(
            !(r1.is_some() && r2.is_some()),
            "DOUBLE-BOOKING: both threads formed a match from the same 10 players!"
        );
        assert!(total <= 1, "formed {total} matches from only 10 players");

        if total == 1 {
            assert_eq!(mm.pool_size(), 0);
        } else {
            assert_eq!(mm.pool_size(), 10);
            for id in 0..10u64 {
                let t = mm.pool.get(&id).unwrap();
                assert_eq!(
                    t.state(), STATE_QUEUED,
                    "ticket {id} should be QUEUED after mutual abort"
                );
            }
        }
    }

    #[test]
    fn stress_no_double_booking_many_threads() {
        let mm = Arc::new(Matchmaker::with_config(1000, 0));
        for id in 0..100u64 {
            mm.enqueue(Player::new(id, 1500));
        }

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let mm = Arc::clone(&mm);
                let b = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    b.wait();
                    let mut wins = 0u32;
                    while mm.attempt_match_formation().is_some() {
                        wins += 1;
                    }
                    wins
                })
            })
            .collect();

        let total_wins: u32 = handles
            .into_iter()
            .map(|h| h.join().expect("worker panicked"))
            .sum();

        assert_eq!(mm.matches_formed(), 10);
        assert_eq!(total_wins, 10);
        assert_eq!(mm.pool_size(), 0);
    }

    // ── Phase 4 tests: Team Balance Optimization ────────────────────────

    #[test]
    fn balance_teams_perfect_split() {
        // All 10 players at 1500 → perfect 0 delta.
        let players: Vec<Player> = (0..10)
            .map(|id| Player::new(id, 1500))
            .collect();

        let (a, b) = balance_teams(players);
        assert_eq!(a.len(), 5);
        assert_eq!(b.len(), 5);

        let sum_a: i32 = a.iter().map(|p| p.mmr).sum();
        let sum_b: i32 = b.iter().map(|p| p.mmr).sum();
        assert_eq!((sum_a - sum_b).abs(), 0);
    }

    #[test]
    fn balance_teams_minimises_delta() {
        // Deliberately skewed MMRs: 1000,1100,1200,1300,1400,1500,1600,1700,1800,1900
        // Total = 14500, ideal half = 7250.
        // Best split: {1000,1400,1500,1600,1900} = 7400  vs
        //             {1100,1200,1300,1700,1800} = 7100  → Δ=300?  Let's let
        // the algorithm find the true optimum.
        let mmrs = [1000, 1100, 1200, 1300, 1400, 1500, 1600, 1700, 1800, 1900];
        let players: Vec<Player> = mmrs
            .iter()
            .enumerate()
            .map(|(i, &mmr)| Player::new(i as u64, mmr))
            .collect();

        let (a, b) = balance_teams(players);
        let sum_a: i32 = a.iter().map(|p| p.mmr).sum();
        let sum_b: i32 = b.iter().map(|p| p.mmr).sum();
        let diff = (sum_a - sum_b).abs();

        // Total is 14500 (odd when halved → 7250), so the best possible
        // Δ is 0 (since sums are integers and 14500 is even → both can be 7250).
        assert_eq!(sum_a + sum_b, 14500);
        // The brute-force must find the global optimum.
        // Best: {1000,1200,1500,1700,1900}=7300 vs {1100,1300,1400,1600,1800}=7200 → Δ=100
        // Actually let's just verify the diff is small and both teams sum correctly.
        assert!(
            diff <= 100,
            "expected ≤100 MMR delta, got {diff}"
        );
    }

    #[test]
    fn balance_teams_preserves_all_players() {
        let players: Vec<Player> = (0..10)
            .map(|id| Player::new(id, 1000 + id as i32 * 100))
            .collect();
        let original_ids: std::collections::HashSet<u64> =
            players.iter().map(|p| p.id).collect();

        let (a, b) = balance_teams(players);
        let mut result_ids: std::collections::HashSet<u64> =
            a.iter().map(|p| p.id).collect();
        result_ids.extend(b.iter().map(|p| p.id));

        assert_eq!(result_ids, original_ids, "all players must be preserved");
        assert_eq!(a.len() + b.len(), 10);
    }

    #[test]
    fn balance_teams_single_outlier() {
        // 9 players at 1500, 1 at 2000.  The outlier must land in one team
        // and the algorithm must compensate.
        let mut players: Vec<Player> = (0..9)
            .map(|id| Player::new(id, 1500))
            .collect();
        players.push(Player::new(9, 2000));

        let (a, b) = balance_teams(players);
        let sum_a: i32 = a.iter().map(|p| p.mmr).sum();
        let sum_b: i32 = b.iter().map(|p| p.mmr).sum();
        let diff = (sum_a - sum_b).abs();

        // Total = 13500 + 2000 = 15500.  Best split: put the 2000-player
        // with 4 × 1500 = 8000 vs 5 × 1500 = 7500 → Δ = 500.
        assert_eq!(diff, 500);
    }

    #[test]
    fn attempt_match_returns_balanced_teams() {
        let mm = Matchmaker::with_config(1000, 0);
        let mmrs = [1000, 1100, 1200, 1300, 1400, 1500, 1600, 1700, 1800, 1900];
        for (id, &mmr) in mmrs.iter().enumerate() {
            mm.enqueue(Player::new(id as u64, mmr));
        }

        let result = mm.attempt_match_formation().expect("should form a match");

        assert_eq!(result.team_a.len(), 5);
        assert_eq!(result.team_b.len(), 5);

        let delta = (result.team_a_avg_mmr - result.team_b_avg_mmr).abs();
        assert!(
            delta <= 30.0,
            "team avg MMR delta should be small, got {delta:.1}"
        );
    }

    #[test]
    #[should_panic(expected = "balance_teams requires exactly 10 players")]
    fn balance_teams_panics_on_wrong_count() {
        let players: Vec<Player> = (0..7)
            .map(|id| Player::new(id, 1500))
            .collect();
        balance_teams(players);
    }
}
