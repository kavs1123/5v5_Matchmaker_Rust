# 5v5 Matchmaker Engine

A high-performance, lock-free 5v5 competitive matchmaking engine built in Rust. Designed to handle thousands of concurrent players with minimal contention through sharded data structures, atomic state machines, and a two-phase commit protocol.

## Deliverables

| # | Deliverable | Link |
|---|---|---|
| 1 | **Simulation Script** — 10,000-player load test with 4 concurrent workers | [`tests/load_test.rs`](tests/load_test.rs) |
| 2 | **README Document** — Engineering write-up, complexity analysis, trade-offs | [`README.md`](README.md) *(this file)* |

> **Run the simulation:** `cargo test --test load_test -- --nocapture`

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Project Structure](#project-structure)
- [Engineering Challenges & Solutions](#engineering-challenges--solutions)
  - [1. Sliding-Window MMR Tolerance](#1-sliding-window-mmr-tolerance)
  - [2. Concurrent Pool Management](#2-concurrent-pool-management)
  - [3. Two-Phase Commit Reservation](#3-two-phase-commit-reservation)
  - [4. Optimal Team Balancing](#4-optimal-team-balancing)
- [Time & Space Complexity Analysis](#time--space-complexity-analysis)
- [Scaling Challenges & Trade-offs](#scaling-challenges--trade-offs)
- [Running the Project](#running-the-project)

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────┐
│                        Matchmaker                                │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐     │
│  │           DashMap<u64, Arc<Ticket>>                     │     │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐      │     │
│  │  │ Shard 0 │ │ Shard 1 │ │ Shard 2 │ │ Shard N │      │     │
│  │  │ ┌─────┐ │ │ ┌─────┐ │ │ ┌─────┐ │ │ ┌─────┐ │      │     │
│  │  │ │T T T│ │ │ │T T T│ │ │ │T T T│ │ │ │T T T│ │      │     │
│  │  │ └─────┘ │ │ └─────┘ │ │ └─────┘ │ │ └─────┘ │      │     │
│  │  └─────────┘ └─────────┘ └─────────┘ └─────────┘      │     │
│  └─────────────────────────────────────────────────────────┘     │
│                                                                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐        │
│  │ Worker 0 │  │ Worker 1 │  │ Worker 2 │  │ Worker 3 │        │
│  │  scan →  │  │  scan →  │  │  scan →  │  │  scan →  │        │
│  │  CAS  →  │  │  CAS  →  │  │  CAS  →  │  │  CAS  →  │        │
│  │  commit  │  │  commit  │  │  commit  │  │  commit  │        │
│  └──────────┘  └──────────┘  └──────────┘  └──────────┘        │
│                                                                  │
│  matches_formed: AtomicUsize                                     │
└──────────────────────────────────────────────────────────────────┘
```

Each **Ticket** wraps a `Player` with an `AtomicU8` state field, enabling lock-free state transitions via compare-and-swap (CAS). The `DashMap` partitions the player pool across independently-locked shards, so concurrent reads and writes on different shards never block each other.

---

## Project Structure

```
src/
├── lib.rs           # Crate root — module exports
├── main.rs          # Minimal entrypoint (smoke test)
├── player.rs        # Player struct: id, mmr, joined_at
├── ticket.rs        # Ticket: Player + AtomicU8 state (QUEUED/RESERVED)
└── matchmaker.rs    # Core engine: pool, tolerance, matching, balancing
tests/
└── load_test.rs     # 10,000-player load simulation (4 workers, 10 injectors)
```

---

## Engineering Challenges & Solutions

### 1. Sliding-Window MMR Tolerance

**Problem:** Fixed MMR buckets force a hard trade-off between match quality and queue time. Tight buckets produce high-quality matches but leave edge-case players stranded. Wide buckets fill games fast but produce unfair matches.

**Solution:** A continuous, time-expanding tolerance window:

```
tolerance(t) = base_delta + expansion_rate × t
```

Where:
- `base_delta` (default: 20 MMR) — minimum range applied to every ticket at `t = 0`
- `expansion_rate` (default: 5 MMR/s) — linear expansion per second of queue time
- `t` — elapsed seconds since the player entered the queue (`Instant::now() - joined_at`)

A player who has waited 10 seconds accepts opponents within ±70 MMR (`20 + 5 × 10`). A player who has waited 60 seconds accepts ±320 MMR. This creates a smooth, continuous trade-off: fresh tickets get tight matches, while long-waiters gradually relax constraints until a game becomes viable.

**Anchor selection** prioritizes the oldest ticket in the pool, providing wait-time fairness — the player who has waited longest always gets matched first.

### 2. Concurrent Pool Management

**Problem:** A global `Mutex<HashMap>` would serialize all enqueue and match operations, bottlenecking throughput at a single lock.

**Solution:** A layered concurrency architecture with zero global locks:

| Layer | Primitive | Purpose |
|---|---|---|
| **Pool** | `Arc<DashMap<u64, Arc<Ticket>>>` | Sharded concurrent hash map; each shard has its own `RwLock`, so operations on different shards never contend |
| **Ticket State** | `AtomicU8` | Lock-free CAS transitions (`QUEUED → RESERVED`) enable multiple matcher threads to race without locks |
| **Match Counter** | `AtomicUsize` | `fetch_add` for lockless increment after each successful match commit |
| **Ticket Refs** | `Arc<Ticket>` | Allows matcher threads to hold ticket references after releasing the DashMap shard lock |

**Read path (scan):** `DashMap::iter()` acquires one shard lock at a time and releases it before advancing to the next shard. The `Arc<Ticket>` is cloned immediately, so the shard lock is held for nanoseconds. Concurrent writes on other shards (and even the same shard, once the iterator moves on) proceed unimpeded.

**Write path (enqueue):** The `entry()` API locks only the single shard targeted by the player's ID hash. Thousands of concurrent enqueues distribute across shards with minimal contention.

### 3. Two-Phase Commit Reservation

**Problem:** Multiple worker threads scan the pool simultaneously and may find overlapping candidate sets. Without coordination, two threads could both claim the same player — a double-booking.

**Solution:** A strict two-phase commit protocol using per-ticket atomic CAS:

```
Phase 1: RESERVE         Phase 2: COMMIT
┌─────────────────┐      ┌─────────────────┐
│ for ticket in   │      │ for ticket in   │
│   candidates:   │      │   candidates:   │
│                 │      │                 │
│   CAS(QUEUED →  │─OK──▶│   pool.remove() │
│       RESERVED) │      │                 │
│                 │      │ fetch_add(1)    │
│   if FAIL:      │      └─────────────────┘
│     rollback()  │
│     return None  │
└─────────────────┘
```

**Phase 1 (Reserve):** Iterate through 10 candidate tickets, performing `compare_exchange(QUEUED, RESERVED, Acquire, Relaxed)` on each ticket's `AtomicU8`. If any CAS fails (another thread already reserved that ticket), immediately **abort**: restore all previously-reserved tickets to `QUEUED` via `store(QUEUED, Release)`.

**Phase 2 (Commit):** All 10 CAS operations succeeded — this thread has exclusive ownership. Remove each ticket from the `DashMap` and increment `matches_formed` with `fetch_add`.

**Guarantees:**
- **No double-booking:** The CAS is the single serialization point. Exactly one thread wins the race on any shared ticket; all losers roll back cleanly.
- **No orphaned reservations:** On abort, every successfully-reserved ticket is restored to `QUEUED` before the function returns.
- **No global lock:** The only synchronization is per-ticket CAS (1 byte) and per-shard DashMap locks for removal.

**Memory Ordering Rationale:**
- `Acquire` on CAS success ensures the winning thread sees all prior writes to the ticket.
- `Relaxed` on CAS failure is sufficient — we only need to know the CAS didn't succeed.
- `Release` on rollback ensures the restored `QUEUED` state is visible to all subsequent `Acquire` loads.

### 4. Optimal Team Balancing

**Problem:** 10 matched players must be split into two fair teams of 5 with minimal MMR imbalance.

**Solution:** Combinatorial brute-force over all `C(10, 5) = 252` partitions:

```
For each of the 252 ways to choose 5 players for Team A:
    Team B = remaining 5 players
    delta = |sum(Team A MMR) - sum(Team B MMR)|
    track minimum delta

Return the partition with the smallest delta.
```

This is **globally optimal** — no heuristic or approximation. The search space is bounded at exactly 252 iterations regardless of queue size, making the complexity **O(1)** relative to pool size.

**Early termination:** If a perfect split (`delta = 0`) is found, the search short-circuits immediately.

---

## Time & Space Complexity Analysis

| Operation | Time Complexity | Notes |
|---|---|---|
| `enqueue(player)` | **O(1)** amortized | Single DashMap shard lock + hash insert |
| `find_candidate_lobby()` — scan | **O(n)** | Full pool iteration; `n` = current pool size |
| `find_candidate_lobby()` — sort | **O(n log n)** | Sort QUEUED tickets by `joined_at` |
| `find_candidate_lobby()` — anchor search | **O(n × k)** | For each anchor, scan up to `k` candidates; `k ≤ n` |
| `attempt_match_formation()` — CAS phase | **O(1)** | Exactly 10 CAS operations (fixed lobby size) |
| `attempt_match_formation()` — commit | **O(1)** | 10 DashMap removals (1 shard lock each) |
| `balance_teams()` | **O(1)** | Exactly 252 iterations (combinatorial constant) |
| **Full match cycle** | **O(n log n)** | Dominated by the scan + sort phase |

| Resource | Space Complexity | Notes |
|---|---|---|
| Player pool | **O(n)** | One `Arc<Ticket>` per queued player |
| Scan snapshot | **O(n)** | Temporary `Vec<Arc<Ticket>>` of cloned `Arc` refs |
| Balance search | **O(1)** | Fixed 252-iteration loop, no allocation |

---

## Scaling Challenges & Trade-offs

### Current Bottleneck: O(n) Scan Phase

The `find_candidate_lobby()` scan iterates the entire pool on each call. At 100,000+ concurrent players, this becomes the dominant cost. Potential mitigations:

- **Sorted index by MMR:** Maintain a concurrent skip-list or B-tree ordered by MMR. The anchor search then becomes an O(log n) range query instead of a full scan.
- **Bucketed pre-filtering:** Partition players into coarse MMR bands (e.g., 100-point buckets). Each worker only scans the relevant band, reducing the effective `n` significantly.

### Anchor Prioritization vs. Throughput

Sorting by `joined_at` ensures wait-time fairness but requires O(n log n) per scan. For ultra-high throughput, a FIFO queue (O(1) dequeue) could replace the sort, at the cost of less optimal MMR matching for mid-queue players.

### Worker Scaling

The current design runs a fixed number of workers on a timer. In production:
- Workers could be **event-driven** (triggered by `enqueue()` when pool size crosses a threshold) rather than polling on a fixed interval.
- The worker count could scale dynamically based on pool size and match formation rate.

### Single-Node vs. Distributed

This engine runs on a single node. Scaling to multiple nodes would require:
- A distributed consensus protocol (e.g., Raft) or a central coordinator for the reservation phase.
- Sharding the player pool across nodes by MMR band, with cross-shard negotiation for edge cases.

---

## Running the Project

### Prerequisites

- Rust 1.75+ (2024 edition)
- Cargo

### Build & Run

```bash
# Build
cargo build --release

# Run smoke test
cargo run --release

# Run unit tests (27 tests)
cargo test --lib

# Run load simulation (10,000 players, 4 workers)
cargo test --test load_test -- --nocapture

# Run everything
cargo test -- --nocapture
```

### Expected Load Test Output

```
Injection complete: 10000 players in 5.01s
─────────────────────────────────────────────
  Total time:       5.22s
  Players injected: 10000
  Matches formed:   1000
  Expected matches: 1000
  Pool remaining:   0
  Match rate:       100.0%
  Throughput:       192 matches/sec
─────────────────────────────────────────────
```

---

## Dependencies

| Crate | Version | Purpose |
|---|---|---|
| `tokio` | 1.52 | Async runtime, timers, task spawning |
| `dashmap` | 6.2 | Sharded concurrent hash map |
| `itertools` | 0.14 | `combinations()` for team balancing |
| `rand` | 0.10 | Random MMR generation in load tests |
