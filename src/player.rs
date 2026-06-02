//! Core player representation.
//!
//! A [`Player`] is the raw data a game client submits when entering the queue.
//! It is intentionally a plain data struct with no synchronisation primitives —
//! all concurrency concerns are handled by [`crate::ticket::Ticket`].

use tokio::time::Instant;

/// Represents a player entering the matchmaking queue.
///
/// # Fields
///
/// * `id`        — Unique player identifier (e.g. database primary key).
/// * `mmr`       — Matchmaking rating; signed to allow negative Elo-style values.
/// * `joined_at` — Monotonic timestamp of when the player entered the queue,
///                 used for wait-time fairness calculations.
#[derive(Debug, Clone)]
pub struct Player {
    pub id: u64,
    pub mmr: i32,
    pub joined_at: Instant,
}

impl Player {
    /// Creates a new `Player`, stamping `joined_at` to [`Instant::now()`].
    pub fn new(id: u64, mmr: i32) -> Self {
        Self {
            id,
            mmr,
            joined_at: Instant::now(),
        }
    }

    /// Creates a player with an explicit `joined_at` timestamp.
    ///
    /// Primarily useful for tests that need deterministic wait-time behaviour.
    pub fn with_joined_at(id: u64, mmr: i32, joined_at: Instant) -> Self {
        Self {
            id,
            mmr,
            joined_at,
        }
    }
}
