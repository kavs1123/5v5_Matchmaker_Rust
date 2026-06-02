//! Ticket — the concurrency-safe wrapper around a [`Player`].
//!
//! A ticket adds an atomic state field so that multiple matcher threads can
//! race to *reserve* a player without taking any locks.  The CAS on the
//! [`AtomicU8`] state guarantees that exactly one thread wins the reservation.

use std::sync::atomic::{AtomicU8, Ordering};

use crate::player::Player;

// ── Ticket States ───────────────────────────────────────────────────────────

/// The player is in the queue and available for matching.
pub const STATE_QUEUED: u8 = 0;

/// The player has been tentatively claimed by a matcher thread.
pub const STATE_RESERVED: u8 = 1;

// ── Ticket ──────────────────────────────────────────────────────────────────

/// A matchmaking ticket wrapping a [`Player`] with atomic state management.
///
/// The `state` field is an [`AtomicU8`] that enables lock-free state
/// transitions via compare-and-swap (CAS).  This is the key primitive that
/// lets multiple matcher tasks race to claim players without contention.
#[derive(Debug)]
pub struct Ticket {
    pub player: Player,
    pub state: AtomicU8,
}

impl Ticket {
    /// Wraps a player in a new ticket with initial state [`STATE_QUEUED`].
    pub fn new(player: Player) -> Self {
        Self {
            player,
            state: AtomicU8::new(STATE_QUEUED),
        }
    }

    /// Attempts to atomically transition the ticket from [`STATE_QUEUED`] to
    /// [`STATE_RESERVED`].
    ///
    /// Returns `true` if this call won the race (i.e. the ticket was
    /// successfully reserved), `false` if another thread got there first.
    pub fn try_reserve(&self) -> bool {
        self.state
            .compare_exchange(
                STATE_QUEUED,
                STATE_RESERVED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    /// Returns the current state of the ticket.
    pub fn state(&self) -> u8 {
        self.state.load(Ordering::Acquire)
    }

    /// Resets the ticket back to [`STATE_QUEUED`].
    ///
    /// Useful if a partially-formed match falls apart and players need to be
    /// returned to the pool.
    pub fn release(&self) {
        self.state.store(STATE_QUEUED, Ordering::Release);
    }
}
