//! # G-Counter (Grow-only Counter)
//!
//! A G-Counter is the simplest CRDT: a distributed counter that can only be incremented.
//!
//! ## How it works
//!
//! Each replica maintains its own local count in a map `{replica_id -> count}`.
//! - **Increment**: only the local replica's entry is incremented.
//! - **Query (value)**: sum of all entries.
//! - **Merge**: element-wise maximum of two maps.
//!
//! ## CRDT properties
//!
//! The merge function is:
//! - **Commutative**: `merge(a, b) == merge(b, a)`
//! - **Associative**: `merge(merge(a, b), c) == merge(a, merge(b, c))`
//! - **Idempotent**: `merge(a, a) == a`
//!
//! These properties guarantee that replicas converge to the same state
//! regardless of message ordering or duplication.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// A unique identifier for each replica in the system.
pub type ReplicaId = String;

/// A grow-only counter CRDT.
///
/// Internally represented as a vector of per-replica counts.
/// The total value is the sum of all replica counts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GCounter {
    counts: HashMap<ReplicaId, u64>,
}

impl GCounter {
    /// Create a new, empty G-Counter with value 0.
    #[must_use] 
    pub fn new() -> Self {
        Self {
            counts: HashMap::new(),
        }
    }

    /// Increment the counter for the given replica by 1.
    ///
    /// Only the owning replica should call this — each replica
    /// increments only its own entry.
    pub fn increment(&mut self, replica_id: &str) {
        *self.counts.entry(replica_id.to_string()).or_insert(0) += 1;
    }

    /// Return the total counter value (sum of all replica counts).
    #[must_use] 
    pub fn value(&self) -> u64 {
        self.counts.values().sum()
    }

    /// Merge another G-Counter into this one.
    ///
    /// For each replica, we take the maximum of the two counts.
    /// This ensures convergence: after merging, both replicas
    /// agree on at least the highest observed count for every peer.
    pub fn merge(&mut self, other: &Self) {
        for (replica_id, &count) in &other.counts {
            let entry = self.counts.entry(replica_id.clone()).or_insert(0);
            *entry = (*entry).max(count);
        }
    }

    /// Return the internal state (for serialization / debugging).
    #[must_use] 
    pub const fn counts(&self) -> &HashMap<ReplicaId, u64> {
        &self.counts
    }
}

impl Default for GCounter {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_replica_increment() {
        let mut counter = GCounter::new();
        assert_eq!(counter.value(), 0);

        counter.increment("alice");
        assert_eq!(counter.value(), 1);

        counter.increment("alice");
        counter.increment("alice");
        assert_eq!(counter.value(), 3);
    }

    #[test]
    fn test_multiple_replicas() {
        let mut counter = GCounter::new();
        counter.increment("alice");
        counter.increment("alice");
        counter.increment("bob");
        assert_eq!(counter.value(), 3);
    }

    #[test]
    fn test_merge_convergence() {
        // Alice and Bob each have their own replica
        let mut alice = GCounter::new();
        let mut bob = GCounter::new();

        alice.increment("alice");
        alice.increment("alice");
        bob.increment("bob");
        bob.increment("bob");
        bob.increment("bob");

        // Before merge: alice sees 2, bob sees 3
        assert_eq!(alice.value(), 2);
        assert_eq!(bob.value(), 3);

        // After merge: both see 5
        alice.merge(&bob);
        bob.merge(&alice);
        assert_eq!(alice.value(), 5);
        assert_eq!(bob.value(), 5);
    }

    #[test]
    fn test_merge_commutativity() {
        let mut a = GCounter::new();
        let mut b = GCounter::new();

        a.increment("alice");
        a.increment("alice");
        b.increment("bob");

        let mut ab = a.clone();
        ab.merge(&b);

        let mut ba = b.clone();
        ba.merge(&a);

        assert_eq!(ab.value(), ba.value());
        assert_eq!(ab.counts(), ba.counts());
    }

    #[test]
    fn test_merge_idempotency() {
        let mut counter = GCounter::new();
        counter.increment("alice");
        counter.increment("bob");

        let before = counter.clone();
        counter.merge(&before);

        assert_eq!(counter.value(), before.value());
        assert_eq!(counter.counts(), before.counts());
    }

    #[test]
    fn test_merge_with_overlapping_replicas() {
        // Both replicas have seen increments from "alice",
        // but at different points in time.
        let mut a = GCounter::new();
        let mut b = GCounter::new();

        a.increment("alice");
        a.increment("alice"); // alice=2 on a
        b.increment("alice"); // alice=1 on b
        b.increment("bob");   // bob=1 on b

        a.merge(&b);
        // alice should be max(2, 1) = 2, bob = max(0, 1) = 1
        assert_eq!(a.value(), 3);
        assert_eq!(a.counts()["alice"], 2);
        assert_eq!(a.counts()["bob"], 1);
    }
}
