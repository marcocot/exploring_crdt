//! # CRDT Implementations
//!
//! This module contains implementations of two Conflict-free Replicated Data Types:
//!
//! - [`gcounter::GCounter`] — A grow-only counter, the simplest CRDT.
//! - [`rga::Rga`] — A Replicated Growable Array for collaborative text editing.
//!
//! ## What is a CRDT?
//!
//! A CRDT is a data structure that can be replicated across multiple nodes in a
//! distributed system. Each node can update its local replica independently,
//! without coordination. When replicas are merged, they are **guaranteed to converge**
//! to the same state — no conflicts, no consensus protocol needed.
//!
//! This is achieved by designing the merge operation to be:
//! - **Commutative**: order of merging doesn't matter
//! - **Associative**: grouping of merges doesn't matter
//! - **Idempotent**: merging the same state twice has no effect

pub mod gcounter;
pub mod rga;
