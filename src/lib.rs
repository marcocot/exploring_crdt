//! # CRDT Tutorial
//!
//! A didactic application demonstrating **Conflict-free Replicated Data Types**
//! (CRDTs) in Rust.
//!
//! ## What are CRDTs?
//!
//! CRDTs are data structures designed for distributed systems where multiple
//! nodes can update their local copy independently, without coordination.
//! When replicas synchronize, they are **mathematically guaranteed** to converge
//! to the same state — no conflicts, no consensus protocol needed.
//!
//! ## Implemented CRDTs
//!
//! - [`crdt::gcounter::GCounter`] — A grow-only counter. The simplest CRDT,
//!   perfect for understanding the core concepts.
//! - [`crdt::rga::Rga`] — A Replicated Growable Array for collaborative text
//!   editing. Demonstrates how CRDTs handle complex data like sequences.
//!
//! ## Architecture
//!
//! The application uses a client-server model over TCP:
//! - A relay server broadcasts operations between clients.
//! - Each client maintains its own CRDT replicas.
//! - Conflict resolution happens locally on each client.
//!
//! See the [`network`] module for networking details.

pub mod crdt;
pub mod network;
