//! # Networking Layer
//!
//! This module handles communication between CRDT replicas over TCP.
//!
//! ## Architecture
//!
//! ```text
//! ┌──────────┐     TCP      ┌──────────┐     TCP      ┌──────────┐
//! │ Client A ├─────────────►│  Server  │◄─────────────┤ Client B │
//! │ (Replica)│◄─────────────┤ (Relay)  ├─────────────►│ (Replica)│
//! └──────────┘              └──────────┘              └──────────┘
//! ```
//!
//! The server is a simple relay: it does not resolve conflicts or maintain
//! CRDT state (beyond an operation log for syncing new clients). Conflict
//! resolution happens entirely on each client, which is the beauty of CRDTs.

pub mod client;
pub mod protocol;
pub mod server;
