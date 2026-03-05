//! # Network Protocol
//!
//! Defines the message types exchanged between the server and clients
//! over TCP. Messages are serialized as newline-delimited JSON.
//!
//! ## Message flow
//!
//! 1. Client connects to server.
//! 2. Server sends `Welcome { replica_id }` to assign a unique ID.
//! 3. Server sends `SyncState` with the current document and counter state.
//! 4. Client sends `CounterOp` or `TextOp` messages when the user performs actions.
//! 5. Server broadcasts received operations to all *other* connected clients.

use serde::{Deserialize, Serialize};

use crate::crdt::gcounter::GCounter;
use crate::crdt::rga::RgaOp;

/// A message sent between server and client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    /// Sent by the server to a newly connected client.
    Welcome {
        /// The unique replica ID assigned to this client.
        replica_id: String,
    },

    /// Sent by the server to synchronize a new client with the current state.
    SyncState {
        /// The current G-Counter state.
        counter: GCounter,
        /// All RGA operations needed to reconstruct the document.
        rga_ops: Vec<RgaOp>,
    },

    /// A G-Counter increment from a specific replica.
    CounterIncrement {
        /// Which replica performed the increment.
        replica_id: String,
    },

    /// An RGA text operation (insert or delete).
    TextOp(RgaOp),
}

/// Serialize a message to a newline-delimited JSON string.
#[must_use] 
pub fn encode(msg: &Message) -> String {
    let mut s = serde_json::to_string(msg).expect("failed to serialize message");
    s.push('\n');
    s
}

/// Deserialize a message from a JSON string (newline should already be stripped).
pub fn decode(line: &str) -> Result<Message, serde_json::Error> {
    serde_json::from_str(line)
}
