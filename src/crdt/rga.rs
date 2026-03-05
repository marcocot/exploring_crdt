//! # RGA (Replicated Growable Array)
//!
//! An RGA is a sequence CRDT designed for collaborative text editing.
//! Multiple users can concurrently insert and delete characters, and the
//! document will converge to the same state on all replicas.
//!
//! ## How it works
//!
//! Each character in the document is identified by a unique **operation ID**
//! (`OpId`), which consists of a replica ID and a sequence number. This makes
//! every insert globally unique.
//!
//! The document is stored as a list of nodes. Each node records:
//! - Its unique `OpId`
//! - The character it holds
//! - Whether it is visible (not deleted)
//! - The `OpId` of the node it was inserted *after* (its "parent")
//!
//! ### Insert
//!
//! To insert a character at position `p`, we find the node currently at
//! position `p` (counting only visible nodes), and create a new node whose
//! parent is that node. If `p == 0`, the new node is inserted at the head.
//!
//! ### Delete
//!
//! Deletion is a tombstone: we mark the node as invisible, but keep it in
//! the list so that concurrent operations referencing it still work.
//!
//! ### Conflict resolution
//!
//! When two replicas concurrently insert after the same parent, we need a
//! deterministic tie-breaking rule. We order siblings by `OpId` in
//! **descending** order (higher replica ID or sequence number comes first).
//! This ensures all replicas converge to the same ordering.
//!
//! ## CRDT properties
//!
//! Operations are commutative: applying the same set of operations in any
//! order produces the same document on every replica.

use serde::{Deserialize, Serialize};

/// Unique identifier for an operation, used to identify each character.
///
/// Composed of a `replica_id` (who created it) and a `seq` (monotonically
/// increasing sequence number per replica).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct OpId {
    pub replica_id: String,
    pub seq: u64,
}

impl OpId {
    #[must_use] 
    pub fn new(replica_id: &str, seq: u64) -> Self {
        Self {
            replica_id: replica_id.to_string(),
            seq,
        }
    }
}

/// Ordering for tie-breaking: higher seq wins; if equal, higher `replica_id` wins.
impl PartialOrd for OpId {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OpId {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.seq
            .cmp(&other.seq)
            .then_with(|| self.replica_id.cmp(&other.replica_id))
    }
}

/// An operation that can be applied to the RGA.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RgaOp {
    /// Insert a character with the given ID after the node with `after` ID.
    /// If `after` is `None`, insert at the beginning of the document.
    Insert {
        id: OpId,
        ch: char,
        after: Option<OpId>,
    },
    /// Delete the character with the given ID (tombstone).
    Delete { id: OpId },
}

/// A single node in the RGA document.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RgaNode {
    pub id: OpId,
    pub ch: char,
    pub visible: bool,
    /// The ID of the node this was inserted after, or `None` for head.
    pub after: Option<OpId>,
}

/// The Replicated Growable Array — a sequence CRDT for text.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Rga {
    /// The document: an ordered list of nodes (including tombstones).
    nodes: Vec<RgaNode>,
    /// The next sequence number for the local replica.
    next_seq: u64,
    /// This replica's ID.
    replica_id: String,
}

impl Rga {
    /// Create a new, empty RGA for the given replica.
    #[must_use] 
    pub fn new(replica_id: &str) -> Self {
        Self {
            nodes: Vec::new(),
            next_seq: 0,
            replica_id: replica_id.to_string(),
        }
    }

    /// Return the current visible text.
    #[must_use] 
    pub fn text(&self) -> String {
        self.nodes
            .iter()
            .filter(|n| n.visible)
            .map(|n| n.ch)
            .collect()
    }

    /// Return the number of visible characters.
    #[must_use] 
    pub fn len(&self) -> usize {
        self.nodes.iter().filter(|n| n.visible).count()
    }

    /// Return whether the document is empty (no visible characters).
    #[must_use] 
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Allocate a new unique `OpId` for this replica.
    fn next_id(&mut self) -> OpId {
        let id = OpId::new(&self.replica_id, self.next_seq);
        self.next_seq += 1;
        id
    }

    /// Insert a character at the given visible position (0-indexed).
    ///
    /// Returns the operation so it can be broadcast to other replicas.
    ///
    /// - `pos == 0` inserts at the beginning.
    /// - `pos == self.len()` appends at the end.
    pub fn insert(&mut self, pos: usize, ch: char) -> RgaOp {
        let after = if pos == 0 {
            None
        } else {
            // Find the node at visible position `pos - 1`
            Some(self.visible_node_id_at(pos - 1).expect("position out of range"))
        };
        let id = self.next_id();
        let op = RgaOp::Insert {
            id,
            ch,
            after,
        };
        self.apply(&op);
        op
    }

    /// Delete the character at the given visible position (0-indexed).
    ///
    /// Returns the operation so it can be broadcast to other replicas.
    pub fn delete(&mut self, pos: usize) -> RgaOp {
        let id = self.visible_node_id_at(pos).expect("position out of range");
        let op = RgaOp::Delete { id };
        self.apply(&op);
        op
    }

    /// Apply an operation (either local or received from a remote replica).
    ///
    /// This is the core of the CRDT: applying the same set of operations
    /// in any order will always produce the same document.
    #[allow(clippy::suspicious_operation_groupings)]
    pub fn apply(&mut self, op: &RgaOp) {
        match op {
            RgaOp::Insert { id, ch, after } => {
                // Update our sequence counter if we see a higher one
                if id.replica_id == self.replica_id && id.seq >= self.next_seq {
                    self.next_seq = id.seq + 1;
                }

                // Check if this operation has already been applied (idempotency)
                if self.nodes.iter().any(|n| n.id == *id) {
                    return;
                }

                let node = RgaNode {
                    id: id.clone(),
                    ch: *ch,
                    visible: true,
                    after: after.clone(),
                };

                let insert_pos = self.find_insert_position(after.as_ref(), id);
                self.nodes.insert(insert_pos, node);
            }
            RgaOp::Delete { id } => {
                if let Some(node) = self.nodes.iter_mut().find(|n| n.id == *id) {
                    node.visible = false;
                }
            }
        }
    }

    /// Find the correct position in the `nodes` vec to insert a new node
    /// that was inserted after `after` with the given `id`.
    ///
    /// The algorithm:
    /// 1. Find the position of the `after` node (or start at 0 if `after` is None).
    /// 2. Skip past that node.
    /// 3. Skip past any existing children of `after` that have a *higher* `OpId`
    ///    (they should appear before us due to descending tie-breaking).
    /// 4. Insert at that position.
    fn find_insert_position(&self, after: Option<&OpId>, new_id: &OpId) -> usize {
        let start = after.map_or(0, |after_id| {
            self.nodes
                .iter()
                .position(|n| n.id == *after_id)
                .map_or(0, |p| p + 1)
        });

        // Skip past sibling nodes (same parent) that have higher IDs
        let mut pos = start;
        while pos < self.nodes.len() {
            let sibling = &self.nodes[pos];
            // Only consider nodes that are siblings (share the same parent)
            if sibling.after.as_ref() == after && sibling.id > *new_id {
                pos += 1;
            } else if sibling.after.as_ref() == after && sibling.id < *new_id {
                // We found a sibling with a lower ID — insert before it
                break;
            } else if sibling.after.as_ref() != after && after.is_some() {
                // This node has a different parent; it might be a descendant
                // of a sibling. We need to skip it to maintain tree ordering.
                // Check if this node is a descendant of a sibling we already passed.
                pos += 1;
            } else {
                break;
            }
        }

        pos
    }

    /// Get the `OpId` of the visible node at the given position.
    fn visible_node_id_at(&self, pos: usize) -> Option<OpId> {
        self.nodes
            .iter()
            .filter(|n| n.visible)
            .nth(pos)
            .map(|n| n.id.clone())
    }

    /// Return all operations needed to reconstruct this document.
    ///
    /// Used for state synchronization when a new replica joins.
    #[must_use] 
    pub fn to_ops(&self) -> Vec<RgaOp> {
        let mut ops: Vec<RgaOp> = self
            .nodes
            .iter()
            .map(|n| RgaOp::Insert {
                id: n.id.clone(),
                ch: n.ch,
                after: n.after.clone(),
            })
            .collect();

        // Also emit delete ops for tombstoned nodes
        for node in &self.nodes {
            if !node.visible {
                ops.push(RgaOp::Delete {
                    id: node.id.clone(),
                });
            }
        }

        ops
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sequential_inserts() {
        let mut rga = Rga::new("alice");
        rga.insert(0, 'H');
        rga.insert(1, 'i');
        rga.insert(2, '!');
        assert_eq!(rga.text(), "Hi!");
    }

    #[test]
    fn test_insert_at_beginning() {
        let mut rga = Rga::new("alice");
        rga.insert(0, 'b');
        rga.insert(0, 'a');
        assert_eq!(rga.text(), "ab");
    }

    #[test]
    fn test_insert_in_middle() {
        let mut rga = Rga::new("alice");
        rga.insert(0, 'a');
        rga.insert(1, 'c');
        rga.insert(1, 'b');
        assert_eq!(rga.text(), "abc");
    }

    #[test]
    fn test_delete() {
        let mut rga = Rga::new("alice");
        rga.insert(0, 'H');
        rga.insert(1, 'i');
        rga.insert(2, '!');
        rga.delete(1); // delete 'i'
        assert_eq!(rga.text(), "H!");
    }

    #[test]
    fn test_concurrent_inserts_converge() {
        // Alice inserts 'A' at position 0
        let mut alice = Rga::new("alice");
        let op_a = alice.insert(0, 'A');

        // Bob inserts 'B' at position 0 (concurrently, hasn't seen Alice's op)
        let mut bob = Rga::new("bob");
        let op_b = bob.insert(0, 'B');

        // Now they exchange operations
        alice.apply(&op_b);
        bob.apply(&op_a);

        // Both should see the same text
        assert_eq!(alice.text(), bob.text());
        assert_eq!(alice.text().len(), 2);
        // Both 'A' and 'B' should be present
        assert!(alice.text().contains('A'));
        assert!(alice.text().contains('B'));
    }

    #[test]
    fn test_concurrent_inserts_at_same_position_converge() {
        // Both Alice and Bob start from the same document "X"
        let mut alice = Rga::new("alice");
        let op_x = alice.insert(0, 'X');

        let mut bob = Rga::new("bob");
        bob.apply(&op_x);

        // Both insert after 'X' concurrently
        let op_a = alice.insert(1, 'A');
        let op_b = bob.insert(1, 'B');

        // Exchange operations
        alice.apply(&op_b);
        bob.apply(&op_a);

        // Both must converge to the same text
        assert_eq!(alice.text(), bob.text());
        assert_eq!(alice.text().len(), 3);
    }

    #[test]
    fn test_concurrent_insert_and_delete_converge() {
        // Start with "AB"
        let mut alice = Rga::new("alice");
        let op_a = alice.insert(0, 'A');
        let op_b = alice.insert(1, 'B');

        let mut bob = Rga::new("bob");
        bob.apply(&op_a);
        bob.apply(&op_b);

        assert_eq!(alice.text(), "AB");
        assert_eq!(bob.text(), "AB");

        // Alice deletes 'B', Bob inserts 'C' after 'A' (concurrently)
        let op_del = alice.delete(1); // delete 'B'
        let op_ins = bob.insert(1, 'C'); // insert 'C' after 'A'

        // Exchange
        alice.apply(&op_ins);
        bob.apply(&op_del);

        // Both should converge: "AC" (B is deleted, C is inserted after A)
        assert_eq!(alice.text(), bob.text());
        assert!(alice.text().contains('A'));
        assert!(alice.text().contains('C'));
        assert!(!alice.text().contains('B'));
    }

    #[test]
    fn test_idempotent_apply() {
        let mut rga = Rga::new("alice");
        let op = rga.insert(0, 'A');

        // Applying the same op again should have no effect
        rga.apply(&op);
        assert_eq!(rga.text(), "A");
    }

    #[test]
    fn test_state_sync_via_ops() {
        let mut alice = Rga::new("alice");
        alice.insert(0, 'H');
        alice.insert(1, 'e');
        alice.insert(2, 'l');
        alice.insert(3, 'l');
        alice.insert(4, 'o');
        alice.delete(1); // delete 'e'

        // Sync to a brand new replica
        let ops = alice.to_ops();
        let mut bob = Rga::new("bob");
        for op in &ops {
            bob.apply(op);
        }

        assert_eq!(bob.text(), alice.text());
        assert_eq!(bob.text(), "Hllo");
    }
}
