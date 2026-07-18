//! Canonical snapshot representation (§9.1 of `docs/ARCHITECTURE.md`).
//!
//! A `Snapshot` is the authoritative book state up to (and including)
//! `last_applied_seq`. The recovery algorithm (§9.3, wired in `engine.rs`)
//! rests entirely on four assumptions the snapshot source MUST satisfy —
//! they are documented here because they are load-bearing, not conveniences:
//!
//! - **A1 — Atomicity.** The snapshot reflects exactly the event set
//!   `{seq <= last_applied_seq}`. No partial application, no events beyond
//!   the boundary.
//! - **A2 — Exact boundary.** `last_applied_seq` is exact, drawn from the
//!   same sequence space as the incremental stream.
//! - **A3 — Single total order.** One instrument, one monotonically
//!   increasing `seq`.
//! - **A4 — L3 granularity with queue order.** Orders are listed per-order,
//!   in true FIFO queue-priority order within each price level.
//!
//! If A1 or A2 is violated, reconciliation is unsound and undetectable. This
//! module cannot enforce A1-A4 (they are properties of the snapshot source,
//! not of the data structure); `validate()` only catches the subset of
//! violations that are structurally detectable from the data itself
//! (duplicate order IDs, zero quantity).

use crate::types::{OrderId, Price, Qty, Seq, Side};
use serde::{Deserialize, Serialize};

/// One resting order as reported by the snapshot source. FIFO position
/// within its price level is conveyed by position in `Snapshot::orders`
/// (A4) — this is deliberately a flat `Vec`, not a `HashMap`, so that queue
/// order is never lost to unordered iteration (§10).
///
/// Field order here is the canonical wire order (`serde_json` preserves
/// struct declaration order for both directions) — the same convention
/// `event.rs` uses for the incremental stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotOrder {
    pub order_id: OrderId,
    pub side: Side,
    pub price: Price,
    pub qty: Qty,
}

/// Snapshot wire/domain type (§9.1). `orders` is in queue-priority order
/// within each level; orders for different levels/sides may be interleaved
/// in the vec — only the relative order of same-(side, price) orders is
/// significant.
///
/// The v1 snapshot *transport* is a single JSON file (not NDJSON — a
/// snapshot is one value, not a stream of records), loaded via
/// `ingest::read_snapshot` and passed to `--snapshot` on `obre replay`/
/// `obre verify`. This trivially satisfies A1/A2 (§9.1): a file is atomic
/// and its `last_applied_seq` is whatever the file says, exactly once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Reflects ALL events with `seq <= last_applied_seq`, and no others (A1/A2).
    pub last_applied_seq: Seq,
    pub orders: Vec<SnapshotOrder>,
}

/// Structurally-detectable snapshot defects (§9.1). A rejected snapshot must
/// not affect engine state in any way — validation happens before any book
/// is built (see `Engine::on_snapshot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotError {
    /// The same `order_id` appears more than once. A resting order cannot be
    /// in two places at once; this cannot be silently deduplicated without
    /// guessing which entry is authoritative.
    DuplicateOrderId(OrderId),
    /// `qty == 0` (INV-1: no order has zero qty, in a snapshot exactly as in
    /// a live `ADD`).
    ZeroQty(OrderId),
}

impl std::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SnapshotError::DuplicateOrderId(id) => {
                write!(f, "snapshot has duplicate order id {id}")
            }
            SnapshotError::ZeroQty(id) => write!(f, "snapshot order {id} has zero quantity"),
        }
    }
}

impl std::error::Error for SnapshotError {}

impl Snapshot {
    /// Validate structural well-formedness. Does NOT and cannot validate
    /// A1-A3 (those are properties of how the snapshot was produced, not of
    /// this data). Crossed/locked top-of-book is deliberately NOT a
    /// validation failure — §8.3 flags crossed/locked books but never
    /// rejects them, and a snapshot is no different from a live book in
    /// this respect.
    pub fn validate(&self) -> Result<(), SnapshotError> {
        let mut seen = std::collections::HashSet::with_capacity(self.orders.len());
        for o in &self.orders {
            if o.qty.0 == 0 {
                return Err(SnapshotError::ZeroQty(o.order_id));
            }
            if !seen.insert(o.order_id) {
                return Err(SnapshotError::DuplicateOrderId(o.order_id));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(id: u64, side: Side, price: i64, qty: u64) -> SnapshotOrder {
        SnapshotOrder {
            order_id: OrderId(id),
            side,
            price: Price(price),
            qty: Qty(qty),
        }
    }

    #[test]
    fn valid_snapshot_passes_validation() {
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![
                order(1, Side::Bid, 100, 10),
                order(2, Side::Bid, 100, 20),
                order(3, Side::Ask, 110, 5),
            ],
        };
        assert_eq!(snap.validate(), Ok(()));
    }

    #[test]
    fn empty_snapshot_is_valid() {
        let snap = Snapshot {
            last_applied_seq: 0,
            orders: vec![],
        };
        assert_eq!(snap.validate(), Ok(()));
    }

    #[test]
    fn duplicate_order_id_is_rejected() {
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![
                order(1, Side::Bid, 100, 10),
                order(1, Side::Ask, 110, 5), // duplicate id
            ],
        };
        assert_eq!(
            snap.validate(),
            Err(SnapshotError::DuplicateOrderId(OrderId(1)))
        );
    }

    #[test]
    fn zero_quantity_is_rejected() {
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![order(1, Side::Bid, 100, 0)],
        };
        assert_eq!(snap.validate(), Err(SnapshotError::ZeroQty(OrderId(1))));
    }

    #[test]
    fn crossed_book_is_not_a_validation_error() {
        // best bid 110 > best ask 100 — crossed, but structurally well-formed.
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![order(1, Side::Bid, 110, 10), order(2, Side::Ask, 100, 10)],
        };
        assert_eq!(snap.validate(), Ok(()));
    }

    #[test]
    fn locked_book_is_not_a_validation_error() {
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![order(1, Side::Bid, 100, 10), order(2, Side::Ask, 100, 10)],
        };
        assert_eq!(snap.validate(), Ok(()));
    }

    #[test]
    fn snapshot_json_round_trips_losslessly() {
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![order(1, Side::Bid, 100, 10), order(2, Side::Ask, 110, 5)],
        };
        let json = serde_json::to_string(&snap).unwrap();
        let back: Snapshot = serde_json::from_str(&json).unwrap();
        assert_eq!(snap, back);
    }

    #[test]
    fn snapshot_json_field_order_is_canonical() {
        let snap = Snapshot {
            last_applied_seq: 1,
            orders: vec![order(7, Side::Bid, 99, 3)],
        };
        let json = serde_json::to_string(&snap).unwrap();
        assert_eq!(
            json,
            r#"{"last_applied_seq":1,"orders":[{"order_id":7,"side":"B","price":99,"qty":3}]}"#
        );
    }
}
