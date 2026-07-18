//! Recovery buffer and snapshot reconciliation (§9.2, §9.3 of
//! `docs/ARCHITECTURE.md`).
//!
//! `BTreeMap<Seq, Event>` (§9.2): ordered replay for free, and first-write-
//! wins deduplication of retransmits at no extra cost.
//!
//! Layering note (§4): this module knows a `Snapshot` only by its
//! `last_applied_seq` boundary — it never inspects `snap.orders` or touches
//! book/price-level semantics. Building the replacement `OrderBook` and
//! driving `OrderBook::apply` during replay is `engine.rs`'s job, since
//! `engine` is the only module allowed to compose sequence/recovery state
//! with book state (§4 layering rule). `on_snapshot` here decides only
//! whether the buffer should be pruned and replay attempted (boundary
//! is/isn't stale); `drain_replayable` hands the engine a cursor that
//! performs the actual contiguous-replay walk over the buffer.

use crate::event::Event;
use crate::snapshot::Snapshot;
use crate::types::Seq;
use std::collections::BTreeMap;

/// Buffer is at capacity and `ev`'s `seq` is not already present. The caller
/// maps this to `Halted { BufferOverflow }` — a bounded buffer that halts is
/// honest; growing without bound converts a feed problem into an OOM kill
/// (§9.2, ADR 11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferOverflow;

pub struct RecoveryCoordinator {
    buffer: BTreeMap<Seq, Event>,
    max_buffer: usize,
}

impl RecoveryCoordinator {
    pub fn new(max_buffer: usize) -> Self {
        RecoveryCoordinator {
            buffer: BTreeMap::new(),
            max_buffer,
        }
    }

    /// Buffer `ev` for later (Phase 4) replay. First-write-wins: a seq
    /// already present is left untouched, not overwritten — this is the
    /// dedup mechanism for retransmits arriving during recovery (§9.2/§9.3).
    pub fn buffer(&mut self, ev: Event) -> Result<(), BufferOverflow> {
        if !self.buffer.contains_key(&ev.seq) && self.buffer.len() >= self.max_buffer {
            return Err(BufferOverflow);
        }
        self.buffer.entry(ev.seq).or_insert(ev);
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    pub fn contains(&self, seq: Seq) -> bool {
        self.buffer.contains_key(&seq)
    }

    /// Deterministic ascending-seq view (never depends on `HashMap`
    /// iteration order) — for tests now, and Phase 4's replay loop later.
    pub fn ordered_seqs(&self) -> Vec<Seq> {
        self.buffer.keys().copied().collect()
    }

    pub fn get(&self, seq: Seq) -> Option<&Event> {
        self.buffer.get(&seq)
    }

    /// Reconcile a candidate snapshot against the gap this coordinator is
    /// buffering for (§9.3). `since_seq` is the first sequence the engine
    /// never received (the seq the gap opened on).
    ///
    /// A snapshot whose boundary is `< since_seq - 1` predates our own
    /// already-applied state and cannot help: it is useless (not merely
    /// insufficient), so the buffer is left untouched and the caller should
    /// count this as a failed recovery attempt and request another snapshot.
    /// Otherwise, incrementals with `seq <= boundary` are obsolete relative
    /// to the snapshot (the snapshot already reflects them) and are pruned;
    /// the caller proceeds to replay from `boundary + 1`.
    pub fn on_snapshot(&mut self, snap: &Snapshot, since_seq: Seq) -> RecoveryOutcome {
        let boundary = snap.last_applied_seq;
        if boundary < since_seq.saturating_sub(1) {
            return RecoveryOutcome::Stale { boundary };
        }
        self.buffer.retain(|&k, _| k > boundary);
        RecoveryOutcome::Proceed { boundary }
    }

    /// Borrow the buffer for a contiguous replay walk starting at `expected`
    /// (§9.3 replay loop). The returned cursor pops events in ascending seq
    /// order, stopping at the first hole — it never skips a missing
    /// sequence to reach a later buffered event.
    pub fn drain_replayable(&mut self, expected: Seq) -> ReplayCursor<'_> {
        ReplayCursor {
            buffer: &mut self.buffer,
            expected,
        }
    }
}

/// Decision from reconciling a snapshot boundary against the current gap
/// (§9.3). Does not itself build or mutate any `OrderBook` — see the module
/// doc comment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// Boundary predates `since_seq - 1`: useless, buffer untouched.
    Stale { boundary: Seq },
    /// Boundary accepted; obsolete buffered entries (`seq <= boundary`) have
    /// been pruned. Replay should begin at `boundary + 1`.
    Proceed { boundary: Seq },
}

/// Drives contiguous replay over the recovery buffer (§9.3 replay loop).
/// Each `pop_next()` call returns the next event only if its seq is exactly the
/// expected one; a gap (next buffered seq > expected) stops the cursor
/// without consuming anything, so a later recovery attempt can still see
/// the buffered future events.
pub struct ReplayCursor<'a> {
    buffer: &'a mut BTreeMap<Seq, Event>,
    expected: Seq,
}

impl<'a> ReplayCursor<'a> {
    /// Pop and return the next contiguous event, advancing `expected`.
    /// Returns `None` on an empty buffer or a hole (`first key > expected`).
    /// Entries with `seq < expected` (already consumed by an earlier partial
    /// replay attempt) are silently discarded — defensive; should not occur
    /// given `on_snapshot`'s pruning, but costs nothing to guard.
    pub fn pop_next(&mut self) -> Option<Event> {
        loop {
            let &s = self.buffer.keys().next()?;
            if s < self.expected {
                self.buffer.remove(&s);
                continue;
            }
            if s > self.expected {
                return None;
            }
            self.expected += 1;
            return self.buffer.remove(&s);
        }
    }

    /// The next sequence continuity still requires. After the walk ends,
    /// this is one past the highest contiguously-replayed sequence.
    pub fn expected(&self) -> Seq {
        self.expected
    }

    /// `true` if a buffered event remains beyond a hole (i.e. replay stopped
    /// short of exhausting the buffer) — the proof that continuity is NOT
    /// yet established.
    pub fn has_pending_future(&self) -> bool {
        self.buffer
            .keys()
            .next()
            .is_some_and(|&s| s > self.expected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventKind;
    use crate::types::{OrderId, Price, Qty, Side};

    fn ev(seq: Seq, order_id: u64) -> Event {
        Event {
            seq,
            ts: 0,
            kind: EventKind::Add {
                order_id: OrderId(order_id),
                side: Side::Bid,
                price: Price(100),
                qty: Qty(10),
            },
        }
    }

    #[test]
    fn buffer_orders_by_seq_regardless_of_insert_order() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(5, 1)).unwrap();
        b.buffer(ev(3, 2)).unwrap();
        b.buffer(ev(4, 3)).unwrap();
        assert_eq!(b.ordered_seqs(), vec![3, 4, 5]);
    }

    #[test]
    fn duplicate_seq_is_first_write_wins() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(5, 1)).unwrap();
        b.buffer(ev(5, 999)).unwrap(); // retransmit with different payload
        assert_eq!(b.len(), 1);
        match &b.get(5).unwrap().kind {
            EventKind::Add { order_id, .. } => assert_eq!(*order_id, OrderId(1)),
            _ => unreachable!(),
        }
    }

    #[test]
    fn overflow_when_capacity_exceeded_by_new_seq() {
        let mut b = RecoveryCoordinator::new(2);
        b.buffer(ev(1, 1)).unwrap();
        b.buffer(ev(2, 2)).unwrap();
        assert_eq!(b.buffer(ev(3, 3)), Err(BufferOverflow));
        assert_eq!(b.len(), 2);
    }

    #[test]
    fn duplicate_seq_at_full_capacity_does_not_overflow() {
        let mut b = RecoveryCoordinator::new(2);
        b.buffer(ev(1, 1)).unwrap();
        b.buffer(ev(2, 2)).unwrap();
        // Same seq again: first-write-wins dedup, not a new slot.
        assert_eq!(b.buffer(ev(1, 999)), Ok(()));
        assert_eq!(b.len(), 2);
    }

    fn snap(last_applied_seq: Seq) -> crate::snapshot::Snapshot {
        crate::snapshot::Snapshot {
            last_applied_seq,
            orders: vec![],
        }
    }

    // ---- on_snapshot boundary reconciliation -----------------------------

    #[test]
    fn snapshot_at_exact_boundary_proceeds_and_prunes_obsolete() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1048, 1)).unwrap();
        b.buffer(ev(1049, 2)).unwrap();
        let outcome = b.on_snapshot(&snap(1047), 1047);
        assert_eq!(outcome, RecoveryOutcome::Proceed { boundary: 1047 });
        assert_eq!(b.ordered_seqs(), vec![1048, 1049]);
    }

    #[test]
    fn snapshot_ahead_of_all_buffered_events_discards_everything() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1048, 1)).unwrap();
        let outcome = b.on_snapshot(&snap(1048), 1047);
        assert_eq!(outcome, RecoveryOutcome::Proceed { boundary: 1048 });
        assert!(
            b.is_empty(),
            "buffered 1048 is obsolete relative to a snapshot already at 1048"
        );
    }

    #[test]
    fn stale_snapshot_below_since_seq_minus_one_is_rejected() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1048, 1)).unwrap();
        // since_seq = 1047 means last known good = 1046; a snapshot at 1045
        // predates even that.
        let outcome = b.on_snapshot(&snap(1045), 1047);
        assert_eq!(outcome, RecoveryOutcome::Stale { boundary: 1045 });
        assert_eq!(
            b.ordered_seqs(),
            vec![1048],
            "stale snapshot must not prune the buffer"
        );
    }

    #[test]
    fn snapshot_one_below_since_seq_is_not_stale() {
        // boundary == since_seq - 1 covers exactly up to last known good —
        // useful, not stale.
        let mut b = RecoveryCoordinator::new(10);
        let outcome = b.on_snapshot(&snap(1046), 1047);
        assert_eq!(outcome, RecoveryOutcome::Proceed { boundary: 1046 });
    }

    // ---- ReplayCursor contiguous replay -----------------------------------

    #[test]
    fn replay_cursor_stops_before_missing_sequence() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1048, 1)).unwrap();
        b.buffer(ev(1049, 2)).unwrap();
        b.buffer(ev(1051, 3)).unwrap();
        let mut cursor = b.drain_replayable(1048);
        assert_eq!(cursor.pop_next().unwrap().seq, 1048);
        assert_eq!(cursor.pop_next().unwrap().seq, 1049);
        assert!(
            cursor.pop_next().is_none(),
            "1050 is missing; must stop before 1051"
        );
        assert_eq!(cursor.expected(), 1050);
        assert!(cursor.has_pending_future());
        assert_eq!(
            b.ordered_seqs(),
            vec![1051],
            "unreplayed future event preserved"
        );
    }

    #[test]
    fn replay_cursor_drains_fully_contiguous_buffer() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1048, 1)).unwrap();
        b.buffer(ev(1049, 2)).unwrap();
        let mut cursor = b.drain_replayable(1048);
        assert_eq!(cursor.pop_next().unwrap().seq, 1048);
        assert_eq!(cursor.pop_next().unwrap().seq, 1049);
        assert!(cursor.pop_next().is_none());
        assert_eq!(cursor.expected(), 1050);
        assert!(!cursor.has_pending_future());
        assert!(b.is_empty());
    }

    #[test]
    fn replay_cursor_over_empty_buffer_proves_trivial_continuity() {
        let mut b = RecoveryCoordinator::new(10);
        let mut cursor = b.drain_replayable(1049);
        assert!(cursor.pop_next().is_none());
        assert!(!cursor.has_pending_future());
        assert_eq!(cursor.expected(), 1049);
    }

    #[test]
    fn replay_cursor_ignores_entries_below_expected() {
        let mut b = RecoveryCoordinator::new(10);
        b.buffer(ev(1046, 1)).unwrap(); // already obsolete for this replay
        b.buffer(ev(1048, 2)).unwrap();
        let mut cursor = b.drain_replayable(1048);
        assert_eq!(cursor.pop_next().unwrap().seq, 1048);
        assert!(cursor.pop_next().is_none());
    }
}
