//! Sequence classification and tracking (§7.1, §15 of `docs/ARCHITECTURE.md`).
//!
//! Pure classification: no book access, no I/O, no recovery/engine-state
//! knowledge. `SequenceTracker` only knows "what sequence number do we
//! expect next" and how an arriving sequence number compares to it.

use crate::types::Seq;

/// Classification of an incoming `seq` against the tracker's `expected` (§7.1).
///
/// `AlreadyApplied` covers both true retransmitted duplicates and genuinely
/// late (stale) events: with only a sequence number the two are
/// indistinguishable, and both are dropped identically (§7.1, ADR 10), so a
/// single variant is the honest representation rather than inventing a
/// distinction the engine cannot make.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqClass {
    AlreadyApplied,
    InOrder,
    Future,
}

/// Sentinel: advancing past `Seq::MAX` is unrepresentable. §10 forbids
/// wraparound on the correctness path, so this is surfaced as an explicit
/// error rather than silently wrapping to zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeqOverflow;

/// Tracks the next expected sequence number. Owned exclusively by `Engine`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceTracker {
    expected: Seq,
}

impl SequenceTracker {
    /// `start_seq` is the first sequence number the engine expects to see.
    /// There is no separate "unset" state: the first event is classified by
    /// the same rule as every other event, against this value. A stream
    /// whose first event does not equal `start_seq` is a gap (or stale) from
    /// the very first event — that is correct, not a special case.
    pub fn new(start_seq: Seq) -> Self {
        SequenceTracker {
            expected: start_seq,
        }
    }

    pub fn classify(&self, seq: Seq) -> SeqClass {
        if seq < self.expected {
            SeqClass::AlreadyApplied
        } else if seq == self.expected {
            SeqClass::InOrder
        } else {
            SeqClass::Future
        }
    }

    /// Record that `seq` has been handled in-order — either applied or
    /// lenient-rejected; either way the slot at `seq` is consumed and must
    /// not be revisited (§8.2). Advances `expected` to `seq + 1`.
    pub fn advance(&mut self, seq: Seq) -> Result<(), SeqOverflow> {
        self.expected = seq.checked_add(1).ok_or(SeqOverflow)?;
        Ok(())
    }

    pub fn expected(&self) -> Seq {
        self.expected
    }

    /// Install the next-expected sequence directly, bypassing `advance`'s
    /// "one at a time" semantics. Used exactly once, by snapshot recovery
    /// (§9.3/§9.15): after a candidate book proves contiguity through some
    /// sequence `R`, the tracker must jump straight to `R + 1` rather than
    /// replaying `advance` calls for events the candidate book already
    /// reflects.
    pub fn set_expected(&mut self, expected: Seq) {
        self.expected = expected;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_expected_seq_is_in_order() {
        let t = SequenceTracker::new(1047);
        assert_eq!(t.classify(1047), SeqClass::InOrder);
    }

    #[test]
    fn exact_expected_is_in_order() {
        let mut t = SequenceTracker::new(1);
        t.advance(1).unwrap();
        assert_eq!(t.expected(), 2);
        assert_eq!(t.classify(2), SeqClass::InOrder);
    }

    #[test]
    fn immediately_previous_seq_is_already_applied() {
        let mut t = SequenceTracker::new(1);
        t.advance(1).unwrap();
        assert_eq!(t.classify(1), SeqClass::AlreadyApplied);
    }

    #[test]
    fn much_older_seq_is_already_applied() {
        let mut t = SequenceTracker::new(1);
        t.advance(1).unwrap();
        t.advance(2).unwrap();
        t.advance(3).unwrap();
        assert_eq!(t.classify(1), SeqClass::AlreadyApplied);
    }

    #[test]
    fn expected_plus_one_is_future() {
        let t = SequenceTracker::new(1047);
        assert_eq!(t.classify(1048), SeqClass::Future);
    }

    #[test]
    fn large_forward_gap_is_future() {
        let t = SequenceTracker::new(1047);
        assert_eq!(t.classify(1_000_000), SeqClass::Future);
    }

    #[test]
    fn advance_at_u64_max_overflows_without_wrapping() {
        let mut t = SequenceTracker::new(u64::MAX);
        assert_eq!(t.classify(u64::MAX), SeqClass::InOrder);
        assert_eq!(t.advance(u64::MAX), Err(SeqOverflow));
        // Failed advance must not silently wrap `expected` to 0.
        assert_eq!(t.expected(), u64::MAX);
    }

    #[test]
    fn expected_starts_at_configured_start_seq() {
        let t = SequenceTracker::new(500);
        assert_eq!(t.expected(), 500);
    }
}
