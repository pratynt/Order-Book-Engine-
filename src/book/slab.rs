//! Order storage: a slab arena with `u32` slot indices and an intrusive
//! free list (§5.2). No `Rc`/`RefCell`, no per-order heap allocation.

use crate::types::{OrderId, Price, Qty, Side};

/// Index into `OrderSlab::slots`. Internal state only — never appears in
/// output (§5.2 free-list determinism note).
pub type SlotIdx = u32;

/// Sentinel for "no slot" (list terminator / null link).
pub const NIL: SlotIdx = u32::MAX;

/// A resting order plus its intrusive FIFO links within its price level.
///
/// When a slot is free, `next` is repurposed as the free-list link; the
/// other fields are stale and must not be read.
#[derive(Debug, Clone, Copy)]
pub struct OrderSlot {
    pub order_id: OrderId,
    pub price: Price,
    pub qty: Qty,
    pub side: Side,
    pub prev: SlotIdx,
    pub next: SlotIdx,
}

/// Arena of `OrderSlot`s with O(1) amortised alloc/free and O(1) lookup by
/// stable index. Freed slots are recycled via an intrusive singly-linked
/// free list threaded through `OrderSlot::next`.
pub struct OrderSlab {
    slots: Vec<OrderSlot>,
    free_head: SlotIdx,
    live: u32,
}

impl OrderSlab {
    pub fn new() -> Self {
        OrderSlab {
            slots: Vec::new(),
            free_head: NIL,
            live: 0,
        }
    }

    /// Allocate a slot for a new resting order. O(1) amortised.
    /// `prev`/`next` are initialised to `NIL`; callers (price-level append)
    /// set the real links.
    pub fn alloc(&mut self, order_id: OrderId, side: Side, price: Price, qty: Qty) -> SlotIdx {
        let slot = OrderSlot {
            order_id,
            price,
            qty,
            side,
            prev: NIL,
            next: NIL,
        };
        let idx = if self.free_head != NIL {
            let idx = self.free_head;
            self.free_head = self.slots[idx as usize].next;
            self.slots[idx as usize] = slot;
            idx
        } else {
            let idx = self.slots.len() as SlotIdx;
            self.slots.push(slot);
            idx
        };
        self.live += 1;
        idx
    }

    /// Return a slot to the free list. O(1). Caller must ensure the slot is
    /// already unlinked from its price level.
    pub fn free(&mut self, idx: SlotIdx) {
        self.slots[idx as usize].next = self.free_head;
        self.free_head = idx;
        self.live -= 1;
    }

    pub fn get(&self, idx: SlotIdx) -> &OrderSlot {
        &self.slots[idx as usize]
    }

    pub fn get_mut(&mut self, idx: SlotIdx) -> &mut OrderSlot {
        &mut self.slots[idx as usize]
    }

    /// Number of currently-live (allocated, not freed) slots.
    pub fn live_count(&self) -> u32 {
        self.live
    }
}

impl Default for OrderSlab {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn oid(n: u64) -> OrderId {
        OrderId(n)
    }

    #[test]
    fn empty_slab_has_zero_live() {
        let slab = OrderSlab::new();
        assert_eq!(slab.live_count(), 0);
    }

    #[test]
    fn alloc_returns_increasing_indices_with_no_frees() {
        let mut slab = OrderSlab::new();
        let a = slab.alloc(oid(1), Side::Bid, Price(100), Qty(10));
        let b = slab.alloc(oid(2), Side::Bid, Price(100), Qty(20));
        assert_eq!(a, 0);
        assert_eq!(b, 1);
        assert_eq!(slab.live_count(), 2);
    }

    #[test]
    fn get_returns_stored_fields() {
        let mut slab = OrderSlab::new();
        let idx = slab.alloc(oid(7), Side::Ask, Price(500), Qty(30));
        let slot = slab.get(idx);
        assert_eq!(slot.order_id, oid(7));
        assert_eq!(slot.side, Side::Ask);
        assert_eq!(slot.price, Price(500));
        assert_eq!(slot.qty, Qty(30));
    }

    #[test]
    fn free_and_realloc_reuses_slot_index() {
        let mut slab = OrderSlab::new();
        let a = slab.alloc(oid(1), Side::Bid, Price(100), Qty(10));
        let _b = slab.alloc(oid(2), Side::Bid, Price(100), Qty(20));
        slab.free(a);
        assert_eq!(slab.live_count(), 1);
        let c = slab.alloc(oid(3), Side::Bid, Price(200), Qty(5));
        assert_eq!(c, a, "freed slot should be recycled");
        assert_eq!(slab.live_count(), 2);
        assert_eq!(slab.get(c).order_id, oid(3));
    }

    #[test]
    fn multiple_free_slots_form_a_valid_free_list() {
        let mut slab = OrderSlab::new();
        let a = slab.alloc(oid(1), Side::Bid, Price(1), Qty(1));
        let b = slab.alloc(oid(2), Side::Bid, Price(1), Qty(1));
        let c = slab.alloc(oid(3), Side::Bid, Price(1), Qty(1));
        slab.free(a);
        slab.free(b);
        slab.free(c);
        assert_eq!(slab.live_count(), 0);
        // Reallocate three times; each must come from the free set {a,b,c}.
        let mut seen = std::collections::HashSet::new();
        for _ in 0..3 {
            let idx = slab.alloc(oid(9), Side::Bid, Price(1), Qty(1));
            assert!(seen.insert(idx));
            assert!(idx == a || idx == b || idx == c);
        }
        assert_eq!(slab.live_count(), 3);
    }

    #[test]
    fn get_mut_allows_in_place_mutation() {
        let mut slab = OrderSlab::new();
        let idx = slab.alloc(oid(1), Side::Bid, Price(100), Qty(10));
        slab.get_mut(idx).qty = Qty(5);
        assert_eq!(slab.get(idx).qty, Qty(5));
    }
}
