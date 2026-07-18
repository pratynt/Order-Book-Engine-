//! A single price level: an intrusive FIFO queue of resting orders plus
//! incrementally-maintained aggregate quantity and order count (§5.3).

use crate::book::slab::{OrderSlab, SlotIdx, NIL};
use crate::types::{Price, Qty};

#[derive(Debug, Clone, Copy)]
pub struct PriceLevel {
    pub price: Price,
    pub total_qty: Qty,
    pub order_count: u32,
    pub head: SlotIdx,
    pub tail: SlotIdx,
}

impl PriceLevel {
    pub fn new(price: Price) -> Self {
        PriceLevel {
            price,
            total_qty: Qty(0),
            order_count: 0,
            head: NIL,
            tail: NIL,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.order_count == 0
    }

    /// Append `idx` at the tail. O(1). The slot's `prev`/`next` links are
    /// set here; the slot's `qty` must already reflect `qty`.
    pub fn append(&mut self, slab: &mut OrderSlab, idx: SlotIdx, qty: Qty) {
        slab.get_mut(idx).prev = self.tail;
        slab.get_mut(idx).next = NIL;
        if self.tail != NIL {
            slab.get_mut(self.tail).next = idx;
        } else {
            self.head = idx;
        }
        self.tail = idx;
        self.order_count += 1;
        self.total_qty = Qty(self.total_qty.0 + qty.0);
    }

    /// Unlink `idx` (head, tail, middle, or the only order). O(1) — no
    /// traversal, since the caller already holds `idx` from the order-ID
    /// index. `qty` is the slot's current resting quantity, subtracted from
    /// `total_qty`.
    ///
    /// Returns `Err` only on an internal accounting bug (qty underflow),
    /// never on caller-supplied bad input.
    pub fn unlink(
        &mut self,
        slab: &mut OrderSlab,
        idx: SlotIdx,
        qty: Qty,
    ) -> Result<(), &'static str> {
        let (prev, next) = {
            let slot = slab.get(idx);
            (slot.prev, slot.next)
        };
        if prev != NIL {
            slab.get_mut(prev).next = next;
        } else {
            self.head = next;
        }
        if next != NIL {
            slab.get_mut(next).prev = prev;
        } else {
            self.tail = prev;
        }
        self.order_count -= 1;
        self.total_qty = Qty(self
            .total_qty
            .0
            .checked_sub(qty.0)
            .ok_or("PriceLevel::unlink: total_qty underflow")?);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{OrderId, Side};

    fn alloc(slab: &mut OrderSlab, id: u64, qty: u64) -> SlotIdx {
        slab.alloc(OrderId(id), Side::Bid, Price(100), Qty(qty))
    }

    #[test]
    fn append_single_order_sets_head_and_tail() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        level.append(&mut slab, a, Qty(10));
        assert_eq!(level.head, a);
        assert_eq!(level.tail, a);
        assert_eq!(level.order_count, 1);
        assert_eq!(level.total_qty, Qty(10));
        assert_eq!(slab.get(a).prev, NIL);
        assert_eq!(slab.get(a).next, NIL);
    }

    #[test]
    fn append_preserves_fifo_order() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        let b = alloc(&mut slab, 2, 20);
        let c = alloc(&mut slab, 3, 30);
        level.append(&mut slab, a, Qty(10));
        level.append(&mut slab, b, Qty(20));
        level.append(&mut slab, c, Qty(30));
        assert_eq!(level.head, a);
        assert_eq!(level.tail, c);
        assert_eq!(slab.get(a).next, b);
        assert_eq!(slab.get(b).prev, a);
        assert_eq!(slab.get(b).next, c);
        assert_eq!(slab.get(c).prev, b);
        assert_eq!(level.order_count, 3);
        assert_eq!(level.total_qty, Qty(60));
    }

    #[test]
    fn unlink_head_updates_new_head_prev_link() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        let b = alloc(&mut slab, 2, 20);
        level.append(&mut slab, a, Qty(10));
        level.append(&mut slab, b, Qty(20));
        level.unlink(&mut slab, a, Qty(10)).unwrap();
        assert_eq!(level.head, b);
        assert_eq!(level.tail, b);
        assert_eq!(slab.get(b).prev, NIL);
        assert_eq!(level.order_count, 1);
        assert_eq!(level.total_qty, Qty(20));
    }

    #[test]
    fn unlink_tail_updates_new_tail_next_link() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        let b = alloc(&mut slab, 2, 20);
        level.append(&mut slab, a, Qty(10));
        level.append(&mut slab, b, Qty(20));
        level.unlink(&mut slab, b, Qty(20)).unwrap();
        assert_eq!(level.head, a);
        assert_eq!(level.tail, a);
        assert_eq!(slab.get(a).next, NIL);
        assert_eq!(level.order_count, 1);
    }

    #[test]
    fn unlink_middle_updates_both_neighbors() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        let b = alloc(&mut slab, 2, 20);
        let c = alloc(&mut slab, 3, 30);
        level.append(&mut slab, a, Qty(10));
        level.append(&mut slab, b, Qty(20));
        level.append(&mut slab, c, Qty(30));
        level.unlink(&mut slab, b, Qty(20)).unwrap();
        assert_eq!(level.head, a);
        assert_eq!(level.tail, c);
        assert_eq!(slab.get(a).next, c);
        assert_eq!(slab.get(c).prev, a);
        assert_eq!(level.order_count, 2);
        assert_eq!(level.total_qty, Qty(40));
    }

    #[test]
    fn unlink_only_order_empties_level() {
        let mut slab = OrderSlab::new();
        let mut level = PriceLevel::new(Price(100));
        let a = alloc(&mut slab, 1, 10);
        level.append(&mut slab, a, Qty(10));
        level.unlink(&mut slab, a, Qty(10)).unwrap();
        assert_eq!(level.head, NIL);
        assert_eq!(level.tail, NIL);
        assert!(level.is_empty());
        assert_eq!(level.total_qty, Qty(0));
    }
}
