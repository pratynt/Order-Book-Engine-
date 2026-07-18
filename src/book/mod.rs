//! The sequence-agnostic order book core (§5.6, §6.2, Phase 2 of
//! `docs/ARCHITECTURE.md`).
//!
//! `OrderBook` owns all book mutable state and applies already-approved
//! events. It knows nothing about sequence numbers, recovery, or engine
//! state — that is the concern of `sequence.rs`/`engine.rs` in a later
//! phase.

pub mod level;
pub mod side;
pub mod slab;

use crate::book::side::BookSide;
use crate::book::slab::{OrderSlab, SlotIdx};
use crate::event::EventKind;
use crate::snapshot::Snapshot;
use crate::types::{OrderId, Price, Qty, Side};
use std::collections::HashMap;

/// Mutation errors from applying a single event to the book. This is the
/// Phase 2 (sequence-agnostic) error contract; Phase 3's `Fatal`/`Reject`
/// strictness tiers are built on top of these, not implemented here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookError {
    /// `ADD` referenced an `order_id` that is already live.
    DuplicateOrderId(OrderId),
    /// `MODIFY`/`CANCEL`/`TRADE` referenced an `order_id` with no resting order.
    UnknownOrder(OrderId),
    /// `ADD`/`MODIFY` supplied `qty == 0` (INV-1: no order has zero qty).
    ZeroQty,
    /// `TRADE` executed quantity exceeded the resting order's quantity.
    Overfill {
        order_id: OrderId,
        exec_qty: Qty,
        resting_qty: Qty,
    },
    /// Internal accounting invariant broken (e.g. quantity underflow). This
    /// indicates an engine defect, never bad input — see §8.4.
    InvariantViolated(&'static str),
}

impl std::fmt::Display for BookError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BookError::DuplicateOrderId(id) => write!(f, "duplicate order id {id}"),
            BookError::UnknownOrder(id) => write!(f, "unknown order id {id}"),
            BookError::ZeroQty => write!(f, "zero quantity"),
            BookError::Overfill {
                order_id,
                exec_qty,
                resting_qty,
            } => write!(
                f,
                "overfill on order {order_id}: exec_qty {exec_qty} > resting_qty {resting_qty}"
            ),
            BookError::InvariantViolated(msg) => write!(f, "invariant violated: {msg}"),
        }
    }
}

impl std::error::Error for BookError {}

/// One price level's quantity change caused by an applied event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LevelChange {
    pub side: Side,
    pub price: Price,
    pub old_qty: Qty,
    pub new_qty: Qty,
}

/// What changed as a result of applying one event — the only input later
/// incremental-metric logic receives (§15). `touched` has at most two
/// entries (a cross-level `MODIFY` touches the old and new level).
///
/// Deviation from §15's literal `SmallVec<[LevelChange; 2]>`: `smallvec` is
/// not a declared dependency (§3/§17), so a plain `Vec` is used instead.
/// Functionally equivalent; `touched.len()` is never more than 2 in Phase 2.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BookDelta {
    pub touched: Vec<LevelChange>,
    pub top_changed: bool,
}

impl BookDelta {
    fn empty() -> Self {
        BookDelta::default()
    }
}

/// Owns all mutable book state: both sides, the order arena, and the
/// order-ID index. Sequence-agnostic — see module docs.
pub struct OrderBook {
    bids: BookSide,
    asks: BookSide,
    slab: OrderSlab,
    orders: HashMap<OrderId, SlotIdx>,
}

impl OrderBook {
    pub fn new() -> Self {
        OrderBook {
            bids: BookSide::new(Side::Bid),
            asks: BookSide::new(Side::Ask),
            slab: OrderSlab::new(),
            orders: HashMap::new(),
        }
    }

    /// Disjoint-field borrow: a mutable `BookSide` and the shared `OrderSlab`
    /// at once. `level.append`/`level.unlink` need `&mut OrderSlab` while the
    /// caller still holds a `&mut PriceLevel` borrowed from the side, so a
    /// plain `self.side_mut(side)` followed by `&mut self.slab` does not
    /// borrow-check (both look like borrows of all of `self`). Splitting the
    /// fields explicitly here is the standard fix and keeps it in one place.
    fn side_and_slab_mut(&mut self, side: Side) -> (&mut BookSide, &mut OrderSlab) {
        match side {
            Side::Bid => (&mut self.bids, &mut self.slab),
            Side::Ask => (&mut self.asks, &mut self.slab),
        }
    }

    fn side(&self, side: Side) -> &BookSide {
        match side {
            Side::Bid => &self.bids,
            Side::Ask => &self.asks,
        }
    }

    /// Apply one already sequence-approved event. Rejected events leave the
    /// book byte-for-byte unchanged (validated before any mutation begins).
    pub fn apply(&mut self, kind: &EventKind) -> Result<BookDelta, BookError> {
        let delta = match kind {
            EventKind::Add {
                order_id,
                side,
                price,
                qty,
            } => self.apply_add(*order_id, *side, *price, *qty)?,
            EventKind::Modify {
                order_id,
                price,
                qty,
            } => self.apply_modify(*order_id, *price, *qty)?,
            EventKind::Cancel { order_id } => self.apply_cancel(*order_id)?,
            EventKind::Trade { order_id, qty } => self.apply_trade(*order_id, *qty)?,
        };
        #[cfg(debug_assertions)]
        self.check_invariants();
        Ok(delta)
    }

    /// Rebuild this book from an authoritative snapshot (§9.1, §15). The
    /// ONLY full-rebuild path in the engine. Infallible: the caller
    /// (`Engine::on_snapshot`) is required to have already run
    /// `Snapshot::validate()` — this method trusts that contract rather than
    /// re-deriving it, so a rejected snapshot never reaches here and never
    /// partially mutates a book.
    ///
    /// Orders are appended to their level in `snap.orders` order, which
    /// preserves FIFO queue-priority (A4) exactly as `apply_add` would have,
    /// without re-deriving sequence/duplicate semantics that belong to the
    /// live path.
    pub fn install_snapshot(&mut self, snap: &Snapshot) {
        *self = OrderBook::new();
        for o in &snap.orders {
            let idx = self.slab.alloc(o.order_id, o.side, o.price, o.qty);
            let (bookside, slab) = self.side_and_slab_mut(o.side);
            let (level, _created) = bookside.get_or_create_level(o.price);
            level.append(slab, idx, o.qty);
            self.orders.insert(o.order_id, idx);
        }
        #[cfg(debug_assertions)]
        self.check_invariants();
    }

    // ---- ADD ---------------------------------------------------------

    fn apply_add(
        &mut self,
        order_id: OrderId,
        side: Side,
        price: Price,
        qty: Qty,
    ) -> Result<BookDelta, BookError> {
        if self.orders.contains_key(&order_id) {
            return Err(BookError::DuplicateOrderId(order_id));
        }
        if qty.0 == 0 {
            return Err(BookError::ZeroQty);
        }

        let idx = self.slab.alloc(order_id, side, price, qty);
        let (bookside, slab) = self.side_and_slab_mut(side);
        let (level, _created) = bookside.get_or_create_level(price);
        let old_qty = level.total_qty;
        level.append(slab, idx, qty);
        let new_qty = level.total_qty;
        let top_changed = bookside.best_price() == Some(price);

        self.orders.insert(order_id, idx);

        Ok(BookDelta {
            touched: vec![LevelChange {
                side,
                price,
                old_qty,
                new_qty,
            }],
            top_changed,
        })
    }

    // ---- CANCEL --------------------------------------------------------

    fn apply_cancel(&mut self, order_id: OrderId) -> Result<BookDelta, BookError> {
        let idx = *self
            .orders
            .get(&order_id)
            .ok_or(BookError::UnknownOrder(order_id))?;
        let side = self.slab.get(idx).side;
        let price = self.slab.get(idx).price;
        let top_changed = self.side(side).best_price() == Some(price);
        let change = self.remove_resting_order(idx)?;
        self.orders.remove(&order_id);
        self.slab.free(idx);
        Ok(BookDelta {
            touched: vec![change],
            top_changed,
        })
    }

    /// Shared removal path for CANCEL and full-fill TRADE: unlink from the
    /// level, remove the level if it emptied. Does NOT touch the order-ID
    /// index or free the slab slot — callers do that once they've read
    /// whatever slot fields they still need.
    fn remove_resting_order(&mut self, idx: SlotIdx) -> Result<LevelChange, BookError> {
        let (side, price, qty) = {
            let slot = self.slab.get(idx);
            (slot.side, slot.price, slot.qty)
        };
        let (bookside, slab) = self.side_and_slab_mut(side);
        let level = bookside
            .level_mut(price)
            .expect("order-ID index points at a live order whose level must exist (INV-7)");
        let old_qty = level.total_qty;
        level
            .unlink(slab, idx, qty)
            .map_err(BookError::InvariantViolated)?;
        let new_qty = level.total_qty;
        let empty = level.is_empty();
        if empty {
            bookside.remove_level(price);
        }
        Ok(LevelChange {
            side,
            price,
            old_qty,
            new_qty,
        })
    }

    // ---- TRADE -----------------------------------------------------------

    fn apply_trade(&mut self, order_id: OrderId, exec_qty: Qty) -> Result<BookDelta, BookError> {
        let idx = *self
            .orders
            .get(&order_id)
            .ok_or(BookError::UnknownOrder(order_id))?;
        let resting_qty = self.slab.get(idx).qty;

        if exec_qty.0 > resting_qty.0 {
            return Err(BookError::Overfill {
                order_id,
                exec_qty,
                resting_qty,
            });
        }

        if exec_qty.0 == resting_qty.0 {
            // Full fill: identical removal path to CANCEL.
            let side = self.slab.get(idx).side;
            let price = self.slab.get(idx).price;
            let top_changed = self.side(side).best_price() == Some(price);
            let change = self.remove_resting_order(idx)?;
            self.orders.remove(&order_id);
            self.slab.free(idx);
            return Ok(BookDelta {
                touched: vec![change],
                top_changed,
            });
        }

        // Partial fill: decrement in place. Priority retained — the order
        // stays at its current queue position.
        let (side, price) = {
            let slot = self.slab.get(idx);
            (slot.side, slot.price)
        };
        let remaining = Qty(resting_qty.0 - exec_qty.0);
        let (bookside, slab) = self.side_and_slab_mut(side);
        let level = bookside
            .level_mut(price)
            .expect("order-ID index points at a live order whose level must exist (INV-7)");
        let old_qty = level.total_qty;
        level.total_qty =
            Qty(level
                .total_qty
                .0
                .checked_sub(exec_qty.0)
                .ok_or(BookError::InvariantViolated(
                    "PriceLevel total_qty underflow on trade",
                ))?);
        let new_qty = level.total_qty;
        slab.get_mut(idx).qty = remaining;
        let top_changed = bookside.best_price() == Some(price);

        Ok(BookDelta {
            touched: vec![LevelChange {
                side,
                price,
                old_qty,
                new_qty,
            }],
            top_changed,
        })
    }

    // ---- MODIFY ------------------------------------------------------

    fn apply_modify(
        &mut self,
        order_id: OrderId,
        new_price: Price,
        new_qty: Qty,
    ) -> Result<BookDelta, BookError> {
        let idx = *self
            .orders
            .get(&order_id)
            .ok_or(BookError::UnknownOrder(order_id))?;
        if new_qty.0 == 0 {
            return Err(BookError::ZeroQty);
        }
        let (side, old_price, old_qty) = {
            let slot = self.slab.get(idx);
            (slot.side, slot.price, slot.qty)
        };

        if new_price == old_price && new_qty == old_qty {
            // No-op: both unchanged, priority retained, no state change.
            return Ok(BookDelta::empty());
        }

        if new_price == old_price && new_qty.0 < old_qty.0 {
            return self.modify_qty_down_in_place(idx, side, old_price, old_qty, new_qty);
        }

        if new_price == old_price {
            // qty increases at the same price: priority lost, move to tail.
            return self.modify_lose_priority_same_level(idx, side, old_price, old_qty, new_qty);
        }

        // Price changes (any qty direction): priority lost, move to the
        // tail of the (possibly new) level.
        self.modify_price_change(idx, side, old_price, old_qty, new_price, new_qty)
    }

    fn modify_qty_down_in_place(
        &mut self,
        idx: SlotIdx,
        side: Side,
        price: Price,
        old_slot_qty: Qty,
        new_slot_qty: Qty,
    ) -> Result<BookDelta, BookError> {
        let (bookside, slab) = self.side_and_slab_mut(side);
        let level = bookside
            .level_mut(price)
            .expect("order-ID index points at a live order whose level must exist (INV-7)");
        let old_qty = level.total_qty;
        let shrink = old_slot_qty.0 - new_slot_qty.0;
        level.total_qty =
            Qty(level
                .total_qty
                .0
                .checked_sub(shrink)
                .ok_or(BookError::InvariantViolated(
                    "PriceLevel total_qty underflow on modify",
                ))?);
        let new_qty = level.total_qty;
        slab.get_mut(idx).qty = new_slot_qty;
        let top_changed = bookside.best_price() == Some(price);
        Ok(BookDelta {
            touched: vec![LevelChange {
                side,
                price,
                old_qty,
                new_qty,
            }],
            top_changed,
        })
    }

    fn modify_lose_priority_same_level(
        &mut self,
        idx: SlotIdx,
        side: Side,
        price: Price,
        old_slot_qty: Qty,
        new_slot_qty: Qty,
    ) -> Result<BookDelta, BookError> {
        let (bookside, slab) = self.side_and_slab_mut(side);
        let level = bookside
            .level_mut(price)
            .expect("order-ID index points at a live order whose level must exist (INV-7)");
        let old_qty = level.total_qty;
        level
            .unlink(slab, idx, old_slot_qty)
            .map_err(BookError::InvariantViolated)?;
        slab.get_mut(idx).qty = new_slot_qty;
        level.append(slab, idx, new_slot_qty);
        let new_qty = level.total_qty;
        let top_changed = bookside.best_price() == Some(price);
        Ok(BookDelta {
            touched: vec![LevelChange {
                side,
                price,
                old_qty,
                new_qty,
            }],
            top_changed,
        })
    }

    fn modify_price_change(
        &mut self,
        idx: SlotIdx,
        side: Side,
        old_price: Price,
        old_slot_qty: Qty,
        new_price: Price,
        new_slot_qty: Qty,
    ) -> Result<BookDelta, BookError> {
        let (bookside, slab) = self.side_and_slab_mut(side);
        let best_before = bookside.best_price();

        // Remove from the old level.
        let old_level = bookside
            .level_mut(old_price)
            .expect("order-ID index points at a live order whose level must exist (INV-7)");
        let old_level_before = old_level.total_qty;
        old_level
            .unlink(slab, idx, old_slot_qty)
            .map_err(BookError::InvariantViolated)?;
        let old_level_after = old_level.total_qty;
        if old_level.is_empty() {
            bookside.remove_level(old_price);
        }

        // Append to the tail of the (possibly new) level at new_price.
        slab.get_mut(idx).price = new_price;
        slab.get_mut(idx).qty = new_slot_qty;
        let (new_level, _created) = bookside.get_or_create_level(new_price);
        let new_level_before = new_level.total_qty;
        new_level.append(slab, idx, new_slot_qty);
        let new_level_after = new_level.total_qty;

        let top_changed = bookside.best_price() != best_before;

        Ok(BookDelta {
            touched: vec![
                LevelChange {
                    side,
                    price: old_price,
                    old_qty: old_level_before,
                    new_qty: old_level_after,
                },
                LevelChange {
                    side,
                    price: new_price,
                    old_qty: new_level_before,
                    new_qty: new_level_after,
                },
            ],
            top_changed,
        })
    }

    // ---- Read-only queries -------------------------------------------

    pub fn best_bid(&self) -> Option<(Price, Qty)> {
        self.bids
            .best_price()
            .map(|p| (p, self.bids.best_qty().unwrap()))
    }

    pub fn best_ask(&self) -> Option<(Price, Qty)> {
        self.asks
            .best_price()
            .map(|p| (p, self.asks.best_qty().unwrap()))
    }

    /// Side-generic form of `best_bid`/`best_ask`, for callers that already
    /// have a `Side` value (e.g. tests iterating both sides).
    pub fn best(&self, side: Side) -> Option<(Price, Qty)> {
        match side {
            Side::Bid => self.best_bid(),
            Side::Ask => self.best_ask(),
        }
    }

    /// Deterministic best-to-worst depth for `side`, up to `n` levels.
    /// O(n), independent of book size (§5.7).
    pub fn depth(&self, side: Side, n: usize) -> Vec<(Price, Qty, u32)> {
        let mut v = self.side(side).levels_ordered();
        v.truncate(n);
        v
    }

    /// FIFO-ordered `(order_id, qty)` pairs resting at `price` on `side`.
    /// Deterministic; walks the intrusive list, never the order-ID `HashMap`.
    pub fn level_orders(&self, side: Side, price: Price) -> Vec<(OrderId, Qty)> {
        let mut out = Vec::new();
        let Some(level) = self.side(side).level(price) else {
            return out;
        };
        let mut cur = level.head;
        while cur != crate::book::slab::NIL {
            let slot = self.slab.get(cur);
            out.push((slot.order_id, slot.qty));
            cur = slot.next;
        }
        out
    }

    pub fn resting_order_count(&self) -> u32 {
        self.slab.live_count()
    }

    pub fn contains_order(&self, order_id: OrderId) -> bool {
        self.orders.contains_key(&order_id)
    }

    /// Debug/test-only invariant checker (§12: INV-1..INV-5, INV-7, INV-8).
    /// Sequence/trust invariants (INV-6, INV-9, INV-10) are out of scope —
    /// they belong to `sequence.rs`/`engine.rs`.
    ///
    /// Available whenever `debug_assertions` is on (its production call sites
    /// in `apply`/`install_snapshot` are gated the same way) or whenever the
    /// crate is compiled for tests — otherwise `cargo test --release`/`cargo
    /// bench` would fail to compile the unit tests in this module that call
    /// it directly.
    #[cfg(any(test, debug_assertions))]
    pub fn check_invariants(&self) {
        let mut total_live_via_levels = 0u32;
        for side in [Side::Bid, Side::Ask] {
            let bookside = self.side(side);

            // INV-4: cached best equals actual extremum.
            debug_assert_eq!(
                bookside.best_price(),
                bookside.actual_extremum(),
                "INV-4 violated: cached best != actual extremum for {side:?}"
            );

            for (price, level) in bookside.iter_levels() {
                // INV-5: no empty level remains indexed.
                debug_assert!(
                    !level.is_empty(),
                    "INV-5 violated: empty level indexed at {price:?} on {side:?}"
                );
                debug_assert_eq!(
                    level.price, *price,
                    "level.price does not match its map key"
                );

                // Walk the FIFO list once: checks INV-1, INV-3, INV-8, and
                // per-order side/price consistency (part of INV-7).
                let mut sum_qty = 0u64;
                let mut count = 0u32;
                let mut cur = level.head;
                let mut prev = crate::book::slab::NIL;
                while cur != crate::book::slab::NIL {
                    let slot = self.slab.get(cur);
                    debug_assert_ne!(slot.qty.0, 0, "INV-1 violated: zero-qty resting order");
                    debug_assert_eq!(slot.side, side, "order side does not match containing side");
                    debug_assert_eq!(
                        slot.price, *price,
                        "order price does not match containing level"
                    );
                    debug_assert_eq!(slot.prev, prev, "INV-8 violated: broken prev link");
                    sum_qty += slot.qty.0;
                    count += 1;
                    prev = cur;
                    cur = slot.next;
                }
                debug_assert_eq!(
                    prev, level.tail,
                    "INV-8 violated: tail does not match FIFO walk end"
                );
                debug_assert_eq!(
                    count, level.order_count,
                    "INV-3 violated: order_count mismatch"
                );
                debug_assert_eq!(
                    sum_qty, level.total_qty.0,
                    "INV-3 violated: total_qty mismatch"
                );
                total_live_via_levels += count;
            }
        }

        // INV-7: orders index and slab agree exactly.
        debug_assert_eq!(
            self.orders.len() as u32,
            self.slab.live_count(),
            "INV-7 violated: orders.len() != slab.live_count()"
        );
        debug_assert_eq!(
            total_live_via_levels,
            self.slab.live_count(),
            "INV-7 violated: live orders reachable from levels != slab.live_count()"
        );
        for (&order_id, &idx) in self.orders.iter() {
            let slot = self.slab.get(idx);
            debug_assert_eq!(
                slot.order_id, order_id,
                "INV-7 violated: index entry points at wrong slot"
            );
        }
    }
}

impl Default for OrderBook {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn add(book: &mut OrderBook, id: u64, side: Side, price: i64, qty: u64) -> BookDelta {
        book.apply(&EventKind::Add {
            order_id: OrderId(id),
            side,
            price: Price(price),
            qty: Qty(qty),
        })
        .expect("add should succeed")
    }

    fn cancel(book: &mut OrderBook, id: u64) -> Result<BookDelta, BookError> {
        book.apply(&EventKind::Cancel {
            order_id: OrderId(id),
        })
    }

    fn modify(book: &mut OrderBook, id: u64, price: i64, qty: u64) -> Result<BookDelta, BookError> {
        book.apply(&EventKind::Modify {
            order_id: OrderId(id),
            price: Price(price),
            qty: Qty(qty),
        })
    }

    fn trade(book: &mut OrderBook, id: u64, qty: u64) -> Result<BookDelta, BookError> {
        book.apply(&EventKind::Trade {
            order_id: OrderId(id),
            qty: Qty(qty),
        })
    }

    fn ids(book: &OrderBook, side: Side, price: i64) -> Vec<u64> {
        book.level_orders(side, Price(price))
            .into_iter()
            .map(|(o, _)| o.0)
            .collect()
    }

    // 1. first ADD
    #[test]
    fn first_add_creates_level_and_best() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        assert_eq!(book.best_bid(), Some((Price(100), Qty(10))));
        assert_eq!(ids(&book, Side::Bid, 100), vec![1]);
        book.check_invariants();
    }

    // 2/3. multiple orders same level preserve FIFO (bid, ask)
    #[test]
    fn multiple_orders_same_bid_level_preserve_fifo() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        add(&mut book, 3, Side::Bid, 100, 30);
        assert_eq!(ids(&book, Side::Bid, 100), vec![1, 2, 3]);
        book.check_invariants();
    }

    #[test]
    fn multiple_orders_same_ask_level_preserve_fifo() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Ask, 100, 10);
        add(&mut book, 2, Side::Ask, 100, 20);
        add(&mut book, 3, Side::Ask, 100, 30);
        assert_eq!(ids(&book, Side::Ask, 100), vec![1, 2, 3]);
        book.check_invariants();
    }

    // 4/5. multiple bid/ask levels
    #[test]
    fn multiple_bid_levels_ordered_best_first() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 150, 10);
        add(&mut book, 3, Side::Bid, 120, 10);
        let prices: Vec<i64> = book
            .depth(Side::Bid, 10)
            .into_iter()
            .map(|(p, _, _)| p.0)
            .collect();
        assert_eq!(prices, vec![150, 120, 100]);
        book.check_invariants();
    }

    #[test]
    fn multiple_ask_levels_ordered_best_first() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Ask, 150, 10);
        add(&mut book, 2, Side::Ask, 100, 10);
        add(&mut book, 3, Side::Ask, 120, 10);
        let prices: Vec<i64> = book
            .depth(Side::Ask, 10)
            .into_iter()
            .map(|(p, _, _)| p.0)
            .collect();
        assert_eq!(prices, vec![100, 120, 150]);
        book.check_invariants();
    }

    // 6/7. best bid/ask cache transitions
    #[test]
    fn best_bid_cache_transitions() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        assert_eq!(book.best_bid().unwrap().0, Price(100));
        add(&mut book, 2, Side::Bid, 150, 10); // better
        assert_eq!(book.best_bid().unwrap().0, Price(150));
        add(&mut book, 3, Side::Bid, 90, 10); // worse
        assert_eq!(book.best_bid().unwrap().0, Price(150));
        cancel(&mut book, 2).unwrap(); // remove best -> recompute
        assert_eq!(book.best_bid().unwrap().0, Price(100));
        book.check_invariants();
    }

    #[test]
    fn best_ask_cache_transitions() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Ask, 150, 10);
        assert_eq!(book.best_ask().unwrap().0, Price(150));
        add(&mut book, 2, Side::Ask, 100, 10); // better (lower)
        assert_eq!(book.best_ask().unwrap().0, Price(100));
        add(&mut book, 3, Side::Ask, 200, 10); // worse
        assert_eq!(book.best_ask().unwrap().0, Price(100));
        cancel(&mut book, 2).unwrap(); // remove best -> recompute
        assert_eq!(book.best_ask().unwrap().0, Price(150));
        book.check_invariants();
    }

    // 8/9/10/11. cancel head/middle/tail/only
    #[test]
    fn cancel_head_updates_links() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        cancel(&mut book, 1).unwrap();
        assert_eq!(ids(&book, Side::Bid, 100), vec![2]);
        book.check_invariants();
    }

    #[test]
    fn cancel_middle_updates_links() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        add(&mut book, 3, Side::Bid, 100, 30);
        cancel(&mut book, 2).unwrap();
        assert_eq!(ids(&book, Side::Bid, 100), vec![1, 3]);
        book.check_invariants();
    }

    #[test]
    fn cancel_tail_updates_links() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        cancel(&mut book, 2).unwrap();
        assert_eq!(ids(&book, Side::Bid, 100), vec![1]);
        book.check_invariants();
    }

    #[test]
    fn cancel_only_order_removes_level() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        cancel(&mut book, 1).unwrap();
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.depth(Side::Bid, 10), vec![]);
        book.check_invariants();
    }

    // 12. partial TRADE
    #[test]
    fn partial_trade_retains_priority() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        trade(&mut book, 1, 4).unwrap();
        assert_eq!(ids(&book, Side::Bid, 100), vec![1, 2], "priority retained");
        assert_eq!(book.level_orders(Side::Bid, Price(100))[0].1, Qty(6));
        assert_eq!(book.best_bid().unwrap().1, Qty(26));
        book.check_invariants();
    }

    // 13. full TRADE
    #[test]
    fn full_trade_removes_order_like_cancel() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        trade(&mut book, 1, 10).unwrap();
        assert_eq!(book.best_bid(), None);
        assert!(!book.contains_order(OrderId(1)));
        book.check_invariants();
    }

    // 14. overfill TRADE rejection + atomicity
    #[test]
    fn overfill_trade_rejected_and_book_unchanged() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        let before = book.depth(Side::Bid, 10);
        let err = trade(&mut book, 1, 11).unwrap_err();
        assert!(matches!(err, BookError::Overfill { .. }));
        assert_eq!(book.depth(Side::Bid, 10), before);
        assert_eq!(
            book.level_orders(Side::Bid, Price(100)),
            vec![(OrderId(1), Qty(10))]
        );
        book.check_invariants();
    }

    // 15. duplicate ADD rejection + atomicity
    #[test]
    fn duplicate_add_rejected_and_book_unchanged() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        let before_count = book.resting_order_count();
        let err = book
            .apply(&EventKind::Add {
                order_id: OrderId(1),
                side: Side::Bid,
                price: Price(200),
                qty: Qty(5),
            })
            .unwrap_err();
        assert!(matches!(err, BookError::DuplicateOrderId(_)));
        assert_eq!(book.resting_order_count(), before_count);
        assert_eq!(book.depth(Side::Bid, 10), vec![(Price(100), Qty(10), 1)]);
        book.check_invariants();
    }

    // 16. unknown CANCEL
    #[test]
    fn unknown_cancel_is_rejected() {
        let mut book = OrderBook::new();
        let err = cancel(&mut book, 999).unwrap_err();
        assert!(matches!(err, BookError::UnknownOrder(_)));
        book.check_invariants();
    }

    // 17. unknown MODIFY
    #[test]
    fn unknown_modify_is_rejected() {
        let mut book = OrderBook::new();
        let err = modify(&mut book, 999, 100, 10).unwrap_err();
        assert!(matches!(err, BookError::UnknownOrder(_)));
        book.check_invariants();
    }

    // 18. unknown TRADE
    #[test]
    fn unknown_trade_is_rejected() {
        let mut book = OrderBook::new();
        let err = trade(&mut book, 999, 10).unwrap_err();
        assert!(matches!(err, BookError::UnknownOrder(_)));
        book.check_invariants();
    }

    // 19. MODIFY quantity reduction retains priority
    #[test]
    fn modify_quantity_reduction_retains_priority() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        modify(&mut book, 1, 100, 4).unwrap();
        assert_eq!(
            ids(&book, Side::Bid, 100),
            vec![1, 2],
            "priority retained on qty-down"
        );
        assert_eq!(book.level_orders(Side::Bid, Price(100))[0].1, Qty(4));
        book.check_invariants();
    }

    // 20. MODIFY quantity increase loses priority
    #[test]
    fn modify_quantity_increase_loses_priority() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        modify(&mut book, 1, 100, 50).unwrap();
        assert_eq!(
            ids(&book, Side::Bid, 100),
            vec![2, 1],
            "order 1 moved to tail"
        );
        assert_eq!(book.level_orders(Side::Bid, Price(100))[1].1, Qty(50));
        book.check_invariants();
    }

    // 21. MODIFY price change loses priority
    #[test]
    fn modify_price_change_loses_priority_and_moves_level() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 110, 20);
        modify(&mut book, 1, 110, 10).unwrap();
        assert_eq!(ids(&book, Side::Bid, 100), Vec::<u64>::new());
        assert_eq!(ids(&book, Side::Bid, 110), vec![2, 1]);
        book.check_invariants();
    }

    // 22. MODIFY causing old level removal
    #[test]
    fn modify_price_change_removes_emptied_old_level() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        modify(&mut book, 1, 200, 10).unwrap();
        assert_eq!(book.depth(Side::Bid, 10), vec![(Price(200), Qty(10), 1)]);
        book.check_invariants();
    }

    // 23. MODIFY creating new best price
    #[test]
    fn modify_price_change_can_create_new_best() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 90, 10);
        modify(&mut book, 2, 150, 10).unwrap();
        assert_eq!(book.best_bid().unwrap().0, Price(150));
        book.check_invariants();
    }

    // MODIFY no-op retains state and priority
    #[test]
    fn modify_noop_leaves_state_unchanged() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        let before = book.depth(Side::Bid, 10);
        let delta = modify(&mut book, 1, 100, 10).unwrap();
        assert_eq!(delta.touched, vec![]);
        assert!(!delta.top_changed);
        assert_eq!(ids(&book, Side::Bid, 100), vec![1, 2]);
        assert_eq!(book.depth(Side::Bid, 10), before);
        book.check_invariants();
    }

    // MODIFY with zero qty rejected
    #[test]
    fn modify_zero_qty_rejected() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        let err = modify(&mut book, 1, 100, 0).unwrap_err();
        assert!(matches!(err, BookError::ZeroQty));
        assert_eq!(
            book.level_orders(Side::Bid, Price(100)),
            vec![(OrderId(1), Qty(10))]
        );
        book.check_invariants();
    }

    // ADD with zero qty rejected
    #[test]
    fn add_zero_qty_rejected() {
        let mut book = OrderBook::new();
        let err = book
            .apply(&EventKind::Add {
                order_id: OrderId(1),
                side: Side::Bid,
                price: Price(100),
                qty: Qty(0),
            })
            .unwrap_err();
        assert!(matches!(err, BookError::ZeroQty));
        assert_eq!(book.resting_order_count(), 0);
        book.check_invariants();
    }

    // 24. empty book
    #[test]
    fn empty_book_has_no_best_and_no_depth() {
        let book = OrderBook::new();
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.depth(Side::Bid, 5), vec![]);
        assert_eq!(book.depth(Side::Ask, 5), vec![]);
    }

    // 25. one-sided book
    #[test]
    fn one_sided_book_leaves_other_side_empty() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.best_bid(), Some((Price(100), Qty(10))));
        book.check_invariants();
    }

    // 26. crossed book representation (book layer does not forbid it —
    // crossed/locked detection and flagging is engine-layer, Phase 3).
    #[test]
    fn crossed_book_is_representable() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 110, 10);
        add(&mut book, 2, Side::Ask, 100, 10);
        assert_eq!(book.best_bid().unwrap().0, Price(110));
        assert_eq!(book.best_ask().unwrap().0, Price(100));
        book.check_invariants();
    }

    // 27. slot reuse
    #[test]
    fn cancelled_slot_is_reused_on_next_add() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        cancel(&mut book, 1).unwrap();
        add(&mut book, 2, Side::Bid, 100, 10);
        assert_eq!(book.resting_order_count(), 1);
        assert!(book.contains_order(OrderId(2)));
        book.check_invariants();
    }

    // 28. invariant checker over mixed mutations
    #[test]
    fn invariant_checker_holds_over_mixed_mutations() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 100, 20);
        add(&mut book, 3, Side::Ask, 110, 15);
        modify(&mut book, 1, 100, 5).unwrap();
        trade(&mut book, 2, 5).unwrap();
        modify(&mut book, 3, 120, 15).unwrap();
        cancel(&mut book, 1).unwrap();
        add(&mut book, 4, Side::Bid, 105, 8);
        trade(&mut book, 4, 8).unwrap();
        book.check_invariants();
    }

    #[test]
    fn book_delta_reports_correct_level_change_on_add() {
        let mut book = OrderBook::new();
        let delta = add(&mut book, 1, Side::Bid, 100, 10);
        assert_eq!(
            delta.touched,
            vec![LevelChange {
                side: Side::Bid,
                price: Price(100),
                old_qty: Qty(0),
                new_qty: Qty(10),
            }]
        );
        assert!(delta.top_changed);
    }

    #[test]
    fn modify_price_change_reports_two_level_changes() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        let delta = modify(&mut book, 1, 200, 10).unwrap();
        assert_eq!(delta.touched.len(), 2);
        assert_eq!(delta.touched[0].price, Price(100));
        assert_eq!(delta.touched[1].price, Price(200));
    }

    // ---- install_snapshot (Phase 4) --------------------------------------

    use crate::snapshot::{Snapshot, SnapshotOrder};

    fn snap_order(id: u64, side: Side, price: i64, qty: u64) -> SnapshotOrder {
        SnapshotOrder {
            order_id: OrderId(id),
            side,
            price: Price(price),
            qty: Qty(qty),
        }
    }

    #[test]
    fn install_snapshot_rebuilds_book_from_scratch() {
        let mut book = OrderBook::new();
        add(&mut book, 999, Side::Bid, 1, 1); // stale prior state
        let snap = Snapshot {
            last_applied_seq: 1047,
            orders: vec![
                snap_order(1, Side::Bid, 100, 10),
                snap_order(2, Side::Ask, 110, 5),
            ],
        };
        book.install_snapshot(&snap);
        assert!(
            !book.contains_order(OrderId(999)),
            "prior state must be cleared"
        );
        assert_eq!(book.best_bid(), Some((Price(100), Qty(10))));
        assert_eq!(book.best_ask(), Some((Price(110), Qty(5))));
        book.check_invariants();
    }

    #[test]
    fn install_snapshot_preserves_fifo_order_within_a_level() {
        let mut book = OrderBook::new();
        let snap = Snapshot {
            last_applied_seq: 1,
            orders: vec![
                snap_order(3, Side::Bid, 100, 30),
                snap_order(1, Side::Bid, 100, 10),
                snap_order(2, Side::Bid, 100, 20),
            ],
        };
        book.install_snapshot(&snap);
        assert_eq!(ids(&book, Side::Bid, 100), vec![3, 1, 2]);
        book.check_invariants();
    }

    #[test]
    fn install_snapshot_preserves_fifo_across_interleaved_levels() {
        let mut book = OrderBook::new();
        let snap = Snapshot {
            last_applied_seq: 1,
            orders: vec![
                snap_order(1, Side::Bid, 100, 10),
                snap_order(2, Side::Ask, 110, 10),
                snap_order(3, Side::Bid, 100, 20),
                snap_order(4, Side::Ask, 110, 20),
            ],
        };
        book.install_snapshot(&snap);
        assert_eq!(ids(&book, Side::Bid, 100), vec![1, 3]);
        assert_eq!(ids(&book, Side::Ask, 110), vec![2, 4]);
        book.check_invariants();
    }

    #[test]
    fn install_snapshot_with_multiple_price_levels_computes_correct_best() {
        let mut book = OrderBook::new();
        let snap = Snapshot {
            last_applied_seq: 1,
            orders: vec![
                snap_order(1, Side::Bid, 100, 10),
                snap_order(2, Side::Bid, 150, 10),
                snap_order(3, Side::Bid, 120, 10),
                snap_order(4, Side::Ask, 200, 10),
                snap_order(5, Side::Ask, 180, 10),
            ],
        };
        book.install_snapshot(&snap);
        assert_eq!(book.best_bid(), Some((Price(150), Qty(10))));
        assert_eq!(book.best_ask(), Some((Price(180), Qty(10))));
        book.check_invariants();
    }

    #[test]
    fn install_empty_snapshot_yields_empty_book() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        book.install_snapshot(&Snapshot {
            last_applied_seq: 0,
            orders: vec![],
        });
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
        assert_eq!(book.resting_order_count(), 0);
        book.check_invariants();
    }
}
