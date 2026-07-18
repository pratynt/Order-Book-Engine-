//! Model-oracle property test (§12, §14.1): a deliberately naive reference
//! book (`Vec<Order>`, linear scan, no incremental maintenance) is driven by
//! the same random event stream as the real `OrderBook`. After every event,
//! their observable states — levels, FIFO order within a level, best
//! bid/ask, and error outcomes — must agree exactly.
//!
//! This is the highest-value test in the suite: it is the one most likely
//! to catch a bug in the real book's incremental link/qty maintenance,
//! because the naive model recomputes everything from scratch and cannot
//! share a mistaken assumption with the optimised implementation.

use order_book_engine::book::{BookError, OrderBook};
use order_book_engine::event::EventKind;
use order_book_engine::types::{OrderId, Price, Qty, Side};
use proptest::prelude::*;

// ---- Naive reference model -------------------------------------------

#[derive(Debug, Clone)]
struct NaiveOrder {
    id: u64,
    side: Side,
    price: i64,
    qty: u64,
}

/// Deliberately unoptimised: a flat `Vec`, linear scans for everything.
/// Correct by construction, not by cleverness.
#[derive(Default)]
struct NaiveBook {
    orders: Vec<NaiveOrder>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NaiveErrorKind {
    Duplicate,
    Unknown,
    ZeroQty,
    Overfill,
}

impl NaiveBook {
    fn find(&self, id: u64) -> Option<usize> {
        self.orders.iter().position(|o| o.id == id)
    }

    fn add(&mut self, id: u64, side: Side, price: i64, qty: u64) -> Result<(), NaiveErrorKind> {
        if self.find(id).is_some() {
            return Err(NaiveErrorKind::Duplicate);
        }
        if qty == 0 {
            return Err(NaiveErrorKind::ZeroQty);
        }
        self.orders.push(NaiveOrder {
            id,
            side,
            price,
            qty,
        });
        Ok(())
    }

    fn cancel(&mut self, id: u64) -> Result<(), NaiveErrorKind> {
        let idx = self.find(id).ok_or(NaiveErrorKind::Unknown)?;
        self.orders.remove(idx);
        Ok(())
    }

    fn modify(&mut self, id: u64, new_price: i64, new_qty: u64) -> Result<(), NaiveErrorKind> {
        let idx = self.find(id).ok_or(NaiveErrorKind::Unknown)?;
        if new_qty == 0 {
            return Err(NaiveErrorKind::ZeroQty);
        }
        let old = self.orders[idx].clone();
        if new_price == old.price && new_qty == old.qty {
            return Ok(()); // no-op, retains position
        }
        if new_price == old.price && new_qty < old.qty {
            self.orders[idx].qty = new_qty; // in place: retains FIFO position
            return Ok(());
        }
        // qty increase at same price, or any price change: loses priority.
        self.orders.remove(idx);
        self.orders.push(NaiveOrder {
            id,
            side: old.side,
            price: new_price,
            qty: new_qty,
        });
        Ok(())
    }

    fn trade(&mut self, id: u64, exec_qty: u64) -> Result<(), NaiveErrorKind> {
        let idx = self.find(id).ok_or(NaiveErrorKind::Unknown)?;
        let resting = self.orders[idx].qty;
        if exec_qty > resting {
            return Err(NaiveErrorKind::Overfill);
        }
        if exec_qty == resting {
            self.orders.remove(idx);
        } else {
            self.orders[idx].qty -= exec_qty;
        }
        Ok(())
    }

    /// Best-to-worst ordered `(price, total_qty, order_count)` for `side`,
    /// recomputed from scratch by a full scan every call.
    fn levels_ordered(&self, side: Side) -> Vec<(i64, u64, u32)> {
        let mut prices: Vec<i64> = self
            .orders
            .iter()
            .filter(|o| o.side == side)
            .map(|o| o.price)
            .collect();
        prices.sort_unstable();
        prices.dedup();
        if side == Side::Bid {
            prices.reverse();
        }
        prices
            .into_iter()
            .map(|p| {
                let members: Vec<&NaiveOrder> = self
                    .orders
                    .iter()
                    .filter(|o| o.side == side && o.price == p)
                    .collect();
                let total: u64 = members.iter().map(|o| o.qty).sum();
                (p, total, members.len() as u32)
            })
            .collect()
    }

    fn best(&self, side: Side) -> Option<(i64, u64)> {
        self.levels_ordered(side)
            .into_iter()
            .next()
            .map(|(p, q, _)| (p, q))
    }

    /// FIFO order-id sequence at a level: insertion-relative order in the
    /// `Vec`, filtered by side/price. Correct because every mutation that
    /// loses priority removes-then-pushes-to-back, and in-place mutations
    /// never change relative order.
    fn level_ids(&self, side: Side, price: i64) -> Vec<u64> {
        self.orders
            .iter()
            .filter(|o| o.side == side && o.price == price)
            .map(|o| o.id)
            .collect()
    }

    fn level_qtys(&self, side: Side, price: i64) -> Vec<u64> {
        self.orders
            .iter()
            .filter(|o| o.side == side && o.price == price)
            .map(|o| o.qty)
            .collect()
    }
}

fn classify(err: &BookError) -> NaiveErrorKind {
    match err {
        BookError::DuplicateOrderId(_) => NaiveErrorKind::Duplicate,
        BookError::UnknownOrder(_) => NaiveErrorKind::Unknown,
        BookError::ZeroQty => NaiveErrorKind::ZeroQty,
        BookError::Overfill { .. } => NaiveErrorKind::Overfill,
        BookError::InvariantViolated(msg) => {
            panic!("real book hit an internal invariant violation: {msg}")
        }
    }
}

// ---- Event generation ---------------------------------------------------

#[derive(Debug, Clone)]
enum Op {
    Add {
        id: u64,
        bid: bool,
        price: i64,
        qty: u64,
    },
    Modify {
        id: u64,
        price: i64,
        qty: u64,
    },
    Cancel {
        id: u64,
    },
    Trade {
        id: u64,
        qty: u64,
    },
}

fn op_strategy() -> impl Strategy<Value = Op> {
    let id = 0u64..12;
    let price = -4i64..4;
    let qty = 0u64..20;
    prop_oneof![
        (id.clone(), any::<bool>(), price.clone(), qty.clone()).prop_map(
            |(id, bid, price, qty)| Op::Add {
                id,
                bid,
                price,
                qty
            }
        ),
        (id.clone(), price, qty.clone()).prop_map(|(id, price, qty)| Op::Modify { id, price, qty }),
        id.clone().prop_map(|id| Op::Cancel { id }),
        (id, qty).prop_map(|(id, qty)| Op::Trade { id, qty }),
    ]
}

fn assert_states_match(real: &OrderBook, naive: &NaiveBook) {
    for side in [Side::Bid, Side::Ask] {
        assert_eq!(
            real.best(side).map(|(p, q)| (p.0, q.0)),
            naive.best(side),
            "best price/qty mismatch on {side:?}"
        );

        let real_levels: Vec<(i64, u64, u32)> = real
            .depth(side, usize::MAX)
            .into_iter()
            .map(|(p, q, c)| (p.0, q.0, c))
            .collect();
        assert_eq!(
            real_levels,
            naive.levels_ordered(side),
            "level list mismatch on {side:?}"
        );

        for &(price, _, _) in &real_levels {
            let real_ids: Vec<u64> = real
                .level_orders(side, Price(price))
                .into_iter()
                .map(|(o, _)| o.0)
                .collect();
            let real_qtys: Vec<u64> = real
                .level_orders(side, Price(price))
                .into_iter()
                .map(|(_, q)| q.0)
                .collect();
            assert_eq!(
                real_ids,
                naive.level_ids(side, price),
                "FIFO order-id mismatch at {price}"
            );
            assert_eq!(
                real_qtys,
                naive.level_qtys(side, price),
                "per-order qty mismatch at {price}"
            );
        }
    }
    assert_eq!(
        real.resting_order_count() as usize,
        naive.orders.len(),
        "total resting order count mismatch"
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn real_book_matches_naive_oracle(ops in prop::collection::vec(op_strategy(), 1..200)) {
        let mut real = OrderBook::new();
        let mut naive = NaiveBook::default();

        for op in ops {
            let (real_result, naive_result) = match op {
                Op::Add { id, bid, price, qty } => {
                    let side = if bid { Side::Bid } else { Side::Ask };
                    let r = real.apply(&EventKind::Add {
                        order_id: OrderId(id),
                        side,
                        price: Price(price),
                        qty: Qty(qty),
                    });
                    let n = naive.add(id, side, price, qty);
                    (r.map(|_| ()), n)
                }
                Op::Modify { id, price, qty } => {
                    let r = real.apply(&EventKind::Modify {
                        order_id: OrderId(id),
                        price: Price(price),
                        qty: Qty(qty),
                    });
                    let n = naive.modify(id, price, qty);
                    (r.map(|_| ()), n)
                }
                Op::Cancel { id } => {
                    let r = real.apply(&EventKind::Cancel { order_id: OrderId(id) });
                    let n = naive.cancel(id);
                    (r.map(|_| ()), n)
                }
                Op::Trade { id, qty } => {
                    let r = real.apply(&EventKind::Trade {
                        order_id: OrderId(id),
                        qty: Qty(qty),
                    });
                    let n = naive.trade(id, qty);
                    (r.map(|_| ()), n)
                }
            };

            match (&real_result, &naive_result) {
                (Ok(()), Ok(())) => {}
                (Err(re), Err(ne)) => prop_assert_eq!(classify(re), *ne, "error category mismatch"),
                (Ok(()), Err(ne)) => prop_assert!(false, "real book accepted an op the oracle rejected as {ne:?}"),
                (Err(re), Ok(())) => prop_assert!(false, "real book rejected an op ({re:?}) the oracle accepted"),
            }

            #[cfg(debug_assertions)]
            real.check_invariants();
            assert_states_match(&real, &naive);
        }
    }
}
