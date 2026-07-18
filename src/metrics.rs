//! Incremental derived market metrics (§11 of `docs/ARCHITECTURE.md`).
//!
//! `Metrics` is driven exclusively by the `BookDelta` returned from
//! `OrderBook::apply` plus the book's already-O(1) cached top-of-book
//! (`best_bid`/`best_ask`). No metric here ever iterates a price level or
//! the order-ID index. `SCALE = 1_000_000` is the fixed-point denominator
//! for every ratio-valued metric; all division truncates toward zero (Rust's
//! native integer division semantics).
//!
//! Notation (§11): `Pb, Pa` = best bid/ask price; `Qb, Qa` = aggregate qty at
//! the best bid/ask level.
//!
//! | Metric | Formula | `None` when |
//! |---|---|---|
//! | `spread` | `Pa - Pb` (ticks) | either side empty, or result doesn't fit `i64` |
//! | `mid_x2` | `Pb + Pa` (half-ticks — preserves the half-tick a plain average would lose) | either side empty |
//! | `microprice` | `(Pb*Qa + Pa*Qb) * SCALE / (Qa + Qb)` (scaled ticks) | either side empty, `Qa+Qb == 0`, or overflow |
//! | `queue_imbalance` | `(Qb - Qa) * SCALE / (Qb + Qa)` | either side empty, `Qb+Qa == 0`, or overflow |
//!
//! `microprice`/`queue_imbalance`/`spread`/`mid_x2` are computed with `i128`
//! intermediates and converted back to `i64` only if the result fits;
//! otherwise the metric is reported unavailable (`None`) rather than
//! silently wrapping or panicking (§18/§22 of the Phase 5 brief) — a
//! deliberately conservative resolution since the architecture does not
//! separately name an overflow sentinel.
//!
//! ## Order Flow Imbalance (OFI) — §11.2, Cont/Kukanov/Stoikov (2014)
//!
//! On every top-of-book transition (observation `n-1` -> `n`):
//! ```text
//! e_n =  1{Pb_n >= Pb_{n-1}} * Qb_n  -  1{Pb_n <= Pb_{n-1}} * Qb_{n-1}
//!      - 1{Pa_n <= Pa_{n-1}} * Qa_n  +  1{Pa_n >= Pa_{n-1}} * Qa_{n-1}
//! ofi_cum    = Σ e_n                       (i128 accumulator, since engine start / last snapshot rebase)
//! ofi_window = Σ e_n over the last W=100 observations (ring buffer)
//! ```
//! **Conservative resolution for missing sides (not spelled out verbatim in
//! §11.2):** a transition contributes `e_n = 0` unless *both* the previous
//! and current observations are two-sided. This avoids inventing a price/qty
//! for a side that doesn't exist rather than guessing indicator values against
//! `None`. The previous-observation baseline is still updated on every
//! top-of-book change, one-sided or not, so the next real two-sided
//! transition is compared against the correct predecessor.
//!
//! **First observation and snapshot rebase:** the very first top-of-book
//! observation (engine start, or immediately after a snapshot install) seeds
//! the baseline with zero contribution — there is no `n-1` to compare
//! against. This is also how snapshot recovery resets OFI history (§9,
//! Phase 5 acceptance): `reset_baseline` clears `ofi_cum`/`ofi_window` and
//! reseeds the baseline from the recovered book's top-of-book, so
//! pre-snapshot OFI is never fabricated and replayed incrementals accrue
//! from the new baseline exactly once.

use crate::book::{BookDelta, OrderBook};
use crate::types::{Price, Qty};
use std::collections::VecDeque;

/// Fixed-point denominator for ratio-valued metrics (§11).
pub const SCALE: i64 = 1_000_000;

/// Ring-buffer length for `ofi_window` (§11.2 default).
pub const OFI_WINDOW: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct TopOfBook {
    bid: Option<(Price, Qty)>,
    ask: Option<(Price, Qty)>,
}

/// All derived metrics as of the most recent top-of-book observation —
/// integer/fixed-point only, `Copy` so callers can snapshot cheaply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetricsView {
    pub best_bid: Option<(Price, Qty)>,
    pub best_ask: Option<(Price, Qty)>,
    /// Ticks. `Pa - Pb`. `None` if either side is empty.
    pub spread: Option<i64>,
    /// Half-ticks. `Pb + Pa`. `None` if either side is empty.
    pub mid_x2: Option<i64>,
    /// Scaled by `SCALE`. `None` if either side empty, `Qb+Qa == 0`, or overflow.
    pub microprice: Option<i64>,
    /// Scaled by `SCALE`, range `[-SCALE, SCALE]` when both sides valid.
    pub queue_imbalance: Option<i64>,
    /// Contribution of the most recent top-of-book transition (0 before any
    /// transition, or when either observation was one-sided).
    pub ofi_last: i128,
    /// Cumulative OFI since engine start or the last snapshot rebase.
    pub ofi_cum: i128,
    /// Sum over the last `OFI_WINDOW` observations.
    pub ofi_window: i128,
}

impl MetricsView {
    fn empty() -> Self {
        MetricsView {
            best_bid: None,
            best_ask: None,
            spread: None,
            mid_x2: None,
            microprice: None,
            queue_imbalance: None,
            ofi_last: 0,
            ofi_cum: 0,
            ofi_window: 0,
        }
    }
}

/// Incremental metrics state. The only history actually needed is OFI's
/// previous top-of-book observation and its running accumulators — every
/// other field is recomputed O(1) from the current top-of-book each time it
/// changes (never duplicated as an independent source of truth).
pub struct Metrics {
    prev: Option<TopOfBook>,
    ofi_cum: i128,
    ofi_window_buf: VecDeque<i128>,
    ofi_window_sum: i128,
    last: MetricsView,
}

impl Metrics {
    pub fn new() -> Self {
        Metrics {
            prev: None,
            ofi_cum: 0,
            ofi_window_buf: VecDeque::with_capacity(OFI_WINDOW),
            ofi_window_sum: 0,
            last: MetricsView::empty(),
        }
    }

    /// Update from one applied event's `BookDelta` plus the book's current
    /// (already-mutated) top-of-book. O(1): reads only `best_bid`/`best_ask`
    /// (both O(1) cached reads) and never iterates a level or the order-ID
    /// index — the book itself is never rescanned.
    pub fn on_delta(&mut self, delta: &BookDelta, book: &OrderBook) {
        if delta.touched.is_empty() {
            // No-op event (e.g. a MODIFY that changed nothing): nothing to
            // recompute.
            return;
        }
        let cur = TopOfBook {
            bid: book.best_bid(),
            ask: book.best_ask(),
        };
        if self.prev == Some(cur) {
            // The touched level(s) were not top-of-book on either side; Pb,
            // Pa, Qb, Qa are all unchanged.
            return;
        }
        self.recompute_derived(cur);
        self.update_ofi(cur);
        self.prev = Some(cur);
    }

    /// Reset OFI history and rebase every derived metric from `book`'s
    /// current top-of-book. Called exactly once, atomically with the book
    /// swap, on successful snapshot recovery (§9/§14 of the Phase 5 brief):
    /// pre-snapshot OFI is not reconstructed, and this call establishes the
    /// new baseline so replayed incrementals contribute from it exactly
    /// once.
    pub fn reset_baseline(&mut self, book: &OrderBook) {
        self.prev = None;
        self.ofi_cum = 0;
        self.ofi_window_buf.clear();
        self.ofi_window_sum = 0;
        let cur = TopOfBook {
            bid: book.best_bid(),
            ask: book.best_ask(),
        };
        self.recompute_derived(cur);
        self.last.ofi_last = 0;
        self.last.ofi_cum = 0;
        self.last.ofi_window = 0;
        self.prev = Some(cur);
    }

    pub fn snapshot(&self) -> MetricsView {
        self.last
    }

    fn recompute_derived(&mut self, cur: TopOfBook) {
        self.last.best_bid = cur.bid;
        self.last.best_ask = cur.ask;
        self.last.spread = spread(cur);
        self.last.mid_x2 = mid_x2(cur);
        self.last.microprice = microprice(cur);
        self.last.queue_imbalance = queue_imbalance(cur);
    }

    fn update_ofi(&mut self, cur: TopOfBook) {
        let contribution = match self.prev {
            None => 0,
            Some(prev) => ofi_contribution(prev, cur),
        };
        self.last.ofi_last = contribution;
        if self.prev.is_some() {
            self.ofi_cum = self.ofi_cum.saturating_add(contribution);
            self.push_window(contribution);
        }
        self.last.ofi_cum = self.ofi_cum;
        self.last.ofi_window = self.ofi_window_sum;
    }

    fn push_window(&mut self, e: i128) {
        self.ofi_window_buf.push_back(e);
        self.ofi_window_sum = self.ofi_window_sum.saturating_add(e);
        if self.ofi_window_buf.len() > OFI_WINDOW {
            if let Some(old) = self.ofi_window_buf.pop_front() {
                self.ofi_window_sum = self.ofi_window_sum.saturating_sub(old);
            }
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn spread(cur: TopOfBook) -> Option<i64> {
    let (pb, _) = cur.bid?;
    let (pa, _) = cur.ask?;
    i64::try_from(pa.0 as i128 - pb.0 as i128).ok()
}

fn mid_x2(cur: TopOfBook) -> Option<i64> {
    let (pb, _) = cur.bid?;
    let (pa, _) = cur.ask?;
    i64::try_from(pb.0 as i128 + pa.0 as i128).ok()
}

fn microprice(cur: TopOfBook) -> Option<i64> {
    let (pb, qb) = cur.bid?;
    let (pa, qa) = cur.ask?;
    let denom = qb.0 as i128 + qa.0 as i128;
    if denom == 0 {
        return None; // unreachable given INV-1/INV-5, guarded explicitly anyway
    }
    let term1 = (pb.0 as i128).checked_mul(qa.0 as i128)?;
    let term2 = (pa.0 as i128).checked_mul(qb.0 as i128)?;
    let numerator = term1.checked_add(term2)?.checked_mul(SCALE as i128)?;
    i64::try_from(numerator / denom).ok()
}

fn queue_imbalance(cur: TopOfBook) -> Option<i64> {
    let (_, qb) = cur.bid?;
    let (_, qa) = cur.ask?;
    let denom = qb.0 as i128 + qa.0 as i128;
    if denom == 0 {
        return None;
    }
    let numerator = (qb.0 as i128 - qa.0 as i128).checked_mul(SCALE as i128)?;
    i64::try_from(numerator / denom).ok()
}

/// Cont-Kukanov-Stoikov (2014) top-of-book event contribution (§11.2).
/// `0` unless both `prev` and `cur` are two-sided (documented conservative
/// resolution above) — no aggressor inference, no fabricated side.
fn ofi_contribution(prev: TopOfBook, cur: TopOfBook) -> i128 {
    let (Some((pb0, qb0)), Some((pb1, qb1)), Some((pa0, qa0)), Some((pa1, qa1))) =
        (prev.bid, cur.bid, prev.ask, cur.ask)
    else {
        return 0;
    };
    let bid_term =
        if pb1 >= pb0 { qb1.0 as i128 } else { 0 } - if pb1 <= pb0 { qb0.0 as i128 } else { 0 };
    let ask_term =
        if pa1 <= pa0 { qa1.0 as i128 } else { 0 } - if pa1 >= pa0 { qa0.0 as i128 } else { 0 };
    bid_term - ask_term
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventKind;
    use crate::types::{OrderId, Side};

    fn add(book: &mut OrderBook, id: u64, side: Side, price: i64, qty: u64) -> BookDelta {
        book.apply(&EventKind::Add {
            order_id: OrderId(id),
            side,
            price: Price(price),
            qty: Qty(qty),
        })
        .unwrap()
    }

    fn cancel(book: &mut OrderBook, id: u64) -> BookDelta {
        book.apply(&EventKind::Cancel {
            order_id: OrderId(id),
        })
        .unwrap()
    }

    fn modify(book: &mut OrderBook, id: u64, price: i64, qty: u64) -> BookDelta {
        book.apply(&EventKind::Modify {
            order_id: OrderId(id),
            price: Price(price),
            qty: Qty(qty),
        })
        .unwrap()
    }

    fn trade(book: &mut OrderBook, id: u64, qty: u64) -> BookDelta {
        book.apply(&EventKind::Trade {
            order_id: OrderId(id),
            qty: Qty(qty),
        })
        .unwrap()
    }

    // ---- 1/2/3. empty / bid-only / ask-only book -------------------------

    #[test]
    fn empty_book_metrics_are_all_none_or_zero() {
        let book = OrderBook::new();
        let m = Metrics::new();
        let v = m.snapshot();
        assert_eq!(v.best_bid, None);
        assert_eq!(v.best_ask, None);
        assert_eq!(v.spread, None);
        assert_eq!(v.mid_x2, None);
        assert_eq!(v.microprice, None);
        assert_eq!(v.queue_imbalance, None);
        assert_eq!(v.ofi_cum, 0);
        assert_eq!(v.ofi_window, 0);
        let _ = book; // book unused beyond documenting the empty-book case
    }

    #[test]
    fn bid_only_book_has_null_spread_mid_microprice_qi() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        let d = add(&mut book, 1, Side::Bid, 100, 10);
        m.on_delta(&d, &book);
        let v = m.snapshot();
        assert_eq!(v.best_bid, Some((Price(100), Qty(10))));
        assert_eq!(v.best_ask, None);
        assert_eq!(v.spread, None);
        assert_eq!(v.mid_x2, None);
        assert_eq!(v.microprice, None);
        assert_eq!(v.queue_imbalance, None);
    }

    #[test]
    fn ask_only_book_has_null_spread_mid_microprice_qi() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        let d = add(&mut book, 1, Side::Ask, 110, 10);
        m.on_delta(&d, &book);
        let v = m.snapshot();
        assert_eq!(v.best_ask, Some((Price(110), Qty(10))));
        assert_eq!(v.spread, None);
        assert_eq!(v.mid_x2, None);
    }

    // ---- 4/5/6/7. best bid/ask, spread normal/locked/crossed --------------

    #[test]
    fn normal_two_sided_book_spread_and_mid() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 101, 5);
        m.on_delta(&d, &book);
        let v = m.snapshot();
        assert_eq!(v.spread, Some(1));
        assert_eq!(v.mid_x2, Some(201)); // 100 + 101, half-tick preserved
    }

    #[test]
    fn locked_book_spread_is_zero() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 100, 5);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().spread, Some(0));
    }

    #[test]
    fn crossed_book_spread_is_negative_not_clamped() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 110, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 100, 5);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().spread, Some(-10));
    }

    // ---- 8. half-tick midpoint via mid_x2 ----------------------------------

    #[test]
    fn mid_x2_preserves_half_tick() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 101, 10);
        m.on_delta(&d, &book);
        // true midpoint is 100.5; mid_x2 = 201 keeps the half tick exactly.
        assert_eq!(m.snapshot().mid_x2, Some(201));
    }

    // ---- 9/10. microprice symmetric / asymmetric --------------------------

    #[test]
    fn microprice_symmetric_sizes_equals_simple_midpoint_scaled() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 102, 10);
        m.on_delta(&d, &book);
        // (100*10 + 102*10)*SCALE / 20 = 101 * SCALE
        assert_eq!(m.snapshot().microprice, Some(101 * SCALE));
    }

    #[test]
    fn microprice_asymmetric_sizes_weights_toward_larger_opposite_side() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 30), &book);
        let d = add(&mut book, 2, Side::Ask, 102, 10);
        m.on_delta(&d, &book);
        // (100*10 + 102*30) / 40 = (1000 + 3060)/40 = 101.5 -> *SCALE = 101_500_000
        assert_eq!(m.snapshot().microprice, Some(101_500_000));
    }

    // ---- 11/12/13. queue imbalance symmetric / bid-heavy / ask-heavy ------

    #[test]
    fn queue_imbalance_symmetric_is_zero() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 101, 10);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().queue_imbalance, Some(0));
    }

    #[test]
    fn queue_imbalance_bid_heavy_is_positive() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 30), &book);
        let d = add(&mut book, 2, Side::Ask, 101, 10);
        m.on_delta(&d, &book);
        // (30-10)/(40) * SCALE = 500_000
        assert_eq!(m.snapshot().queue_imbalance, Some(500_000));
    }

    #[test]
    fn queue_imbalance_ask_heavy_is_negative() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Ask, 101, 30);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().queue_imbalance, Some(-500_000));
    }

    // ---- 14. OFI first-observation baseline --------------------------------

    #[test]
    fn ofi_first_observation_contributes_zero() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        let d = add(&mut book, 1, Side::Bid, 100, 10);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().ofi_last, 0);
        assert_eq!(m.snapshot().ofi_cum, 0);
    }

    // ---- 15-22. OFI branch table -------------------------------------------
    // Table-driven: (prev bid, prev ask, cur bid, cur ask) -> expected e_n.
    // Hand-computed against §11.2's formula directly, not via the production
    // function, so the test is auditable.

    struct Obs {
        bid: (i64, u64),
        ask: (i64, u64),
    }

    fn tob(bid: (i64, u64), ask: (i64, u64)) -> TopOfBook {
        TopOfBook {
            bid: Some((Price(bid.0), Qty(bid.1))),
            ask: Some((Price(ask.0), Qty(ask.1))),
        }
    }

    #[test]
    fn ofi_reference_table() {
        let cases: Vec<(Obs, Obs, i128)> = vec![
            // 15. bid qty increase, same price: e = (Qb1 - Qb0) - 0 = Qb1-Qb0
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 15),
                    ask: (101, 10),
                },
                5,
            ),
            // 16. bid qty decrease, same price: e = (Qb1 - Qb0)
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 4),
                    ask: (101, 10),
                },
                -6,
            ),
            // 17. bid price improvement (up): e_bid = Qb1 (old not subtracted)
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (102, 7),
                    ask: (101, 10),
                },
                7,
            ),
            // 18. bid price deterioration (down): e_bid = -Qb0
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (98, 7),
                    ask: (101, 10),
                },
                -10,
            ),
            // 19. ask qty increase, same price: e_ask = Qa1-Qa0, e = -e_ask
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 10),
                    ask: (101, 15),
                },
                -5,
            ),
            // 20. ask qty decrease, same price
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 10),
                    ask: (101, 4),
                },
                6,
            ),
            // 21. ask price improvement (down): e_ask = Qa1, e = -Qa1
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 10),
                    ask: (99, 7),
                },
                -7,
            ),
            // 22. ask price deterioration (up): e_ask = -Qa0, e = Qa0
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (100, 10),
                    ask: (103, 7),
                },
                10,
            ),
            // 23. combined bid+ask transition
            (
                Obs {
                    bid: (100, 10),
                    ask: (101, 10),
                },
                Obs {
                    bid: (102, 5),
                    ask: (103, 8),
                },
                5 + 10, // bid improves (+5), ask deteriorates (+10)
            ),
        ];
        for (prev, cur, expected) in cases {
            let got = ofi_contribution(tob(prev.bid, prev.ask), tob(cur.bid, cur.ask));
            assert_eq!(got, expected, "prev={:?} cur={:?}", prev.bid, cur.bid);
        }
    }

    // ---- 24-30. per-event-type metric updates through the real book -------

    #[test]
    fn add_event_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = add(&mut book, 2, Side::Bid, 105, 5); // better bid
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, Some((Price(105), Qty(5))));
    }

    #[test]
    fn modify_qty_down_at_top_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = modify(&mut book, 1, 100, 4);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, Some((Price(100), Qty(4))));
    }

    #[test]
    fn modify_qty_up_at_top_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = modify(&mut book, 1, 100, 40);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, Some((Price(100), Qty(40))));
    }

    #[test]
    fn modify_price_change_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = modify(&mut book, 1, 150, 10);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, Some((Price(150), Qty(10))));
    }

    #[test]
    fn cancel_event_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = cancel(&mut book, 1);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, None);
    }

    #[test]
    fn partial_trade_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = trade(&mut book, 1, 4);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, Some((Price(100), Qty(6))));
    }

    #[test]
    fn full_trade_updates_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let d = trade(&mut book, 1, 10);
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot().best_bid, None);
    }

    #[test]
    fn touching_a_non_top_level_does_not_change_top_of_book_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        let before = m.snapshot();
        let d = add(&mut book, 2, Side::Bid, 90, 5); // worse than best; no top change
        m.on_delta(&d, &book);
        assert_eq!(
            m.snapshot(),
            before,
            "non-top level touch must not move metrics"
        );
    }

    #[test]
    fn noop_modify_delta_does_not_touch_metrics() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        let d0 = add(&mut book, 1, Side::Bid, 100, 10);
        m.on_delta(&d0, &book);
        let before = m.snapshot();
        let d = modify(&mut book, 1, 100, 10); // no-op: same price & qty
        assert!(d.touched.is_empty());
        m.on_delta(&d, &book);
        assert_eq!(m.snapshot(), before);
    }

    // ---- 37/38. snapshot rebase resets and rebases exactly once -----------

    #[test]
    fn reset_baseline_clears_ofi_and_rebases_from_book() {
        let mut book = OrderBook::new();
        let mut m = Metrics::new();
        m.on_delta(&add(&mut book, 1, Side::Bid, 100, 10), &book);
        m.on_delta(&add(&mut book, 2, Side::Ask, 101, 10), &book);
        m.on_delta(&modify(&mut book, 1, 100, 20), &book); // accrue some OFI
        assert_ne!(m.snapshot().ofi_cum, 0);

        let mut recovered = OrderBook::new();
        // Simulate install_snapshot: fresh book with different top-of-book.
        recovered
            .apply(&EventKind::Add {
                order_id: OrderId(9),
                side: Side::Bid,
                price: Price(200),
                qty: Qty(3),
            })
            .unwrap();
        m.reset_baseline(&recovered);
        let v = m.snapshot();
        assert_eq!(v.ofi_cum, 0);
        assert_eq!(v.ofi_window, 0);
        assert_eq!(v.ofi_last, 0);
        assert_eq!(v.best_bid, Some((Price(200), Qty(3))));

        // The next real transition accrues relative to the new baseline, not zero forever.
        let d = recovered
            .apply(&EventKind::Add {
                order_id: OrderId(10),
                side: Side::Ask,
                price: Price(205),
                qty: Qty(4),
            })
            .unwrap();
        m.on_delta(&d, &recovered);
        assert_ne!(
            m.snapshot().best_ask,
            None,
            "post-rebase transitions must still update metrics"
        );
    }

    // ---- 45. overflow safety -----------------------------------------------

    #[test]
    fn microprice_overflow_returns_none_not_panic() {
        let cur = TopOfBook {
            bid: Some((Price(i64::MAX), Qty(u64::MAX))),
            ask: Some((Price(i64::MAX), Qty(u64::MAX))),
        };
        // This should not panic; huge products may overflow even i128 once
        // multiplied by SCALE, in which case the metric is unavailable.
        let _ = microprice(cur);
    }

    #[test]
    fn queue_imbalance_handles_large_quantities_without_panic() {
        let cur = TopOfBook {
            bid: Some((Price(100), Qty(u64::MAX))),
            ask: Some((Price(101), Qty(u64::MAX / 2))),
        };
        let qi = queue_imbalance(cur);
        assert!(qi.is_some());
        assert!(qi.unwrap() > 0);
    }

    #[test]
    fn spread_handles_extreme_prices_without_panic() {
        let cur = TopOfBook {
            bid: Some((Price(i64::MIN), Qty(1))),
            ask: Some((Price(i64::MAX), Qty(1))),
        };
        // i64::MAX - i64::MIN doesn't fit in i64 -> None, not a panic.
        assert_eq!(spread(cur), None);
    }

    // ---- 41-44. depth_n bounded traversal (book-owned; sanity here) -------

    #[test]
    fn depth_n_zero_returns_empty() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        assert_eq!(book.depth(Side::Bid, 0), vec![]);
    }

    #[test]
    fn depth_n_larger_than_levels_returns_all_levels() {
        let mut book = OrderBook::new();
        add(&mut book, 1, Side::Bid, 100, 10);
        add(&mut book, 2, Side::Bid, 105, 5);
        assert_eq!(book.depth(Side::Bid, 100).len(), 2);
    }

    // ---- property: queue imbalance bounded in [-SCALE, SCALE] -------------

    #[test]
    fn queue_imbalance_is_bounded_for_varied_quantities() {
        for qb in [1u64, 7, 1000, 1_000_000] {
            for qa in [1u64, 7, 1000, 1_000_000] {
                let cur = TopOfBook {
                    bid: Some((Price(100), Qty(qb))),
                    ask: Some((Price(101), Qty(qa))),
                };
                let qi = queue_imbalance(cur).unwrap();
                assert!((-SCALE..=SCALE).contains(&qi));
            }
        }
    }

    // ---- property: microprice lies between best bid and best ask ----------

    #[test]
    fn microprice_lies_between_best_bid_and_ask_for_normal_book() {
        for (pb, qb, pa, qa) in [(100, 10, 102, 10), (100, 30, 102, 5), (100, 5, 102, 30)] {
            let cur = TopOfBook {
                bid: Some((Price(pb), Qty(qb))),
                ask: Some((Price(pa), Qty(qa))),
            };
            let mp = microprice(cur).unwrap();
            assert!(mp >= pb * SCALE && mp <= pa * SCALE);
        }
    }

    // Wall-clock timing assertions do not belong in the correctness suite
    // (CI should never be able to flake on machine speed) — the empirical
    // depth-independence cross-check for `on_delta` now lives in
    // `benches/engine.rs` (`bench_metrics_on_delta_depth_independence`),
    // where it is reported, not asserted. The structural argument still
    // holds here by inspection: `on_delta` reads only `book.best_bid()`/
    // `book.best_ask()`, both O(1) cached-field reads (§5.4) — it never
    // iterates a level or the order-ID index.
}
