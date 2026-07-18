//! Recovery correctness oracle (§9.3, §14.1 scenario 6, Phase 4's key
//! correctness proof): for a randomly generated valid event stream with one
//! event's delivery delayed (forcing a gap), reconciling via a snapshot
//! taken at the clean prefix boundary plus replay of the buffered tail must
//! reconstruct EXACTLY the same book as a clean, in-order replay of the same
//! stream — same levels, same FIFO order, same quantities, same best
//! bid/ask, and the engine must end up `Live` with a trusted view.
//!
//! This does not model network snapshot acquisition (out of scope, §Scope
//! Boundary) — the snapshot here is computed directly from a freshly-built
//! `OrderBook` driven over the clean prefix, which is exactly what a
//! trustworthy snapshot source is assumed to provide (A1/A2, `snapshot.rs`).

use order_book_engine::book::OrderBook;
use order_book_engine::engine::{Config, Engine, EngineState};
use order_book_engine::event::{Event, EventKind};
use order_book_engine::snapshot::{Snapshot, SnapshotOrder};
use order_book_engine::types::{OrderId, Price, Qty, Side};
use proptest::prelude::*;

#[derive(Debug, Clone, Copy)]
struct RawOp {
    choice: u8,
    id_pick: u8,
    bid: bool,
    price: i8,
    qty: u8,
}

fn raw_op_strategy() -> impl Strategy<Value = RawOp> {
    (any::<u8>(), any::<u8>(), any::<bool>(), -8i8..8, 1u8..20).prop_map(
        |(choice, id_pick, bid, price, qty)| RawOp {
            choice,
            id_pick,
            bid,
            price,
            qty,
        },
    )
}

/// Deterministically turns raw fuzz input into a stream that is valid **by
/// construction**: ADD always allocates a fresh id; MODIFY/CANCEL/TRADE only
/// ever reference a currently-live id; TRADE never exceeds resting qty. This
/// keeps the property test focused on recovery reconciliation rather than
/// re-testing Phase 2/3's own error handling.
fn build_valid_stream(raws: &[RawOp]) -> Vec<Event> {
    let mut events = Vec::with_capacity(raws.len());
    let mut next_id = 1u64;
    let mut live: Vec<(u64, i64, u64)> = Vec::new(); // (id, price, qty)

    for (seq, raw) in (1u64..).zip(raws.iter()) {
        let op = raw.choice % 4;
        let kind = if live.is_empty() || op == 0 {
            let id = next_id;
            next_id += 1;
            let side = if raw.bid { Side::Bid } else { Side::Ask };
            let price = raw.price as i64;
            let qty = (raw.qty as u64).max(1);
            live.push((id, price, qty));
            EventKind::Add {
                order_id: OrderId(id),
                side,
                price: Price(price),
                qty: Qty(qty),
            }
        } else {
            let idx = raw.id_pick as usize % live.len();
            match op {
                1 => {
                    let (id, _, _) = live.remove(idx);
                    EventKind::Cancel {
                        order_id: OrderId(id),
                    }
                }
                2 => {
                    let (id, _, _) = live[idx];
                    let new_price = raw.price as i64;
                    let new_qty = (raw.qty as u64).max(1);
                    live[idx] = (id, new_price, new_qty);
                    EventKind::Modify {
                        order_id: OrderId(id),
                        price: Price(new_price),
                        qty: Qty(new_qty),
                    }
                }
                _ => {
                    let (id, _, resting) = live[idx];
                    let exec = 1 + (raw.qty as u64 % resting);
                    if exec == resting {
                        live.remove(idx);
                    } else {
                        live[idx].2 -= exec;
                    }
                    EventKind::Trade {
                        order_id: OrderId(id),
                        qty: Qty(exec),
                    }
                }
            }
        };
        events.push(Event { seq, ts: 0, kind });
    }
    events
}

/// Directly reads out `book`'s resting orders in canonical (side-major,
/// best-to-worst, FIFO-within-level) order — a valid A4-compliant snapshot
/// representation of exactly the state `book` holds after `last_applied_seq`
/// events.
fn snapshot_from_book(book: &OrderBook, last_applied_seq: u64) -> Snapshot {
    let mut orders = Vec::new();
    for side in [Side::Bid, Side::Ask] {
        for (price, _, _) in book.depth(side, usize::MAX) {
            for (order_id, qty) in book.level_orders(side, price) {
                orders.push(SnapshotOrder {
                    order_id,
                    side,
                    price,
                    qty,
                });
            }
        }
    }
    Snapshot {
        last_applied_seq,
        orders,
    }
}

fn assert_same_book(clean: &Engine, recovered: &Engine) {
    let a = clean.book_view().expect("clean path must be trusted");
    let b = recovered
        .book_view()
        .expect("recovered path must return to a trusted Live state");
    assert_eq!(a.best_bid(), b.best_bid(), "best bid mismatch");
    assert_eq!(a.best_ask(), b.best_ask(), "best ask mismatch");
    assert_eq!(
        a.resting_order_count(),
        b.resting_order_count(),
        "resting order count mismatch"
    );
    for side in [Side::Bid, Side::Ask] {
        let a_levels = a.depth(side, usize::MAX);
        let b_levels = b.depth(side, usize::MAX);
        assert_eq!(a_levels, b_levels, "level list mismatch on {side:?}");
        for (price, _, _) in a_levels {
            assert_eq!(
                a.level_orders(side, price),
                b.level_orders(side, price),
                "FIFO order/qty mismatch at {side:?} {price:?}"
            );
        }
    }
}

/// Runs both paths for one generated stream and one delayed sequence
/// number, asserting the recovered book matches the clean one exactly.
fn run_case(events: &[Event], delayed_seq: u64) {
    let mut clean = Engine::new(Config::default());
    for ev in events {
        clean.on_event(ev.clone());
    }
    assert_eq!(
        *clean.state(),
        EngineState::Live,
        "generator must only ever produce valid, non-fatal events"
    );

    let mut recovered = Engine::new(Config {
        max_recovery_attempts: 8,
        ..Config::default()
    });
    let delayed_event = events
        .iter()
        .find(|e| e.seq == delayed_seq)
        .cloned()
        .expect("delayed_seq must name a real event in this stream");
    for ev in events {
        if ev.seq != delayed_seq {
            recovered.on_event(ev.clone());
        }
    }
    assert!(matches!(*recovered.state(), EngineState::Recovering { .. }));
    recovered.on_event(delayed_event); // now arrives late; buffered, not applied

    // Snapshot at the clean prefix boundary immediately before the delay.
    let boundary = delayed_seq - 1;
    let mut prefix_book = OrderBook::new();
    for ev in events.iter().take_while(|e| e.seq <= boundary) {
        prefix_book
            .apply(&ev.kind)
            .expect("prefix must be valid by construction");
    }
    recovered.on_snapshot(snapshot_from_book(&prefix_book, boundary));

    assert_same_book(&clean, &recovered);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// The phase's key correctness proof (§14.1 scenario 6, item 16/17 of
    /// the Phase 4 objective): a gap-injected stream that successfully
    /// recovers produces the same final canonical book as a clean replay of
    /// the complete ordered stream.
    #[test]
    fn recovery_matches_clean_replay(
        raws in prop::collection::vec(raw_op_strategy(), 6..40),
        delay_pick in 0usize..1000,
    ) {
        let events = build_valid_stream(&raws);
        prop_assume!(events.len() >= 4);
        // Delayed seq must leave at least one later event so a real gap
        // forms (delaying the very last event never opens a gap at all).
        let delayed_seq = 1 + (delay_pick % (events.len() - 1)) as u64;
        run_case(&events, delayed_seq);
    }
}
