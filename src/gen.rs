//! Deterministic synthetic event generator (§10 of `docs/ARCHITECTURE.md`).
//!
//! Lives in the library (not `src/bin/obre.rs`) so `obre gen`, the benchmark
//! harness (`obre bench`, `benches/engine.rs`), and tests can all produce
//! identical synthetic workloads from one implementation rather than three.
//!
//! `SplitMix64` is implemented in-repo, not pulled from a crate, so its
//! output cannot change under us via a dependency upgrade — determinism
//! requires a fixed, explicitly-specified PRNG.

use crate::event::{Event, EventKind};
use crate::types::{OrderId, Price, Qty, Side};

/// Fixed, explicitly-specified PRNG (§10).
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform value in `[lo, hi)`. Panics if `hi <= lo`, which is a
    /// generator programming error, not bad external input.
    pub fn range_u64(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo)
    }

    pub fn range_i64(&mut self, lo: i64, hi: i64) -> i64 {
        lo + (self.next_u64() % (hi - lo) as u64) as i64
    }
}

/// Parameters for `generate`. Same `seed` + same params ⇒ byte-identical
/// output (§10) — there is no other source of randomness or of wall-clock
/// dependence anywhere in this module.
#[derive(Debug, Clone, Copy)]
pub struct GenParams {
    /// PRNG seed. Mandatory at the CLI layer — the generator has no other
    /// source of randomness.
    pub seed: u64,
    pub events: u64,
    /// First sequence number of the stream.
    pub start_seq: u64,
    /// Minimum price, in integer ticks.
    pub price_min: i64,
    /// Maximum price, in integer ticks (exclusive).
    pub price_max: i64,
    /// Maximum quantity per order (inclusive); minimum is always 1.
    pub qty_max: u64,
}

impl Default for GenParams {
    fn default() -> Self {
        GenParams {
            seed: 0,
            events: 1_000,
            start_seq: 1,
            price_min: 99_000,
            price_max: 101_000,
            qty_max: 1_000,
        }
    }
}

/// Minimal per-order state the generator needs to avoid referencing
/// nonexistent orders in `MODIFY`/`CANCEL`/`TRADE` — not an order book.
struct LiveOrder {
    id: OrderId,
    price: Price,
    qty: u64,
}

/// Generates a structurally valid, deterministically sequenced event stream.
/// Same `params` ⇒ byte-identical output (§10) once serialised.
pub fn generate(params: &GenParams) -> Vec<Event> {
    let mut rng = SplitMix64::new(params.seed);
    let mut live: Vec<LiveOrder> = Vec::new();
    let mut next_order_id: u64 = 1;
    let mut out = Vec::with_capacity(params.events as usize);

    for i in 0..params.events {
        let seq = params.start_seq + i;
        let ts = 1_700_000_000_000_000_000u64 + i * 100;

        // Weighted toward ADD so the live-order pool grows; MODIFY/CANCEL/
        // TRADE require an existing order, so we fall back to ADD when the
        // pool is empty.
        let roll = rng.range_u64(0, 100);
        let kind = if live.is_empty() || roll < 55 {
            add_event(&mut rng, params, &mut live, &mut next_order_id)
        } else if roll < 75 {
            modify_event(&mut rng, params, &mut live)
        } else if roll < 90 {
            cancel_event(&mut rng, &mut live)
        } else {
            trade_event(&mut rng, &mut live)
        };

        out.push(Event { seq, ts, kind });
    }
    out
}

fn add_event(
    rng: &mut SplitMix64,
    params: &GenParams,
    live: &mut Vec<LiveOrder>,
    next_order_id: &mut u64,
) -> EventKind {
    let id = OrderId(*next_order_id);
    *next_order_id += 1;
    let side = if rng.range_u64(0, 2) == 0 {
        Side::Bid
    } else {
        Side::Ask
    };
    let price = rng.range_i64(params.price_min, params.price_max);
    let qty = 1 + rng.range_u64(0, params.qty_max);
    live.push(LiveOrder {
        id,
        price: Price(price),
        qty,
    });
    EventKind::Add {
        order_id: id,
        side,
        price: Price(price),
        qty: Qty(qty),
    }
}

fn modify_event(rng: &mut SplitMix64, params: &GenParams, live: &mut [LiveOrder]) -> EventKind {
    let idx = rng.range_u64(0, live.len() as u64) as usize;
    let new_price = rng.range_i64(params.price_min, params.price_max);
    let new_qty = 1 + rng.range_u64(0, params.qty_max);
    let order = &mut live[idx];
    order.price = Price(new_price);
    order.qty = new_qty;
    EventKind::Modify {
        order_id: order.id,
        price: order.price,
        qty: Qty(order.qty),
    }
}

fn cancel_event(rng: &mut SplitMix64, live: &mut Vec<LiveOrder>) -> EventKind {
    let idx = rng.range_u64(0, live.len() as u64) as usize;
    let order = live.swap_remove(idx);
    EventKind::Cancel { order_id: order.id }
}

fn trade_event(rng: &mut SplitMix64, live: &mut Vec<LiveOrder>) -> EventKind {
    let idx = rng.range_u64(0, live.len() as u64) as usize;
    let full_fill = rng.range_u64(0, 2) == 0;
    if full_fill {
        let order = live.swap_remove(idx);
        EventKind::Trade {
            order_id: order.id,
            qty: Qty(order.qty),
        }
    } else {
        let order = &mut live[idx];
        let exec_qty = 1 + rng.range_u64(0, order.qty);
        order.qty -= exec_qty;
        let (id, qty) = (order.id, exec_qty);
        if order.qty == 0 {
            live.swap_remove(idx);
        }
        EventKind::Trade {
            order_id: id,
            qty: Qty(qty),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::EventReader;
    use crate::output::write_events;

    fn params(seed: u64, events: u64) -> GenParams {
        GenParams {
            seed,
            events,
            ..GenParams::default()
        }
    }

    #[test]
    fn same_seed_and_args_produce_byte_identical_output() {
        let events1 = generate(&params(42, 1_000));
        let events2 = generate(&params(42, 1_000));

        let mut buf1 = Vec::new();
        let mut buf2 = Vec::new();
        write_events(&mut buf1, &events1).unwrap();
        write_events(&mut buf2, &events2).unwrap();
        assert_eq!(buf1, buf2);
    }

    #[test]
    fn different_seeds_produce_different_output() {
        let events1 = generate(&params(1, 200));
        let events2 = generate(&params(2, 200));
        assert_ne!(events1, events2);
    }

    #[test]
    fn sequence_numbers_are_contiguous_from_start_seq() {
        let mut p = params(7, 500);
        p.start_seq = 1000;
        let events = generate(&p);
        for (i, ev) in events.iter().enumerate() {
            assert_eq!(ev.seq, 1000 + i as u64);
        }
    }

    #[test]
    fn generated_stream_parses_back_through_ingest() {
        let events = generate(&params(99, 300));
        let mut buf = Vec::new();
        write_events(&mut buf, &events).unwrap();
        let parsed: Vec<Event> = EventReader::new(buf.as_slice())
            .collect::<Result<_, _>>()
            .expect("generator output must be valid NDJSON");
        assert_eq!(parsed, events);
    }

    #[test]
    fn generated_events_only_reference_orders_added_earlier() {
        // Structural validity: CANCEL/MODIFY/TRADE never reference an
        // order_id before its ADD has appeared in the stream, and never
        // reference one after it has been fully removed.
        let events = generate(&params(123, 2_000));
        let mut live = std::collections::HashSet::new();
        for ev in &events {
            match &ev.kind {
                EventKind::Add { order_id, .. } => {
                    assert!(live.insert(*order_id), "duplicate order_id from ADD");
                }
                EventKind::Modify { order_id, .. } => {
                    assert!(live.contains(order_id), "MODIFY on unknown order");
                }
                EventKind::Cancel { order_id } => {
                    assert!(live.remove(order_id), "CANCEL on unknown order");
                }
                EventKind::Trade { order_id, .. } => {
                    assert!(live.contains(order_id), "TRADE on unknown order");
                }
            }
        }
    }

    #[test]
    fn generated_quantities_are_never_zero() {
        let events = generate(&params(55, 2_000));
        for ev in &events {
            match &ev.kind {
                EventKind::Add { qty, .. } | EventKind::Modify { qty, .. } => {
                    assert_ne!(qty.0, 0);
                }
                _ => {}
            }
        }
    }
}
