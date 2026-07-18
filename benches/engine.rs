//! Criterion micro-benchmarks (§13 of `docs/ARCHITECTURE.md`).
//!
//! Complements `obre bench` (which measures sustained throughput and p50/p99
//! latency over a large pre-generated workload via a dedicated harness —
//! criterion's own statistics are the wrong tool for per-event tail latency,
//! see §13/§14 of the Phase 6 brief). These benches are for two narrower,
//! statistically-sound questions criterion is well suited to:
//!
//! 1. `engine_on_event_mixed_workload` — steady-state cost of
//!    `Engine::on_event` over a representative mixed ADD/MODIFY/CANCEL/TRADE
//!    stream.
//! 2. `metrics_on_delta_depth_independence` — empirical cross-check that
//!    `Metrics::on_delta` cost does not grow with book depth (moved here
//!    from a wall-clock assertion formerly in `src/metrics.rs`'s
//!    correctness suite, per the Phase 6 audit: benchmark measurements
//!    belong in `benches/`, not asserted with a timing threshold in `cargo
//!    test`).

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use order_book_engine::book::OrderBook;
use order_book_engine::engine::{Config, Engine};
use order_book_engine::event::{Event, EventKind};
use order_book_engine::gen::{generate, GenParams};
use order_book_engine::metrics::Metrics;
use order_book_engine::types::{OrderId, Price, Qty, Side};

fn bench_engine_throughput(c: &mut Criterion) {
    let events: Vec<Event> = generate(&GenParams {
        seed: 7,
        events: 20_000,
        ..GenParams::default()
    });

    c.bench_function("engine_on_event_mixed_workload", |b| {
        b.iter(|| {
            let mut engine = Engine::new(Config::default());
            for ev in events.iter().cloned() {
                black_box(engine.on_event(black_box(ev)));
            }
            black_box(engine.stats().applied)
        });
    });
}

/// Builds a one-sided book `depth` levels deep plus one order on the empty
/// side, and returns the `BookDelta` from that last ADD — the same shape of
/// delta `Metrics::on_delta` receives from the live path.
fn book_at_depth(depth: usize) -> (OrderBook, order_book_engine::book::BookDelta) {
    let mut book = OrderBook::new();
    for p in 0..depth {
        book.apply(&EventKind::Add {
            order_id: OrderId((p + 1) as u64),
            side: Side::Bid,
            price: Price(1_000 + p as i64),
            qty: Qty(1),
        })
        .expect("synthetic workload is valid by construction");
    }
    let delta = book
        .apply(&EventKind::Add {
            order_id: OrderId((depth + 1) as u64),
            side: Side::Ask,
            price: Price(5_000),
            qty: Qty(1),
        })
        .expect("synthetic workload is valid by construction");
    (book, delta)
}

fn bench_metrics_on_delta_depth_independence(c: &mut Criterion) {
    let mut group = c.benchmark_group("metrics_on_delta_depth_independence");
    for depth in [10usize, 5_000] {
        let (book, delta) = book_at_depth(depth);
        group.bench_with_input(BenchmarkId::from_parameter(depth), &depth, |b, _| {
            let mut m = Metrics::new();
            b.iter(|| {
                m.on_delta(black_box(&delta), black_box(&book));
            });
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_engine_throughput,
    bench_metrics_on_delta_depth_independence
);
criterion_main!(benches);
