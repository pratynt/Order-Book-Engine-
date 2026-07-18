//! End-to-end scenario matrix (§14.1 of `docs/ARCHITECTURE.md`, Phase 6).
//!
//! These tests drive real NDJSON/snapshot files and inline fixture strings
//! through the actual ingest boundary (`order_book_engine::ingest`) and the
//! actual replay wiring (`order_book_engine::replay::replay_events`) — the
//! same code path `obre replay`/`obre verify` use. The goal is END-TO-END
//! WIRING verification: proving ingest+Engine+snapshot+canonical-output are
//! correctly composed. The underlying algorithms (sequence classification,
//! recovery reconciliation, metric formulas, book mutation) already have
//! exhaustive unit/property coverage in `src/engine.rs`, `src/book/mod.rs`,
//! `src/metrics.rs`, and `tests/recovery_property.rs` — this file
//! deliberately does not re-derive that coverage.

use order_book_engine::engine::Config;
use order_book_engine::ingest::{read_snapshot, EventReader};
use order_book_engine::replay::{replay_events, ReplayConfig, StateTag};
use order_book_engine::snapshot::Snapshot;
use std::fs::File;
use std::io::BufReader;

fn parse_events(ndjson: &str) -> Vec<order_book_engine::event::Event> {
    EventReader::new(ndjson.as_bytes())
        .collect::<Result<_, _>>()
        .expect("inline fixture must be valid ndjson")
}

fn read_events_file(path: &str) -> Vec<order_book_engine::event::Event> {
    let file = File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    EventReader::new(BufReader::new(file))
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{path} must parse cleanly: {e}"))
}

fn read_snapshot_file(path: &str) -> Snapshot {
    let file = File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    read_snapshot(BufReader::new(file)).unwrap_or_else(|e| panic!("{path} must parse cleanly: {e}"))
}

// ---- 1. normal contiguous stream ----------------------------------------

#[test]
fn normal_stream_replays_live_with_expected_stats() {
    let events = read_events_file("testdata/normal_stream.ndjson");
    let n = events.len() as u64;
    let result = replay_events(events, &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Live);
    assert_eq!(result.summary.events_read, n);
    assert_eq!(result.summary.stats.applied, n);
    assert!(result.summary.book.is_some());
}

// ---- 2. malformed NDJSON / malformed snapshot ----------------------------

#[test]
fn malformed_ndjson_fixture_is_reported_not_panicked() {
    let file = File::open("testdata/malformed.ndjson").unwrap();
    let results: Vec<_> = EventReader::new(BufReader::new(file)).collect();
    assert!(results[0].is_ok());
    assert!(results[1].is_err(), "line 2 is deliberately invalid JSON");
}

#[test]
fn malformed_snapshot_json_is_rejected_clearly() {
    let file = File::open("testdata/malformed_snapshot.json").unwrap();
    assert!(read_snapshot(BufReader::new(file)).is_err());
}

// ---- 3/4. duplicate + stale events ---------------------------------------

#[test]
fn duplicate_and_stale_events_are_dropped_book_unaffected() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":2,\"side\":\"B\",\"price\":200,\"qty\":20}
{\"seq\":2,\"ts\":0,\"type\":\"ADD\",\"order_id\":3,\"side\":\"S\",\"price\":150,\"qty\":5}
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":4,\"side\":\"B\",\"price\":300,\"qty\":1}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Live);
    assert_eq!(result.summary.stats.stale_or_duplicate, 2);
    assert_eq!(result.summary.stats.applied, 2);
    assert_eq!(result.summary.book.unwrap().resting_order_count, 2);
}

// ---- 5. gap by one (single missing sequence) -----------------------------

#[test]
fn sequence_gap_fixture_enters_recovering_without_snapshot() {
    let events = read_events_file("testdata/sequence_gap.ndjson");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            ..Config::default()
        },
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Recovering);
    assert_eq!(result.summary.since_seq, Some(1049));
    assert_eq!(
        result.summary.stats.applied, 2,
        "1047 and 1048 applied before the gap"
    );
    assert!(
        result.summary.book.is_none(),
        "untrusted book must not leak through"
    );
}

// ---- 6. large forward gap ------------------------------------------------

#[test]
fn large_forward_gap_enters_recovering() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}
{\"seq\":10000,\"ts\":0,\"type\":\"ADD\",\"order_id\":2,\"side\":\"B\",\"price\":200,\"qty\":5}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Recovering);
    assert_eq!(result.summary.since_seq, Some(2));
}

// ---- 7/8/9. the 1047/1048 interview scenario, both recovery branches -----

#[test]
fn scenario_1047_1048_no_snapshot_never_applies_1048_book_untrusted() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            ..Config::default()
        },
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Recovering);
    assert_eq!(result.summary.since_seq, Some(1047));
    assert_eq!(
        result.summary.stats.applied, 0,
        "1048 must never be applied across the gap"
    );
    assert!(result.summary.book.is_none());
}

/// Branch A: an authoritative snapshot through 1047 lets buffered 1048
/// replay exactly once and the engine returns to `Live`.
#[test]
fn scenario_1047_1048_branch_a_snapshot_through_1047_returns_live() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let snapshot = read_snapshot_file("testdata/snapshot_1047.json");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            ..Config::default()
        },
        snapshot: Some(snapshot),
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Live);
    assert!(result.summary.snapshot_applied);
    assert_eq!(
        result.summary.stats.applied, 1,
        "buffered 1048 replayed exactly once"
    );
    assert_eq!(result.summary.book.unwrap().resting_order_count, 2);
}

/// Branch B: a snapshot only through 1046 does not cover the gap — 1047 is
/// still missing, so the engine must remain `Recovering` and 1048 must
/// still not be trusted/applied.
#[test]
fn scenario_1047_1048_branch_b_snapshot_only_through_1046_remains_recovering() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let snapshot = read_snapshot_file("testdata/snapshot_1046.json");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            ..Config::default()
        },
        snapshot: Some(snapshot),
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Recovering);
    assert!(
        result.summary.snapshot_applied,
        "the insufficient snapshot was tried"
    );
    assert_eq!(
        result.summary.stats.applied, 0,
        "1048 must still not be applied"
    );
    assert!(result.summary.book.is_none());
}

// ---- 10. snapshot ahead of every buffered event --------------------------

#[test]
fn snapshot_ahead_of_buffered_events_discards_them_and_recovers_trivially() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            ..Config::default()
        },
        snapshot: Some(Snapshot {
            last_applied_seq: 2000,
            orders: vec![],
        }),
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Live);
    assert_eq!(
        result.summary.stats.applied, 0,
        "buffered 1048 is obsolete relative to a snapshot already past it — discarded, not applied"
    );
    assert_eq!(result.summary.expected_seq, 2001);
}

// ---- 11. recovery attempt exhaustion -------------------------------------

#[test]
fn recovery_attempt_exhaustion_halts() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            max_recovery_attempts: 0,
            ..Config::default()
        },
        snapshot: Some(Snapshot {
            last_applied_seq: 100, // far stale: cannot help
            orders: vec![],
        }),
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Halted);
    assert_eq!(
        result.summary.halt_reason.as_deref(),
        Some("GapUnrecoverable")
    );
}

// ---- 12. buffer overflow --------------------------------------------------

#[test]
fn buffer_overflow_on_gap_opening_event_halts() {
    let events = read_events_file("testdata/gap_1047_1048.ndjson");
    let cfg = ReplayConfig {
        engine: Config {
            start_seq: 1047,
            max_buffer: 0,
            ..Config::default()
        },
        ..ReplayConfig::default()
    };
    let result = replay_events(events, &cfg);
    assert_eq!(result.summary.state, StateTag::Halted);
    assert_eq!(
        result.summary.halt_reason.as_deref(),
        Some("BufferOverflow")
    );
}

// ---- 13/14. unknown CANCEL, strict vs lenient ----------------------------

#[test]
fn unknown_cancel_halts_strict_and_is_rejected_lenient() {
    let ndjson = "{\"seq\":1,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":999}\n";

    let strict = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(strict.summary.state, StateTag::Halted);
    assert_eq!(
        strict.summary.halt_reason.as_deref(),
        Some("UnknownOrder(OrderId(999))")
    );

    let lenient_cfg = ReplayConfig {
        engine: Config {
            strict: false,
            ..Config::default()
        },
        ..ReplayConfig::default()
    };
    let lenient = replay_events(parse_events(ndjson), &lenient_cfg);
    assert_eq!(lenient.summary.state, StateTag::Live);
    assert_eq!(lenient.summary.stats.rejected, 1);
}

// ---- 15. duplicate order id, strict ---------------------------------------

#[test]
fn duplicate_order_id_halts_strict() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}
{\"seq\":2,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":200,\"qty\":5}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Halted);
    assert_eq!(
        result.summary.halt_reason.as_deref(),
        Some("DuplicateOrderId(OrderId(1))")
    );
}

// ---- 16. TRADE overfill, strict --------------------------------------------

#[test]
fn overfill_trade_halts_strict() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}
{\"seq\":2,\"ts\":0,\"type\":\"TRADE\",\"order_id\":1,\"qty\":11}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Halted);
    assert_eq!(result.summary.halt_reason.as_deref(), Some("Overfill"));
}

// ---- 17/18. partial and full TRADE ----------------------------------------

#[test]
fn partial_and_full_trade_update_book_correctly() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}
{\"seq\":2,\"ts\":0,\"type\":\"ADD\",\"order_id\":2,\"side\":\"B\",\"price\":100,\"qty\":20}
{\"seq\":3,\"ts\":0,\"type\":\"TRADE\",\"order_id\":1,\"qty\":4}
{\"seq\":4,\"ts\":0,\"type\":\"TRADE\",\"order_id\":2,\"qty\":20}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Live);
    let book = result.summary.book.unwrap();
    assert_eq!(book.bids.len(), 1, "order 2 fully filled and removed");
    assert_eq!(book.bids[0].qty, 6, "order 1 partially filled 10 -> 6");
    assert_eq!(book.bids[0].order_count, 1);
}

// ---- 19/20. locked and crossed book, flagged not repaired -----------------

#[test]
fn locked_and_crossed_book_are_flagged_never_repaired() {
    let ndjson = "\
{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":110,\"qty\":10}
{\"seq\":2,\"ts\":0,\"type\":\"ADD\",\"order_id\":2,\"side\":\"S\",\"price\":100,\"qty\":10}
{\"seq\":3,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":1}
{\"seq\":4,\"ts\":0,\"type\":\"ADD\",\"order_id\":3,\"side\":\"B\",\"price\":100,\"qty\":5}
";
    let result = replay_events(parse_events(ndjson), &ReplayConfig::default());
    assert_eq!(result.summary.state, StateTag::Live);
    assert_eq!(
        result.summary.stats.crossed, 1,
        "bid 110 > ask 100 after event 2"
    );
    assert_eq!(
        result.summary.stats.locked, 1,
        "bid 100 == ask 100 after event 4"
    );
    let book = result.summary.book.unwrap();
    assert_eq!(
        book.bids[0].price, 100,
        "crossed/locked book is never auto-repaired"
    );
    assert_eq!(book.asks[0].price, 100);
}

// ---- 21. empty side --------------------------------------------------------

#[test]
fn empty_side_reports_null_metrics_no_panic() {
    let ndjson = "{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}\n";
    let cfg = ReplayConfig {
        metrics: true,
        ..ReplayConfig::default()
    };
    let result = replay_events(parse_events(ndjson), &cfg);
    assert_eq!(result.summary.state, StateTag::Live);
    let metrics = result.summary.metrics.unwrap();
    assert_eq!(metrics.spread, None);
    assert_eq!(metrics.best_ask, None);
    assert!(result.summary.book.unwrap().asks.is_empty());
}
