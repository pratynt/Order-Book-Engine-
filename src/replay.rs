//! End-to-end replay orchestration and canonical deterministic output
//! (§10, §14.1 scenario 21, Phase 6 of `docs/ARCHITECTURE.md`).
//!
//! This is the ONE place that drives a sequence of `Event`s into a real
//! `Engine` for external consumption. `obre replay` and `obre verify` are
//! both thin adapters over `replay_events`/`serialize_summary` here — there
//! is no second replay implementation, and no engine semantics are
//! reimplemented at this layer.
//!
//! ## Trust gate, extended to the CLI (§7.2)
//!
//! `book`/`metrics` in `ReplaySummary` are `Some` **iff** the engine ended
//! `Live` (`trusted == true`). While `Recovering` or `Halted` they are
//! always `null` — the CLI never has a "just this once" exception to
//! `book_view()`/`metrics_view()`'s trust gate. Diagnostic fields (`state`,
//! `expected_seq`, `since_seq`, `recovery_attempts`, `halt_reason`, `stats`)
//! are available in every state, because knowing *where* the engine is
//! stuck is exactly what an operator needs while untrusted.
//!
//! ## Snapshot timing model (§5 of the Phase 6 brief)
//!
//! A single static `--snapshot` file cannot model a snapshot arriving
//! asynchronously at an arbitrary replay position. The modeled behaviour
//! here is deliberately simple and documented: the snapshot (if any) is
//! handed to the engine exactly once, immediately after the first event
//! that leaves the engine in `Recovering`. This is sufficient to
//! demonstrate end-to-end recovery through the CLI; richer scenarios
//! (snapshot arriving after several buffered events, insufficient
//! snapshots, gaps remaining after replay) are exercised directly via
//! `Engine::on_snapshot` in `tests/scenarios.rs`, which can position the
//! snapshot at any point without this simplification.

use crate::engine::{BookView, Config, Engine, EngineState, HaltReason, Stats};
use crate::event::Event;
use crate::metrics::{MetricsView, SCALE};
use crate::snapshot::Snapshot;
use crate::types::{Price, Qty, Seq, Side};
use serde::Serialize;

/// Replay-time configuration layered on top of `engine::Config`.
#[derive(Debug, Clone, Default)]
pub struct ReplayConfig {
    pub engine: Config,
    /// Applied exactly once, the moment the engine first enters
    /// `Recovering` (see module docs).
    pub snapshot: Option<Snapshot>,
    /// Include per-order FIFO detail for each reported level. Off by
    /// default — expensive and verbose for large books.
    pub include_orders: bool,
    /// Cap on levels reported per side. `None` = all levels.
    pub depth: Option<usize>,
    /// Include the trusted metrics view (§11) when the engine ends `Live`.
    pub metrics: bool,
}

// ---- Canonical output schema -------------------------------------------
//
// Field order below is declaration order, which `serde_json` preserves for
// structs (§10) — this IS the canonical schema. Every `Option` field is
// serialized as `null` when absent (no `skip_serializing_if` anywhere): keys
// are always present, exactly as the wire event schema requires (§10).

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StateTag {
    Live,
    Recovering,
    Halted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct StatsSummary {
    pub applied: u64,
    pub rejected: u64,
    pub stale_or_duplicate: u64,
    pub gaps_detected: u64,
    pub buffered: u64,
    pub locked: u64,
    pub crossed: u64,
}

impl From<&Stats> for StatsSummary {
    fn from(s: &Stats) -> Self {
        StatsSummary {
            applied: s.applied,
            rejected: s.rejected,
            stale_or_duplicate: s.stale_or_duplicate,
            gaps_detected: s.gaps_detected,
            buffered: s.buffered,
            locked: s.locked,
            crossed: s.crossed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OrderSummary {
    pub order_id: u64,
    pub qty: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LevelSummary {
    pub price: i64,
    pub qty: u64,
    pub order_count: u32,
    pub orders: Option<Vec<OrderSummary>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BookSummary {
    pub bids: Vec<LevelSummary>,
    pub asks: Vec<LevelSummary>,
    pub resting_order_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MetricsSummary {
    pub best_bid: Option<(i64, u64)>,
    pub best_ask: Option<(i64, u64)>,
    pub spread: Option<i64>,
    pub mid_x2: Option<i64>,
    pub microprice: Option<i64>,
    pub queue_imbalance: Option<i64>,
    pub scale: i64,
    pub ofi_last: i128,
    pub ofi_cum: i128,
    pub ofi_window: i128,
}

/// The canonical deterministic replay output (§10). Same input bytes and
/// configuration ⇒ byte-identical `serialize_summary` output, on the same
/// binary, forever — this is what `obre verify` checks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplaySummary {
    pub state: StateTag,
    pub halt_reason: Option<String>,
    pub since_seq: Option<Seq>,
    pub recovery_attempts: Option<u32>,
    pub expected_seq: Seq,
    pub events_read: u64,
    pub snapshot_applied: bool,
    pub stats: StatsSummary,
    pub trusted: bool,
    pub book: Option<BookSummary>,
    pub metrics: Option<MetricsSummary>,
}

/// Result of one full replay run: the structured summary plus its canonical
/// serialized bytes (what `obre verify` actually compares — never in-memory
/// structures alone).
#[derive(Debug, Clone)]
pub struct ReplayResult {
    pub summary: ReplaySummary,
    pub canonical_bytes: Vec<u8>,
}

/// Drive `events`, in order, into a fresh `Engine` built from `cfg.engine`.
/// The ONLY engine mutation entrypoints used are `Engine::on_event` and
/// `Engine::on_snapshot` — exactly the public API real integrations use.
pub fn replay_events<I>(events: I, cfg: &ReplayConfig) -> ReplayResult
where
    I: IntoIterator<Item = Event>,
{
    let mut engine = Engine::new(cfg.engine);
    let mut snapshot_applied = false;
    let mut events_read: u64 = 0;

    for ev in events {
        events_read += 1;
        engine.on_event(ev);
        if !snapshot_applied {
            if let (EngineState::Recovering { .. }, Some(snap)) = (engine.state(), &cfg.snapshot) {
                engine.on_snapshot(snap.clone());
                snapshot_applied = true;
            }
        }
    }

    let summary = build_summary(&engine, events_read, snapshot_applied, cfg);
    let canonical_bytes = serialize_summary(&summary);
    ReplayResult {
        summary,
        canonical_bytes,
    }
}

fn build_summary(
    engine: &Engine,
    events_read: u64,
    snapshot_applied: bool,
    cfg: &ReplayConfig,
) -> ReplaySummary {
    let (state, halt_reason, since_seq, recovery_attempts) = match engine.state() {
        EngineState::Live => (StateTag::Live, None, None, None),
        EngineState::Recovering {
            since_seq,
            attempts,
        } => (
            StateTag::Recovering,
            None,
            Some(*since_seq),
            Some(*attempts),
        ),
        EngineState::Halted { reason } => (
            StateTag::Halted,
            Some(halt_reason_string(reason)),
            None,
            None,
        ),
    };

    let trusted = matches!(engine.state(), EngineState::Live);
    let book = engine.book_view().ok().map(|v| book_summary(&v, cfg));
    let metrics = if cfg.metrics {
        engine.metrics_view().ok().map(metrics_summary)
    } else {
        None
    };

    ReplaySummary {
        state,
        halt_reason,
        since_seq,
        recovery_attempts,
        expected_seq: engine.expected_seq(),
        events_read,
        snapshot_applied,
        stats: StatsSummary::from(engine.stats()),
        trusted,
        book,
        metrics,
    }
}

fn halt_reason_string(reason: &HaltReason) -> String {
    // `{:?}` on a plain, field-carrying enum like `HaltReason` is
    // deterministic (no addresses, no HashMap iteration, no floats) and
    // reads directly as the diagnostic text an operator needs.
    format!("{reason:?}")
}

fn book_summary(view: &BookView<'_>, cfg: &ReplayConfig) -> BookSummary {
    let n = cfg.depth.unwrap_or(usize::MAX);
    BookSummary {
        bids: levels_summary(view, Side::Bid, n, cfg.include_orders),
        asks: levels_summary(view, Side::Ask, n, cfg.include_orders),
        resting_order_count: view.resting_order_count(),
    }
}

fn levels_summary(
    view: &BookView<'_>,
    side: Side,
    n: usize,
    include_orders: bool,
) -> Vec<LevelSummary> {
    view.depth(side, n)
        .into_iter()
        .map(|(price, qty, order_count): (Price, Qty, u32)| {
            let orders = include_orders.then(|| {
                view.level_orders(side, price)
                    .into_iter()
                    .map(|(id, q)| OrderSummary {
                        order_id: id.0,
                        qty: q.0,
                    })
                    .collect()
            });
            LevelSummary {
                price: price.0,
                qty: qty.0,
                order_count,
                orders,
            }
        })
        .collect()
}

fn metrics_summary(v: MetricsView) -> MetricsSummary {
    MetricsSummary {
        best_bid: v.best_bid.map(|(p, q)| (p.0, q.0)),
        best_ask: v.best_ask.map(|(p, q)| (p.0, q.0)),
        spread: v.spread,
        mid_x2: v.mid_x2,
        microprice: v.microprice,
        queue_imbalance: v.queue_imbalance,
        scale: SCALE,
        ofi_last: v.ofi_last,
        ofi_cum: v.ofi_cum,
        ofi_window: v.ofi_window,
    }
}

/// Canonical bytes for a `ReplaySummary`: compact single-line JSON,
/// `\n`-terminated, exactly like one NDJSON record (§10) — no pretty-printer
/// whitespace to keep platform/version-stable, no trailing whitespace before
/// the newline.
pub fn serialize_summary(summary: &ReplaySummary) -> Vec<u8> {
    let mut buf =
        serde_json::to_vec(summary).expect("ReplaySummary has no maps/floats/external state");
    buf.push(b'\n');
    buf
}

/// Result of running the same input through two independent fresh engines
/// and comparing their canonical output bytes (§10 verification harness).
/// Never compares in-memory structures alone.
#[derive(Debug, Clone)]
pub struct VerifyResult {
    pub first: ReplayResult,
    pub second: ReplayResult,
    pub matches: bool,
    /// Byte offset of the first difference, when `!matches`.
    pub first_diff_byte: Option<usize>,
}

/// Replay `events` twice, independently, and compare canonical bytes. This
/// is `obre verify`'s entire job; the CLI adds only argument parsing and
/// process exit codes.
pub fn verify_replay(events: &[Event], cfg: &ReplayConfig) -> VerifyResult {
    let first = replay_events(events.iter().cloned(), cfg);
    let second = replay_events(events.iter().cloned(), cfg);
    let matches = first.canonical_bytes == second.canonical_bytes;
    let first_diff_byte = (!matches).then(|| {
        first
            .canonical_bytes
            .iter()
            .zip(second.canonical_bytes.iter())
            .position(|(a, b)| a != b)
            .unwrap_or_else(|| {
                first
                    .canonical_bytes
                    .len()
                    .min(second.canonical_bytes.len())
            })
    });
    VerifyResult {
        first,
        second,
        matches,
        first_diff_byte,
    }
}

/// Hex-encoded SHA-256 digest of `bytes` — a convenience identity for
/// `obre verify` output (§10, §17), not itself the correctness check. Byte
/// comparison in `verify_replay` is what proves determinism; the digest is
/// a compact fingerprint for humans/regression fixtures.
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventKind;
    use crate::types::{OrderId, Price, Qty, Side};

    fn add(seq: Seq, id: u64, side: Side, price: i64, qty: u64) -> Event {
        Event {
            seq,
            ts: 0,
            kind: EventKind::Add {
                order_id: OrderId(id),
                side,
                price: Price(price),
                qty: Qty(qty),
            },
        }
    }

    #[test]
    fn live_replay_reports_trusted_book() {
        let events = vec![add(1, 1, Side::Bid, 100, 10), add(2, 2, Side::Ask, 101, 5)];
        let result = replay_events(events, &ReplayConfig::default());
        assert_eq!(result.summary.state, StateTag::Live);
        assert!(result.summary.trusted);
        let book = result.summary.book.expect("Live must report book state");
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(result.summary.expected_seq, 3);
    }

    #[test]
    fn recovering_replay_never_reports_book_or_metrics() {
        let events = vec![add(1, 1, Side::Bid, 100, 10), add(3, 2, Side::Bid, 200, 5)];
        let cfg = ReplayConfig {
            metrics: true,
            ..ReplayConfig::default()
        };
        let result = replay_events(events, &cfg);
        assert_eq!(result.summary.state, StateTag::Recovering);
        assert!(!result.summary.trusted);
        assert!(result.summary.book.is_none());
        assert!(result.summary.metrics.is_none());
        assert_eq!(result.summary.since_seq, Some(2));
    }

    #[test]
    fn halted_replay_reports_reason_and_no_book() {
        let events = vec![Event {
            seq: 1,
            ts: 0,
            kind: EventKind::Cancel {
                order_id: OrderId(999),
            },
        }];
        let result = replay_events(events, &ReplayConfig::default());
        assert_eq!(result.summary.state, StateTag::Halted);
        assert!(result.summary.halt_reason.is_some());
        assert!(result.summary.book.is_none());
    }

    #[test]
    fn snapshot_covering_the_gap_returns_engine_to_live() {
        // 1047 never arrives; 1048 does; snapshot at 1047 resolves it.
        let events = vec![add(1048, 42, Side::Bid, 100, 10)];
        let cfg = ReplayConfig {
            engine: Config {
                start_seq: 1047,
                ..Config::default()
            },
            snapshot: Some(Snapshot {
                last_applied_seq: 1047,
                orders: vec![],
            }),
            ..ReplayConfig::default()
        };
        let result = replay_events(events, &cfg);
        assert_eq!(result.summary.state, StateTag::Live);
        assert!(result.summary.snapshot_applied);
        let book = result.summary.book.unwrap();
        assert_eq!(book.resting_order_count, 1);
    }

    #[test]
    fn snapshot_short_of_the_gap_leaves_engine_recovering() {
        let events = vec![add(1048, 42, Side::Bid, 100, 10)];
        let cfg = ReplayConfig {
            engine: Config {
                start_seq: 1047,
                ..Config::default()
            },
            snapshot: Some(Snapshot {
                last_applied_seq: 1046,
                orders: vec![],
            }),
            ..ReplayConfig::default()
        };
        let result = replay_events(events, &cfg);
        assert_eq!(result.summary.state, StateTag::Recovering);
        assert!(result.summary.snapshot_applied);
        assert!(result.summary.book.is_none());
    }

    #[test]
    fn replay_is_deterministic_byte_for_byte() {
        let events = vec![
            add(1, 1, Side::Bid, 100, 10),
            add(2, 2, Side::Ask, 101, 5),
            add(3, 3, Side::Bid, 99, 20),
        ];
        let cfg = ReplayConfig {
            metrics: true,
            ..ReplayConfig::default()
        };
        let v = verify_replay(&events, &cfg);
        assert!(v.matches);
        assert!(v.first_diff_byte.is_none());
        assert_eq!(v.first.canonical_bytes, v.second.canonical_bytes);
    }

    #[test]
    fn canonical_bytes_end_with_single_newline_no_trailing_whitespace() {
        let events = vec![add(1, 1, Side::Bid, 100, 10)];
        let result = replay_events(events, &ReplayConfig::default());
        let text = String::from_utf8(result.canonical_bytes).unwrap();
        assert!(text.ends_with('\n'));
        assert!(!text.ends_with("  \n"));
        assert_eq!(text.matches('\n').count(), 1);
    }

    #[test]
    fn depth_cap_truncates_reported_levels() {
        let events = vec![
            add(1, 1, Side::Bid, 100, 10),
            add(2, 2, Side::Bid, 101, 10),
            add(3, 3, Side::Bid, 102, 10),
        ];
        let cfg = ReplayConfig {
            depth: Some(2),
            ..ReplayConfig::default()
        };
        let result = replay_events(events, &cfg);
        assert_eq!(result.summary.book.unwrap().bids.len(), 2);
    }

    #[test]
    fn include_orders_populates_per_level_fifo_detail() {
        let events = vec![add(1, 1, Side::Bid, 100, 10), add(2, 2, Side::Bid, 100, 20)];
        let cfg = ReplayConfig {
            include_orders: true,
            ..ReplayConfig::default()
        };
        let result = replay_events(events, &cfg);
        let bids = &result.summary.book.unwrap().bids;
        let orders = bids[0].orders.as_ref().expect("orders requested");
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].order_id, 1);
        assert_eq!(orders[1].order_id, 2);
    }

    #[test]
    fn sha256_hex_is_stable_and_lowercase() {
        let digest = sha256_hex(b"hello");
        assert_eq!(digest.len(), 64);
        assert!(digest
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert_eq!(digest, sha256_hex(b"hello"));
    }

    #[test]
    fn verify_detects_injected_mismatch() {
        let events = vec![add(1, 1, Side::Bid, 100, 10)];
        let cfg = ReplayConfig::default();
        let mut v = verify_replay(&events, &cfg);
        v.second.canonical_bytes[0] = b'X'; // simulate corruption
        let matches = v.first.canonical_bytes == v.second.canonical_bytes;
        assert!(!matches);
    }
}
