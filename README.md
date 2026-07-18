# Order Book Reconstruction Engine

A deterministic L3 (per-order) limit order book reconstruction engine in Rust. It consumes a raw
market event stream and maintains exact book state at every valid sequence point — and, when the
stream's continuity breaks, it says so instead of guessing. A book whose correctness cannot be
proven is never presented as valid.

Full design rationale, invariants, and ADRs live in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md). This README is the entry point.

## Overview

The engine ingests `ADD` / `MODIFY` / `CANCEL` / `TRADE` events carrying strictly-increasing
sequence numbers, and incrementally maintains the full order book: every resting order, its
price level, and its FIFO queue position. Real feeds duplicate, delay, and drop events, so the
engine also classifies every arrival against its expected sequence, detects gaps the moment they
appear, marks itself untrusted rather than drifting, reconciles against an authoritative
snapshot, and returns to a trusted state only after proving sequence continuity. The same input
always produces byte-identical output.

## Key Features

- **Incremental L3 reconstruction** — per-order granularity with true FIFO queue priority,
  including exchange-style priority rules (a size reduction keeps its place in the queue; a size
  increase or price change goes to the back).
- **Explicit sequence correctness** — duplicates and stale events are dropped and counted;
  out-of-order events are never applied speculatively.
- **A structural trust boundary** — `book_view()` and `metrics_view()` return `Err` unless the
  engine is `Live`. There is no code path, CLI included, that reads state around this gate.
- **Snapshot reconciliation** — buffered incrementals are pruned against the snapshot boundary
  and replayed contiguously; any remaining hole keeps the engine in recovery.
- **Deterministic replay** — no floats, no wall-clock reads, no RNG, and no hash-order iteration
  anywhere observable. Verified by byte comparison, not by assertion.
- **Incremental metrics** — spread, mid, microprice, queue imbalance, top-N depth, and
  Cont–Kukanov–Stoikov order flow imbalance, all driven off a per-event delta rather than a book
  scan.
- **Property and model-oracle testing** — 244 tests, including a naive reference book run
  against the optimized one on randomized streams.

## Architecture

```
NDJSON ─▶ ingest ─▶ Event ─▶ Engine ─┬─▶ SequenceTracker      (gap / duplicate classification)
                                     ├─▶ RecoveryCoordinator  (buffer + snapshot reconciliation)
                                     ├─▶ OrderBook            (sequence-agnostic)
                                     └─▶ Metrics              (incremental, from BookDelta)
                                                 │
                                        trust gate ──▶ canonical output
```

`Engine` is the only module that composes sequence state with book state. `OrderBook` knows
nothing about sequence numbers; `SequenceTracker` and `RecoveryCoordinator` know nothing about
price levels. That separation is what makes the correctness core testable without any I/O.

| Structure | Role | Complexity |
|---|---|---|
| Slab arena (`Vec<OrderSlot>` + free list) | Order storage by reused `u32` index; no per-order heap allocation | O(1) alloc/free |
| Intrusive FIFO per price level | `prev`/`next` are slab indices, so cancelling *any* order is a pointer fix, not a scan | O(1) append/unlink |
| `BTreeMap<Price, PriceLevel>` per side | Ordered price levels; ordering needed for depth and determinism anyway | O(log L) insert/remove |
| Cached best bid/ask | Recomputed only when the touched level *was* the best and just emptied | O(1) read |
| `HashMap<OrderId, SlotIdx>` | Direct order lookup from the wire ID. Never iterated — hash order must not leak into output | O(1) avg |

`L` = distinct price levels on one side.

## The Sequence-Gap Problem

**Expected sequence is 1047. Event 1048 arrives. 1047 never does.**

The engine does not apply 1048. It transitions `Live → Recovering`, marks the book untrusted
from that instant, and buffers 1048 and everything after it pending a snapshot. It returns to
`Live` only once a snapshot plus contiguous buffered replay proves every sequence is accounted
for.

Applying 1048 anyway is the tempting failure. If 1047 was `CANCEL order 7001` and 1048 is an
unrelated `ADD`, applying 1048 *succeeds cleanly* — no error is ever raised — and the book
carries a phantom order forever, silently corrupting every metric derived from it. Refusing to
guess across a gap is the only policy that cannot produce an undetectable corruption.

Both recovery outcomes are runnable:

```bash
# Snapshot proves state through 1047 → 1048 replays → back to Live (exit 0)
obre replay testdata/gap_1047_1048.ndjson --start-seq 1047 --snapshot testdata/snapshot_1047.json

# Snapshot only proves through 1046 → 1047 still missing → stays Recovering, book withheld (exit 1)
obre replay testdata/gap_1047_1048.ndjson --start-seq 1047 --snapshot testdata/snapshot_1046.json
```

## Performance

Benchmark results on a synthetic workload — not a claim about production throughput. `obre bench`
pre-parses the entire stream before starting any timer, discards a 10% untimed warmup, and reports
an empty-loop timer baseline so a reader can judge how much of a small latency figure is the clock.

| | |
|---|---|
| Machine | Apple M4, macOS arm64 |
| Toolchain | rustc 1.97.1, `--release` (`lto=fat`, `codegen-units=1`) |
| Workload | `obre gen --seed 7 --events 500000` |

| Measurement | Result |
|---|---|
| Timer baseline (back-to-back `Instant::now()`) | 41 ns |
| Throughput — engine (book + sequence + metrics + stats) | ~3.0M events/sec (median of 5 runs; 2.8–3.15M observed) |
| Throughput — book only (`OrderBook::apply`) | ~3.6M events/sec |
| Per-event latency — engine | p50 250 ns, p99 ~1.1 µs |
| Memory per resting order (`--features memprof`, 175,942 orders) | 86 bytes live, 116 bytes peak |

Throughput and tail latency vary meaningfully run to run on a laptop under normal load; the
ranges above are what actually reproduced across repeated runs. p99.9 was too noisy (2.8–9.8 µs)
to quote as a single figure. Memory figures are deterministic and reproduce exactly.

## Correctness

- **Model-oracle property test** — a deliberately naive `Vec`-scan reference book is driven by
  the same randomized event stream as the real book; every observable state must match after
  every event (512 generated cases). This is the highest-value test in the suite: it catches
  incremental-maintenance bugs the optimized book cannot detect in itself.
- **Recovery equivalence property test** — for a random stream with an injected gap,
  snapshot-reconciled recovery must reconstruct exactly the same book as a clean replay.
- **Deterministic replay** — `obre verify` replays a stream through two independent engines and
  compares canonical bytes plus a SHA-256 digest; run across every fixture in `testdata/`.
- **Adversarial scenarios** — duplicate and stale events, permanent gaps, gaps during recovery,
  stale snapshots, buffer overflow, recovery exhaustion, overfilled trades, unknown-order
  cancels, crossed and locked books, and malformed input.

244 tests pass under `cargo test`, with `cargo clippy --all-targets --all-features -D warnings`
and `cargo fmt --check` clean.

## Quick Start

```bash
cargo build --release
cargo test

obre gen --seed 42 --events 10000 --output stream.ndjson   # deterministic synthetic stream
obre replay stream.ndjson --metrics                        # replay through the real engine
obre verify stream.ndjson                                  # prove byte-identical replay
obre bench stream.ndjson                                   # throughput / latency / memory
```

Exit codes: `0` = `Live` (or verify matched), `1` = `Recovering` (unresolved gap, book withheld),
`2` = `Halted`, `3` = usage or input error.

## Scope

Single instrument, single sequence space, single-threaded core. No live venue connectivity — replay
is file-based by design, since a network adapter is a transport concern that does not change engine
semantics. No matching engine: this reconstructs a book, it does not match orders. L3 snapshots are
required; L2 aggregated snapshots are rejected rather than silently degraded, because queue priority
for pre-snapshot orders is not recoverable from aggregated data. Benchmarks use synthetic streams,
not a real venue capture.

For the state machine, reconciliation algorithm, metric formulas, invariants, and design decisions,
see [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).
