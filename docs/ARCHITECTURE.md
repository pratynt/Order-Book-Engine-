# Order Book Reconstruction Engine — Architecture

**Status:** canonical source of truth. Any future session implements from this document.
**Last updated:** 2026-07-18

---

## 1. Objective

Consume a raw stream of L3 (per-order / MBO) market events and maintain the exact state of a
limit order book at every valid sequence point, with explicit handling of duplicates,
out-of-order events, gaps, staleness, and snapshot-based recovery.

**Prime directive:** a book whose correctness cannot be proven must never be presented as valid.
The engine either knows the book is right, or it says it does not know. There is no third option.

---

## 2. Scope and Non-Goals

### In scope
- Single instrument, single sequence space, single-threaded core.
- Event types: `ADD`, `MODIFY`, `CANCEL`, `TRADE`.
- Sequence validation state machine + snapshot/incremental reconciliation.
- Deterministic replay with byte-identical output verification.
- Incremental derived metrics.
- Benchmark harness (throughput, p50/p99 latency, memory per book).
- CLI for replay / determinism verification / benchmarking / synthetic stream generation.

### Explicit non-goals
- No multi-instrument sharding, no networking, no live venue connectivity.
- No database, message broker, container orchestration, or service decomposition.
- No matching engine. We *reconstruct* a book from a feed; we do not match orders.
- No aggressor-side inference on trades, no trade-to-order attribution beyond the passive
  `order_id` the feed provides.
- No concurrency in the hot path (see §10).
- No L2-only (aggregated) recovery path in v1 — see §9.4 for the documented limitation.

---

## 3. Technology Choice

### Decision: **Rust** (edition 2021, stable toolchain, single crate).

**Reason.**
1. *Benchmark credibility.* Latency claims at the microsecond/nanosecond scale are only
   meaningful in a compiled, non-GC language. A p99 figure from CPython is dominated by the
   interpreter, not by the design under test — the benchmark would measure the wrong thing,
   violating requirement §13.
2. *Determinism.* Rust's `BTreeMap` gives ordered iteration; integer arithmetic has defined
   overflow behaviour (panic in debug, explicit `checked_*`/`saturating_*` in release);
   there is no GC, no interpreter hash randomisation affecting *ordered* output, and no
   implicit float coercion. Determinism is enforceable rather than merely intended.
3. *Data structures without undefined behaviour.* The classic design needs an intrusive FIFO
   queue per price level. In C++ this means raw pointers and manual lifetime discipline. In
   Rust we use a **slab arena with integer indices** (§5.2), which is borrow-checker-friendly,
   more cache-friendly than pointer chasing, and trivially serialisable for snapshot tests.
   The constraint improves the design.
4. *Tooling.* `cargo test`, `cargo bench` (criterion), `proptest`, `cargo clippy` ship as one
   coherent toolchain. No CMake, no dependency vendoring, no sanitiser configuration. For a
   solo project this is a large fraction of total development time saved.
5. *Interview explainability.* Memory safety without GC, arena allocation, and cache locality
   are themselves defensible talking points. Rust is a positive differentiator for a Data
   Science candidate targeting quant/systems roles, and it does so *while reducing* the class
   of bugs the candidate must defend.

**Main alternative rejected: Python.**
Development would be ~2× faster and the language is already familiar, but: `sortedcontainers`
would do the single most interesting piece of engineering for us; throughput would land around
1e5 events/sec with per-event latency in the microseconds, making the performance section
unimpressive and the p99 measurement mostly interpreter noise; and the systems-engineering
signal — the actual point of the project — largely evaporates.

**Secondary alternative rejected: C++.**
Comparable performance, but CMake/toolchain overhead, and the intrusive-pointer design invites
lifetime bugs that are expensive to debug solo and awkward to defend under interview
questioning. Rust reaches the same performance envelope with a materially smaller bug surface.

**Cost accepted:** learning curve, and `rustup` is not yet installed on this machine
(`curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh`). Phase 1 absorbs this.

### Dependencies (deliberately minimal)
| Crate | Purpose | Justification |
|---|---|---|
| `serde`, `serde_json` | event/output (de)serialisation | struct field order is declaration order ⇒ canonical output |
| `clap` | CLI arg parsing | derive API, zero hand-rolled parsing |
| `criterion` (dev) | micro-benchmarks | statistically sound, standard |
| `proptest` (dev) | property-based tests | required by §12 |
| `sha2` | `obre verify`'s SHA-256 digest of canonical output | production dependency (Phase 6): used by the shipped `verify` command, not test-only, so it lives in `[dependencies]` rather than `[dev-dependencies]` |

No other dependencies without an explicit entry in §17.

---

## 4. Module Map

```
order_book_engine/
├── Cargo.toml
├── README.md
├── docs/ARCHITECTURE.md          # this file — the only planning doc
├── src/
│   ├── lib.rs                    # re-exports; crate docs
│   ├── types.rs                  # Price, Qty, OrderId, Seq, Side newtypes
│   ├── event.rs                  # Event, EventKind, Snapshot wire types
│   ├── ingest.rs                 # NDJSON reader + snapshot JSON reader — TRANSPORT ONLY
│   ├── output.rs                 # canonical deterministic event writer
│   ├── gen.rs                    # SplitMix64 + deterministic synthetic generator (Phase 6: moved from bin/obre.rs so obre gen/bench and benches/ share one implementation)
│   ├── book/
│   │   ├── mod.rs                # OrderBook facade, BookDelta, BookError
│   │   ├── slab.rs               # OrderSlab: arena + free list
│   │   ├── level.rs              # PriceLevel + intrusive FIFO ops
│   │   └── side.rs               # BookSide: BTreeMap<Price, PriceLevel> + best cache
│   ├── sequence.rs               # SequenceTracker + EngineState machine
│   ├── recovery.rs               # RecoveryCoordinator + bounded buffer
│   ├── snapshot.rs               # Snapshot representation + install; Serialize/Deserialize (Phase 6)
│   ├── metrics.rs                # incremental derived metrics
│   ├── engine.rs                 # Engine — the ONLY public mutation entrypoint
│   ├── replay.rs                 # Phase 6: canonical ReplaySummary + replay_events/verify_replay — the ONE place obre replay/verify drive Engine
│   └── memprof.rs                # Phase 6, `--features memprof` only: counting global allocator for the memory-per-book benchmark
├── src/bin/obre.rs               # CLI: gen | replay | verify | bench | inspect (thin adapter over the library)
├── benches/engine.rs             # criterion micro-benchmarks (throughput + metrics depth-independence)
├── tests/                        # unit (in-module) + property + scenario + determinism tests
└── testdata/                     # scenario streams (.ndjson), snapshot fixtures (.json)
```

**Layering rule (enforced by review, not by types):** `ingest` and `output` know about files and
bytes and know nothing about book semantics. `book` knows nothing about sequence numbers.
`sequence`/`recovery` know nothing about price levels. `engine` is the only module that composes
them. This keeps the correctness core testable without I/O.

---

## 5. Core Data Structures

### 5.1 Scalar types (`types.rs`)

All newtypes over integers. **No floating point anywhere in the engine core or in output.**

```rust
pub struct Price(pub i64);    // integer ticks, signed (permits negative-price instruments)
pub struct Qty(pub u64);      // integer lots/shares
pub struct OrderId(pub u64);
pub type  Seq = u64;
pub enum  Side { Bid, Ask }
```

*Decision → Reason → Rejected.* Integer ticks → exact equality, exact arithmetic, no
formatting nondeterminism, correct `BTreeMap` ordering. Rejected: `f64` prices (comparison and
serialisation are both nondeterminism sources) and `Decimal` (allocation and arithmetic cost on
the hot path for no benefit — tick conversion happens once, at ingest).

### 5.2 Order storage — slab arena (`book/slab.rs`)

```rust
pub struct OrderSlot {
    pub order_id: OrderId,
    pub price: Price,
    pub qty: Qty,
    pub side: Side,
    pub prev: SlotIdx,   // intrusive FIFO links, SlotIdx = u32, NIL = u32::MAX
    pub next: SlotIdx,
}
pub struct OrderSlab { slots: Vec<OrderSlot>, free_head: SlotIdx, live: u32 }
```

`alloc()` pops the free list (or pushes), `free(idx)` pushes onto it. Both O(1).

*Decision → Reason → Rejected.* Arena of `u32` indices → O(1) alloc/free, contiguous memory,
one allocation amortised, no `Rc`/`RefCell`, snapshot-friendly. Rejected: `Box`-based linked
list (pointer chasing, per-order allocation, fights the borrow checker) and
`HashMap<OrderId, Order>` as primary storage (rehashing, no FIFO position, poor locality).

**Free-list determinism note:** slot indices are reused, so *slot indices are internal state and
must never appear in output*. Only `OrderId` is externally visible. Enforced by §10.

### 5.3 Price level (`book/level.rs`)

```rust
pub struct PriceLevel {
    pub total_qty: Qty,     // maintained incrementally; == Σ qty of member orders (INV-3)
    pub order_count: u32,
    pub head: SlotIdx,      // FIFO front — oldest, highest priority
    pub tail: SlotIdx,      // FIFO back
}
```

Append at tail O(1), unlink arbitrary slot O(1) (we hold the index from the ID index, so no
traversal). `total_qty` is adjusted by delta on every member mutation — never recomputed by
scanning the list.

### 5.4 Book side (`book/side.rs`)

```rust
pub struct BookSide {
    levels: BTreeMap<Price, PriceLevel>,   // Bid side stores Price as-is; see below
    best: Option<Price>,                   // cached extremum — O(1) read
    side: Side,
}
```

- Both sides use a `BTreeMap<Price, _>` in natural ascending order. Best bid =
  `levels.last_key_value()`, best ask = `levels.first_key_value()`.
- `best` is a **cached** field. Maintenance rules:
  - Level created at price `p`: if `p` is better than `best`, `best = Some(p)`. O(1).
  - Level's qty changes but level survives: `best` unchanged. O(1).
  - Level at `p` becomes empty and is removed: if `p != best`, `best` unchanged (O(1));
    if `p == best`, recompute from the map's extremum (O(log n)). This is the only path that
    pays the log cost, and it fires only when the touched level was the top of book.
- **INV-4** asserts `best == map extremum` in debug builds after every event.

*Decision → Reason → Rejected.* `BTreeMap` + cached best → O(log n) level insert/remove,
O(1) best bid/ask, ordered iteration for free (needed for depth output and determinism).
Rejected: sorted `Vec<PriceLevel>` (O(n) memmove on level insert near the middle of a deep
book; better locality but the wrong asymptotics to defend); flat array indexed by tick (needs a
bounded, known price band — fails on wide-band or unknown instruments, and wastes memory);
binary heap (cannot remove a non-extremal level, which cancels require).

### 5.5 Order ID index (`book/mod.rs`)

```rust
orders: HashMap<OrderId, SlotIdx>
```

O(1) average lookup from an event's `order_id` to its slot, from which `side`/`price` are read
out of the slot itself. **This map is never iterated** — see §10.

### 5.6 The book

```rust
pub struct OrderBook {
    bids: BookSide, asks: BookSide,
    slab: OrderSlab,
    orders: HashMap<OrderId, SlotIdx>,
}
```

### 5.7 Complexity summary

| Operation | Complexity |
|---|---|
| ADD (existing level) | O(1) avg |
| ADD (new level) | O(log L) |
| MODIFY (qty down, same price) | O(1) avg |
| MODIFY (price change / qty up) | O(log L) worst |
| CANCEL | O(1) avg, O(log L) if level empties at top of book |
| TRADE (partial) | O(1) avg |
| TRADE (full fill) | same as CANCEL |
| best bid / best ask | O(1) |
| top-N depth | O(N), independent of book size |

`L` = number of distinct price levels on a side.

---

## 6. Event Model

### 6.1 Wire format

Input is **NDJSON**: one JSON object per line, UTF-8, `\n`-terminated. Chosen over CSV
(no schema for optional fields) and over a binary format (unreadable test fixtures, and the
project is not I/O bound — §13 pre-parses anyway).

```jsonc
{"seq":1047,"ts":1721300000000000000,"type":"ADD",   "order_id":9001,"side":"B","price":100250,"qty":500}
{"seq":1048,"ts":1721300000000000001,"type":"MODIFY","order_id":9001,"price":100250,"qty":300}
{"seq":1049,"ts":1721300000000000002,"type":"CANCEL","order_id":9001}
{"seq":1050,"ts":1721300000000000003,"type":"TRADE", "order_id":9002,"qty":100}
```

- `seq`: `u64`, strictly increasing by 1 in a healthy stream. **The only field with correctness
  authority.**
- `ts`: `u64` nanoseconds, venue-supplied. **Informational only.** Never used for ordering,
  never used for any control-flow decision. (It may be echoed in output; it is part of the
  input, so it does not break determinism.)
- `price`: integer ticks. `qty`: integer.
- `side`: `"B"` | `"S"`, required on `ADD` only; derived from the slab for all other types.

### 6.2 Semantics

```rust
pub enum EventKind {
    Add    { order_id: OrderId, side: Side, price: Price, qty: Qty },
    Modify { order_id: OrderId, price: Price, qty: Qty },   // absolute new values
    Cancel { order_id: OrderId },
    Trade  { order_id: OrderId, qty: Qty },                 // qty EXECUTED, not remaining
}
```

**ADD** — allocate slot, append at tail of `levels[price]` (creating the level if absent),
insert into `orders`, `total_qty += qty`.

**MODIFY** — absolute replacement of price and qty. Queue-priority rule:

| Change | Priority | Implementation |
|---|---|---|
| `qty` decreases, `price` unchanged | **retained** | in-place: `slot.qty = new; level.total_qty -= delta` |
| `qty` increases (any price) | **lost** | unlink, update, append at tail |
| `price` changes (any qty) | **lost** | unlink from old level, append at tail of new level |
| no-op (both unchanged) | retained | counted as `noop_modify`, no state change |

*Reason:* this mirrors real exchange priority rules (a size reduction cannot disadvantage other
participants, so priority is preserved; anything else is economically a new order). Rejected:
always losing priority (loses reconstruction fidelity for the common size-down case) and always
retaining it (fabricates priority the venue would not have granted).

**CANCEL** — full removal. `total_qty -= slot.qty`, unlink, free slot, remove from `orders`,
remove the level if `order_count == 0`.

**TRADE** — `qty` is the executed size against the *passive/resting* order named by `order_id`.
- `qty < slot.qty` → partial fill: decrement in place, **priority retained** (the order is at
  the front of the queue by construction).
- `qty == slot.qty` → full fill: identical to CANCEL's removal path.
- `qty > slot.qty` → **impossible in a valid stream** ⇒ `Fatal::Overfill` (§8.3). We do not
  clamp to zero, because clamping invents a book state that the venue never had.

The aggressor order is not modelled. If the feed emits a separate `ADD`+`TRADE` pair for an
aggressive order, both are processed by the normal rules and it self-consistently nets out.

---

## 7. Sequence State Machine

State lives in `sequence.rs` and is owned exclusively by the `Engine`.

```rust
pub enum EngineState {
    Live,                       // expected_seq is authoritative; book is TRUSTED
    Recovering { since_seq: Seq, attempts: u32 },  // book is UNTRUSTED
    Halted { reason: HaltReason },                 // terminal; book is UNTRUSTED
}
```

There is deliberately no separate `GapDetected` / `SnapshotLoading` state. A gap immediately and
atomically enters `Recovering`; snapshot loading is a *step within* `Recovering`, not a peer
state. Fewer states ⇒ fewer transitions to test and fewer to defend.

### 7.1 Classification of an incoming event (`seq = s`, `expected = e`)

| Condition | Class | Action in `Live` | Action in `Recovering` |
|---|---|---|---|
| `s < e` | `AlreadyApplied` | drop, `stats.stale += 1` | drop, `stats.stale += 1` |
| `s == e` | `InOrder` | **apply**, `e += 1` | n/a (buffered; replay drives `e`) |
| `s > e` | `Future` | **gap** → §7.3 | buffer (§9.2) |

**Duplicate vs. stale.** With only a sequence number we cannot distinguish a retransmitted
duplicate from a genuinely late event — both are `s < e`, and both have already been applied
(or deliberately skipped). The engine therefore reports one counter, `stale_or_duplicate`, and
does not claim a distinction it cannot make. Detecting true duplicates would require content
hashing of every applied event, which is unjustified cost for a distinction with no behavioural
consequence: **both are dropped.**

### 7.2 Trust gate — the enforcement mechanism

```rust
impl Engine {
    /// The ONLY way to read book state. Returns Err unless state == Live.
    pub fn book_view(&self) -> Result<BookView<'_>, UntrustedBook>;
}
```

The book is not reachable through any public API that does not go through this gate. This makes
"invalid state cannot silently emit trusted book state" (INV-6) a **compile-time-shaped**
guarantee rather than a convention a caller might forget. Output writers, metrics consumers, and
the CLI all route through `book_view()`.

### 7.3 The critical scenario (expected 1047, 1048 arrives, 1047 never does)

1. `s=1048 > e=1047` → `Future`. **1048 is not applied.**
2. `Live → Recovering { since_seq: 1047, attempts: 0 }`. Book is immediately marked untrusted;
   `book_view()` now returns `Err`.
3. 1048 is placed in the recovery buffer (§9.2). Subsequent 1049, 1050… are also buffered.
4. Snapshot is requested (§9).
5. If no snapshot source is configured, or `attempts > max_recovery_attempts`, or the buffer
   overflows → `Halted { GapUnrecoverable }`. The engine exits non-zero and reports the gap.

**Why applying 1048 is unacceptable.** The engine does not know what 1047 was. If 1047 was
`ADD order 9002` and 1048 is `TRADE order 9002`, applying 1048 raises an unknown-order error —
noisy but detectable. The dangerous case is the *silent* one: 1047 was `CANCEL order 7001` and
1048 is `ADD order 9002` at an unrelated level. Applying 1048 succeeds cleanly, and the book now
carries a phantom order 7001 forever. Every metric derived from it is wrong, every downstream
consumer is wrong, and **nothing ever reports an error**. The failure is undetectable after the
fact. The only sound policy is to refuse to guess across a gap: correctness before continuity.

### 7.4 Transitions

```
Live       --Future(gap)-------------> Recovering
Live       --Fatal(§8.3)-------------> Halted
Recovering --replay reaches continuity--> Live
Recovering --gap during replay-------> Recovering (attempts += 1)
Recovering --attempts > max ---------> Halted
Recovering --buffer overflow --------> Halted
Recovering --Fatal ------------------> Halted
Halted     --(nothing)---------------> Halted        // terminal by design
```

`Halted` is terminal within a process run. Recovering *from* halted means restarting replay from
a known-good snapshot — an operator decision, not an automatic one.

---

## 8. Invalid Event Policy

### 8.1 Two error tiers

```rust
pub enum Reject { /* counted, book unchanged, processing continues */ }
pub enum Fatal  { /* → Halted, book untrusted */ }
```

### 8.2 Strictness modes

`--strict` (**default**) vs `--lenient`. Strict is the default because in a gap-free L3 stream
the conditions below are *evidence that our book is already wrong*. Lenient exists for research
replay over known-imperfect captures and downgrades the listed `Fatal`s to counted `Reject`s.

| Condition | Strict | Lenient |
|---|---|---|
| `MODIFY`/`CANCEL`/`TRADE` on unknown `order_id` | `Fatal::UnknownOrder` | `Reject`, counted |
| `ADD` with an `order_id` already live | `Fatal::DuplicateOrderId` | `Reject`, counted |
| `TRADE` qty > resting qty | `Fatal::Overfill` | `Reject`, counted |
| `ADD`/`MODIFY` with `qty == 0` | `Fatal::ZeroQty` | `Reject`, counted |
| malformed line / unparseable JSON | `Fatal::Malformed` | `Reject`, counted |
| arithmetic underflow on `total_qty` | `Fatal::InvariantViolated` | `Fatal` (never downgraded) |

Note the last row: an underflow means our own accounting is broken, not that the feed is dirty.
That is never tolerable and is fatal in both modes.

### 8.3 Crossed and locked books

After every applied event, check `best_bid` vs `best_ask`:
- `best_bid == best_ask` → **locked**. Legal on several venues. Set `flags.locked`, count, continue.
- `best_bid > best_ask` → **crossed**. Set `flags.crossed`, count, continue, and emit a warning
  record to the diagnostics stream.

*Decision → Reason → Rejected.* Flag but never auto-repair. A crossed book almost always means a
trade or cancel was missed, so it is a valuable *signal* — silently trimming the crossing side
would destroy the evidence and invent a book state the venue never published. Rejected:
halt-on-cross (too aggressive; real feeds cross transiently during fast markets and the engine
would be unusable) and auto-trim (data fabrication). `--strict-cross` is available as an opt-in
for users who want halting behaviour.

### 8.4 Philosophy

`Result` everywhere in the engine core. No `panic!`/`unwrap`/`expect` on any data-dependent path
— data errors are values, not crashes. `debug_assert!` is used liberally for internal invariants
(§12), so property tests catch our own bugs in debug while release builds stay fast. Panics in
release indicate an engine defect, never bad input.

---

## 9. Snapshot and Recovery

### 9.1 Snapshot representation and required guarantees

```rust
pub struct Snapshot {
    pub last_applied_seq: Seq,          // reflects ALL events with seq <= this, and no others
    pub orders: Vec<SnapshotOrder>,     // per-order, in queue-priority order within each level
}
pub struct SnapshotOrder { order_id: OrderId, side: Side, price: Price, qty: Qty }
```

**The snapshot source MUST provide (assumptions, stated explicitly because the algorithm's
correctness rests entirely on them):**

- **A1 — Atomicity.** The snapshot reflects exactly the event set `{seq ≤ last_applied_seq}`.
  No partial application of an event, no events beyond the boundary.
- **A2 — Exact boundary.** `last_applied_seq` is exact (not approximate, not "around"), and is
  drawn from the same sequence space as the incremental stream.
- **A3 — Single total order.** The incremental stream is a total order over one instrument under
  one monotonically increasing `seq`, gap-free when healthy.
- **A4 — L3 granularity with queue order.** Orders are listed per-order, and their order within
  each price level is their true queue-priority order.

If A1 or A2 is violated, reconciliation is *unsound and undetectable* — the resulting book will
be silently wrong. These are load-bearing assumptions, not conveniences. In v1 the snapshot
source is a file (`--snapshot <path>`), which trivially satisfies A1/A2.

### 9.2 Recovery buffer

`BTreeMap<Seq, Event>`, capacity-bounded (`max_buffer = 65_536`, configurable).
- Keyed by `seq` ⇒ ordered replay for free, and **first-write-wins** deduplication of
  retransmits at no extra cost.
- Overflow ⇒ `Halted { BufferOverflow }`. A bounded buffer that halts is honest; an unbounded
  buffer converts a feed problem into an OOM kill.
- `BTreeMap` over a `Vec` + sort: incrementals may arrive out of order during recovery, and we
  need dedup and ordered drain anyway.

### 9.3 Reconciliation algorithm

```
on gap (expected e, received s > e):
    state = Recovering { since_seq: e, attempts: 0 }
    buffer.insert(s, event)
    request_snapshot()

while Recovering:
    on incremental(s, ev):
        if buffer.len() == max_buffer: Halted{BufferOverflow}
        buffer.entry(s).or_insert(ev)          // first-wins dedup

    on snapshot(S = snap.last_applied_seq):
        if S < since_seq - 1:                  // snapshot predates our gap; useless
            attempts += 1; discard; request_snapshot(); continue
        book.clear(); book.install(snap)       // full rebuild — the ONLY full rebuild path
        expected = S + 1
        buffer.retain(|k, _| *k > S)           // discard obsolete incrementals
        goto replay

    replay:
        while let Some((&s, _)) = buffer.first_key_value():
            if s < expected  { buffer.pop_first(); continue }      // obsolete
            if s > expected  { goto gap_during_recovery }           // hole inside the buffer
            let ev = buffer.pop_first();
            book.apply(ev)?                                        // Fatal => Halted
            expected += 1
        // buffer drained with no hole => continuity from S+1 to expected-1 is PROVEN
        state = Live

    gap_during_recovery:
        attempts += 1
        if attempts > max_recovery_attempts { Halted{GapUnrecoverable} }
        since_seq = expected
        // keep buffered events > the hole — a later snapshot may cover it
        request_snapshot()
```

**Returning to `Live` requires proof, not assumption.** We transition only when every sequence
from `S+1` to the highest buffered seq has been applied contiguously. A single hole keeps us in
`Recovering`. We never "assume the rest is fine".

**Duplicate arriving during recovery** is handled by two independent mechanisms: `or_insert`
dedups within the buffer, and the `s < expected` skip in the replay loop drops anything already
applied. Both are tested (§12).

### 9.4 Documented limitation — L2-only snapshots

If a venue publishes only aggregated (L2) snapshots, per-order identity and queue priority for
pre-snapshot orders are **unrecoverable in principle** — the information is not in the data.
The engine would be able to guarantee aggregate level quantities and top-of-book, but *not*
per-order FIFO position, and subsequent `CANCEL`/`TRADE` events referencing pre-snapshot order
IDs could not be resolved. v1 therefore **requires L3 snapshots (A4)** and rejects L2 input
rather than silently degrading. This is a deliberate scope boundary; stating what the engine
cannot reconstruct is part of the correctness claim.

---

## 10. Determinism Contract

**Requirement:** the same input bytes produce byte-identical output bytes, on the same binary,
across runs and machines of the same architecture.

### Eliminated sources of nondeterminism

| Source | Mitigation |
|---|---|
| Unordered iteration | `HashMap<OrderId, SlotIdx>` is **never iterated**. All output-producing traversal goes through `BTreeMap`. Enforced by a code-review rule and a grep-based CI check for `.iter()`/`.values()`/`.keys()` on `orders`. |
| Slab index reuse | `SlotIdx` is internal; never serialised, never emitted, never ordered on. Output identifies orders by `OrderId` only. |
| Wall-clock time | The engine core takes no clock reading. `ts` is echoed from input only. Benchmark timing lives in `benches/` and `bin/`, outside the engine. |
| Random IDs / RNG | No RNG in the engine. The synthetic generator (`obre gen`) takes a mandatory `--seed` and uses a fixed, explicitly-specified PRNG (`SplitMix64`, implemented in-repo so it cannot change under us). |
| Float formatting | **No `f32`/`f64` in the engine or in output.** Ratio-valued metrics are fixed-point integers (§11). |
| Concurrency ordering | The engine core is single-threaded. Any future parallelism must live strictly outside `apply()`. |
| Hash iteration order | Irrelevant given rule 1, but `orders` may additionally use a fixed-seed hasher for reproducible *timing*. |
| Integer overflow | Release-mode wrapping is forbidden on the correctness path: `total_qty` arithmetic uses `checked_*` and maps failure to `Fatal::InvariantViolated`. |

### Canonical output format

NDJSON, one record per line. Field order = struct declaration order (guaranteed by
`serde_json` for structs). Keys always present (no omitted-if-null), integers only, `\n`
line endings, UTF-8, no trailing whitespace, no BOM.

### Verification harness

`obre verify --input <stream> [--snapshot <snap>]`:
1. Run the full replay twice in-process, into two independent in-memory buffers.
2. Compare SHA-256 digests, and byte lengths.
3. Additionally compare against a committed golden digest in `testdata/` when present.
4. Exit non-zero on any mismatch; on mismatch, report the first differing line index.

Run as an integration test over every scenario file in `testdata/`, so determinism is regression-
tested rather than asserted once.

---

## 11. Incremental Metric Definitions

All metrics are updated from the `BookDelta` returned by `OrderBook::apply`. **No metric is ever
computed by scanning the full book.** `SCALE = 1_000_000` (fixed-point denominator) for
ratio-valued metrics; all division is integer division truncating toward zero, and the scale is
emitted in the output header so consumers can interpret the values.

Let `Pb, Pa` = best bid/ask price (ticks); `Qb, Qa` = total qty at best bid/ask.

| Metric | Definition | Update trigger | Cost |
|---|---|---|---|
| `best_bid` / `best_ask` | cached side extremum (§5.4) | any level create/remove at extremum | O(1), O(log L) on top-of-book level removal |
| `spread` | `Pa - Pb`, ticks. `null` if either side empty. | any best change | O(1) |
| `mid_x2` | `Pb + Pa`, in **half-ticks** (avoids losing the half-tick to integer division). `null` if either side empty. | any best change | O(1) |
| `depth_n` | `Σ` of `total_qty` over the best `N` levels per side (`N = 5` default) | any event touching a level within the top-N window | **O(N)**, independent of book size |
| `microprice` | `(Pb·Qa + Pa·Qb)·SCALE / (Qa + Qb)`, in scaled ticks. `null` if either side empty or `Qa+Qb == 0`. | any change to `Pb, Pa, Qb, Qa` | O(1) |
| `ofi_cum`, `ofi_window` | see below, integer lots | any top-of-book change | O(1) |

### 11.1 `depth_n` — honest characterisation

Maintaining top-N depth as a true O(1) accumulator requires tracking the (N+1)-th level to know
what enters the window when the N-th is removed, which is fiddly and error-prone for negligible
gain at `N = 5`. We instead recompute by `BTreeMap` range iteration over exactly N levels.

This is **bounded work independent of book size** — the §"no full-book reconstruction per event"
requirement is satisfied (we never touch more than 5 levels regardless of whether the book has
10 or 10,000). It is not, and is not claimed to be, an O(1) incremental accumulator. Overstating
this would be the kind of claim that collapses under interview questioning.

Optimisation applied: recomputation is skipped entirely unless the touched price is within the
current top-N window, so the common deep-book update costs O(1).

### 11.2 Order Flow Imbalance (OFI)

**Chosen definition: Cont, Kukanov & Stoikov (2014), "The price impact of order book events".**
On each top-of-book observation `n` (i.e. after each event that changes `Pb, Pa, Qb, Qa`):

```
e_n =  1{Pb_n >= Pb_{n-1}} · Qb_n  -  1{Pb_n <= Pb_{n-1}} · Qb_{n-1}
     - 1{Pa_n <= Pa_{n-1}} · Qa_n  +  1{Pa_n >= Pa_{n-1}} · Qa_{n-1}

ofi_cum    = Σ e_n                      (running i128 accumulator)
ofi_window = Σ e_n over the last W observations   (ring buffer, W = 100 default)
```

Note that when the price is unchanged, both indicators on that side fire and the term collapses
to the size *change* (`Qb_n - Qb_{n-1}`); when the price improves, the full new size counts as
inflow and the old level's size is not subtracted. This is exactly the intended behaviour.

*Reason for this choice.* It is the canonical academic formulation, it is defined purely on
top-of-book state transitions (so it needs no trade-side inference we cannot make — §6.2), it
is integer-valued given integer quantities (so it costs us no determinism), and it is the
version an interviewer is most likely to recognise. Rejected: trade-signed volume imbalance
(requires aggressor-side classification, which this feed does not provide and Lee-Ready style
inference would only estimate) and simple queue imbalance `(Qb-Qa)/(Qb+Qa)` (that is a *level*
metric, not a *flow* metric — we expose it separately as `queue_imbalance` rather than
mislabelling it OFI).

Both `Qb_{n-1}` and `Pb_{n-1}` are held as two scalars each — O(1) memory, O(1) update.

---

## 12. Correctness Invariants

Checked via `debug_assert!` in an `OrderBook::check_invariants()` called after every event in
debug/test builds, and asserted explicitly in property tests. Compiled out of release builds.

| ID | Invariant |
|---|---|
| INV-1 | No order has `qty == 0`; a zero-qty order is removed, never stored. |
| INV-2 | No quantity is ever negative (enforced by `u64` + `checked_sub`). |
| INV-3 | For every level: `total_qty == Σ qty` of its member orders, and `order_count` equals its member count. |
| INV-4 | `BookSide.best` equals the actual extremum of `BookSide.levels`, or both are `None`. |
| INV-5 | No empty level remains indexed: `order_count > 0` for every level in the map. |
| INV-6 | `book_view()` returns `Ok` **iff** `state == Live`. No trusted state escapes an untrusted engine. |
| INV-7 | `orders` and the slab agree exactly: `orders.len() == slab.live`, and every `SlotIdx` in `orders` is allocated, and every allocated slot is reachable from exactly one level's FIFO list. |
| INV-8 | FIFO list integrity: `head`/`tail`/`prev`/`next` form a valid doubly-linked list of length `order_count`; `head.prev == NIL`, `tail.next == NIL`. |
| INV-9 | In `Live`, `expected_seq` equals `last_applied_seq + 1`. |
| INV-10 | Replay determinism: identical input ⇒ identical output digest (§10). |

### Property-based tests (`proptest`)

Generate random valid event sequences (ADD/MODIFY/CANCEL/TRADE over a bounded ID and price
space, only referencing live order IDs) and assert INV-1…INV-9 hold after **every** event.
Additionally, a **model-based oracle**: a deliberately naive reference implementation
(`Vec<Order>` + linear scan, obviously correct, no optimisation) is run alongside the real book,
and their observable states (level quantities, best bid/ask, per-order state) must match after
every event. This is the single highest-value test in the suite — it catches exactly the class of
bug that incremental maintenance is prone to.

---

## 13. Benchmark Methodology

`obre bench --input <stream> [--warmup N]`, plus `criterion` micro-benchmarks in `benches/`.

**Isolating the engine (this is the point of the harness):**
1. **Parse first, time second.** The entire stream is parsed into a `Vec<Event>` before any
   timer starts. Zero I/O, zero JSON parsing, zero allocation inside the timed region.
2. **No logging, no output** inside the timed region. Metrics-on and metrics-off are measured
   separately so the metrics cost is visible rather than hidden.
3. **Warmup** run (default 10% of events, discarded) so branch predictors and caches are warm
   and the first-touch page faults from slab growth are not attributed to steady state.
4. `std::hint::black_box` on the engine and on the event to prevent the optimiser deleting work.

**Metrics reported:**
- *Sustained throughput*: `events / wall_time` over the whole `Vec`, with **one** timer read
  before and after the loop — no per-event timing, so timer overhead is amortised to nothing.
- *Latency p50/p99/p99.9*: a **separate** run, per-event `Instant::now()` deltas into a
  **preallocated** `Vec<u64>`, sorted after the run. We additionally measure and report an
  **empty-loop timer baseline** (`Instant::now()` back-to-back, typically 15–30 ns), and state
  that per-event latencies near that magnitude are timer-dominated. Reporting p99 without the
  baseline would be a claim we cannot support.
- *Memory per book*: a counting global allocator behind `--features memprof` reports peak bytes
  and live bytes at end of replay, divided by resting order count. Cross-checked against the
  analytical figure (`slab.capacity * size_of::<OrderSlot>()` + level map + ID index).

**Reporting rules:** every number is published with the machine (CPU model, RAM), the toolchain
version, the build profile (`--release`, `lto = "fat"`, `codegen-units = 1`), the input stream
characteristics (event count, mix, level count), and the harness command that produced it.
**No performance number appears in the README that the committed harness cannot reproduce.**
No comparisons to other systems, and no extrapolated figures.

**Phase 6 implementation notes:**
- `obre bench <input>` implements this section directly: pre-parse, untimed warmup prefix
  (`--warmup-frac`, default 0.1), one timer read around the throughput loop, a separate per-event
  `Instant::now()` latency loop with p50/p99/p99.9 reported alongside a measured empty-loop timer
  baseline, and a memory-per-resting-order report. It additionally reports throughput for
  `OrderBook::apply` alone (bypassing sequence/recovery/metrics) next to full `Engine::on_event`
  throughput, so the sequence+metrics+stats layer's own cost is visible rather than folded into
  one number — an extension of this section's intent, not a deviation from it.
- Memory-per-book is measured as bytes-per-resting-order via a counting global allocator
  (`src/memprof.rs`) behind the `memprof` Cargo feature, exactly as specified above, cross-checked
  against `size_of::<OrderSlot>()` as an analytical lower bound. Without `--features memprof`,
  `obre bench` reports only the analytical lower bound and says so explicitly — it never presents
  `size_of` alone as a measured figure.
- `cargo bench --bench engine` (criterion) covers `Engine::on_event` steady-state cost and an
  empirical depth-independence cross-check for `Metrics::on_delta` (see §16 — this replaced a
  wall-clock assertion that previously lived in `src/metrics.rs`'s correctness suite).
- `[profile.bench]` sets `lto`/`codegen-units` to match `[profile.release]`. `panic = "abort"` for
  benches (as this section originally specified) is **not achievable on stable Cargo**: Cargo
  ignores (and warns on) a `panic` override for the `bench`/`test` profiles because their harness
  requires unwinding. This is a documented deviation, not an oversight.

---

## 14. Testing Strategy

### 14.1 Required scenario matrix (`tests/scenarios.rs` + `testdata/`)

Each is a committed `.ndjson` input plus expected output/state:

| # | Scenario | Expected outcome |
|---|---|---|
| 1 | normal ordered stream | book matches oracle; state `Live` |
| 2 | duplicate event (`s < e`) | dropped; `stale_or_duplicate == 1`; book unchanged |
| 3 | stale event (far behind) | dropped; counted; book unchanged |
| 4 | out-of-order / future event | gap path; **not applied**; state `Recovering` |
| 5 | permanent gap, no snapshot | `Halted{GapUnrecoverable}`; `book_view()` is `Err`; exit non-zero |
| 6 | successful snapshot recovery | obsolete incrementals dropped, remainder replayed, state returns to `Live`, book matches oracle |
| 7 | gap during recovery | stays `Recovering`, `attempts` incremented, does **not** return to `Live` |
| 8 | duplicate during recovery | deduped; applied exactly once |
| 9 | stale snapshot (`S < since_seq-1`) | discarded, re-requested, no state corruption |
| 10 | unknown order CANCEL | strict → `Halted{UnknownOrder}`; lenient → counted `Reject` |
| 11 | MODIFY of nonexistent order | as #10 |
| 12 | partial execution | qty decremented, priority retained, level total consistent |
| 13 | full execution | order removed, level removed if last, ID index cleaned |
| 14 | overfill (trade qty > resting) | strict → `Halted{Overfill}`; never clamps |
| 15 | crossed book | `flags.crossed` set, counted, **not** auto-repaired, continues |
| 16 | locked book | `flags.locked` set, continues |
| 17 | empty bid side / empty ask side | `spread`/`mid`/`microprice` are `null`, no panic, no div-by-zero |
| 18 | book fully emptied then repopulated | best caches correctly reset to `None` and rebuilt |
| 19 | MODIFY size-down (priority retained) | order stays at its queue position |
| 20 | MODIFY size-up / price change | order moves to tail of target level |
| 21 | deterministic replay | double-run digests match for every file above |

### 14.2 Test layers

1. **Unit** — slab alloc/free, FIFO link/unlink, level arithmetic, `BookSide` best-cache
   maintenance, sequence classification table (§7.1).
2. **Property** (`proptest`) — invariants INV-1…INV-9 after every event; model-oracle
   equivalence (§12).
3. **Scenario/integration** — the table above, driven through the real `Engine` API.
4. **Golden** — committed expected NDJSON output; byte-comparison. Regenerated only by an
   explicit `--bless` flag, never automatically.
5. **Determinism** — double-run digest equality across all `testdata/` files.

CI (`cargo test && cargo clippy -- -D warnings && cargo fmt --check`) via a single GitHub Actions
workflow. No further infrastructure.

---

## 15. Module Contracts

These are the seams future sessions must not drift from.

```rust
// ---- book/mod.rs ------------------------------------------------------------
/// Owns ALL book mutable state. Knows nothing about sequence numbers.
impl OrderBook {
    pub fn apply(&mut self, kind: &EventKind) -> Result<BookDelta, Fatal>;
    pub fn install_snapshot(&mut self, snap: &Snapshot);   // clears, then rebuilds
    pub fn best_bid(&self) -> Option<(Price, Qty)>;        // O(1)
    pub fn best_ask(&self) -> Option<(Price, Qty)>;        // O(1)
    pub fn depth(&self, side: Side, n: usize) -> DepthIter<'_>;  // ordered, O(n)
    #[cfg(debug_assertions)] pub fn check_invariants(&self);
}

/// What changed — the ONLY input metrics receive. Prevents book rescans.
pub struct BookDelta {
    pub touched: SmallVec<[LevelChange; 2]>,  // >=2 only for cross-level MODIFY
    pub top_changed: bool,
}
pub struct LevelChange { pub side: Side, pub price: Price, pub old_qty: Qty, pub new_qty: Qty }

// ---- sequence.rs ------------------------------------------------------------
/// Pure classification. No I/O, no book access. Trivially unit-testable.
impl SequenceTracker {
    pub fn classify(&self, seq: Seq) -> SeqClass;   // InOrder | AlreadyApplied | Future
    pub fn advance(&mut self, seq: Seq);
    pub fn expected(&self) -> Seq;
}

// ---- recovery.rs ------------------------------------------------------------
impl RecoveryCoordinator {
    pub fn buffer(&mut self, ev: Event) -> Result<(), Fatal>;   // Err on overflow
    pub fn on_snapshot(&mut self, snap: Snapshot) -> RecoveryOutcome;
    pub fn drain_replayable(&mut self, expected: Seq) -> ReplayCursor<'_>;
}

// ---- metrics.rs -------------------------------------------------------------
/// Reads only the delta plus top-of-book. Never iterates the whole book.
impl Metrics {
    pub fn on_delta(&mut self, d: &BookDelta, book: &OrderBook);
    pub fn snapshot(&self) -> MetricsView;   // all integer / fixed-point fields
}

// ---- engine.rs --------------------------------------------------------------
/// The composition root and the ONLY public mutation entrypoint.
impl Engine {
    pub fn new(cfg: Config) -> Self;
    pub fn on_event(&mut self, ev: Event) -> EventOutcome;
    pub fn on_snapshot(&mut self, snap: Snapshot);
    pub fn state(&self) -> &EngineState;
    pub fn book_view(&self) -> Result<BookView<'_>, UntrustedBook>;  // the trust gate (§7.2)
    pub fn stats(&self) -> &Stats;
}
```

**State ownership.** `Engine` owns `OrderBook`, `SequenceTracker`, `RecoveryCoordinator`,
`Metrics`, `Stats`. Nothing else holds mutable references to any of them. `OrderBook` is the sole
owner of the slab, both sides, and the ID index. `ingest`/`output` own no engine state at all.

**No trait abstractions in v1** for the book, metrics, or snapshot source — each has exactly one
implementation, and a trait with one impl is indirection without a testing benefit. The one place
a seam earns its keep is the model-oracle test (§12), which is a separate concrete type compared
against the real one, not a shared trait.

---

## 16. Implementation Phases

Six sessions. Each is independently completable by a fresh session that has read this document
and the repository. Prerequisites are strict. File overlap between phases is minimised.

---

### Phase 1 — Foundations and skeleton
**Objective.** Compiling crate, scalar types, event model, I/O boundary, CLI skeleton, CI.
**Scope.** `Cargo.toml`, `src/lib.rs`, `types.rs`, `event.rs`, `ingest.rs`, `output.rs`,
`src/bin/obre.rs` (subcommand skeletons, `gen` fully working), `.github/workflows/ci.yml`,
`README.md` stub, `testdata/` with 2–3 hand-written streams.
**Prerequisites.** `rustup` installed.
**Acceptance.** `cargo build --release`, `cargo clippy -- -D warnings`, `cargo fmt --check` all
pass. `obre gen --seed 42 --events 1000` produces identical bytes on two runs. NDJSON round-trips
(parse → serialise → parse) losslessly.
**Tests.** Event parse/serialise unit tests including malformed-line handling; `gen`
seed-determinism test.
**Do NOT change.** Nothing yet exists. Do not implement book, sequence, or metrics logic.

---

### Phase 2 — Core order book
**Objective.** The book data structure and its mutation semantics, assuming a perfect stream.
**Scope.** `src/book/{mod,slab,level,side}.rs`. `BookDelta`. `check_invariants()`.
**Prerequisites.** Phase 1.
**Acceptance.** All of §6.2 implemented including the MODIFY priority table. Complexity of §5.7
respected (no linear scans on the hot path — reviewable by inspection). INV-1…INV-5, INV-7,
INV-8 hold under property testing.
**Tests.** Unit tests for slab and FIFO ops; `proptest` invariant suite; **model-oracle
equivalence test** (§12) — this is the phase's most important deliverable. Scenarios 12, 13, 18,
19, 20.
**Do NOT change.** `types.rs`, `event.rs` wire format, `ingest.rs`, `output.rs`. Do not add
sequence-number awareness to `book/` — it must remain sequence-agnostic.

---

### Phase 3 — Sequence state machine and trust gate
**Objective.** Sequence classification, `EngineState`, the trust gate, strict/lenient policy.
**Scope.** `src/sequence.rs`, `src/engine.rs`, `Stats`, `Fatal`/`Reject`, `Config`.
`recovery.rs` may be stubbed (gap → `Halted` until Phase 4).
**Prerequisites.** Phase 2.
**Acceptance.** §7.1 classification table exact. INV-6 and INV-9 hold. The 1047/1048 scenario
(§7.3) has a dedicated named test asserting 1048 is **not** applied and `book_view()` is `Err`.
`Halted` is terminal. Strict/lenient table of §8.2 implemented exactly.
**Tests.** Scenarios 2, 3, 4, 5, 10, 11, 14, 15, 16, 17.
**Do NOT change.** Anything under `src/book/` — the book must stay sequence-agnostic. Do not
alter the wire format.

---

### Phase 4 — Snapshot and recovery
**Objective.** Full §9 reconciliation.
**Scope.** `src/recovery.rs`, `src/snapshot.rs`, snapshot wiring in `engine.rs`,
`--snapshot` CLI flag, snapshot fixtures in `testdata/`.
**Prerequisites.** Phase 3.
**Acceptance.** §9.3 algorithm implemented verbatim. Return to `Live` only on proven contiguity.
Bounded buffer halts rather than growing. `install_snapshot` is the only full-rebuild path.
**Tests.** Scenarios 6, 7, 8, 9. Property test: for a stream with a randomly injected gap and a
snapshot at a random valid boundary, the recovered book equals the book from the same stream
replayed without a gap. This is the phase's key correctness proof.
**Do NOT change.** `book/` internals, `sequence.rs` classification semantics, wire format.

---

### Phase 5 — Incremental metrics
**Objective.** §11 metrics, incrementally maintained, integer/fixed-point only.
**Scope.** `src/metrics.rs`, `MetricsView` in `output.rs`, `--metrics` CLI flag.
**Prerequisites.** Phase 4 (Phase 3 is technically sufficient, but recovery must not invalidate
metric state — reset all metric accumulators on snapshot install, and test that).
**Acceptance.** Every formula in §11 implemented exactly as written, including the `null`
semantics for one-sided books and the `SCALE` fixed-point convention. No `f64` anywhere. No
full-book scan (verified by a test that asserts metric update cost is independent of book depth,
e.g. via an operation counter).
**Tests.** Per-metric unit tests with hand-computed expected values (especially OFI across all
four indicator branches, and microprice with asymmetric sizes); scenario 17 (empty side);
metrics correctly reset across snapshot install.
**Do NOT change.** `book/`, `sequence.rs`, `recovery.rs`. Metrics consume `BookDelta`; if a
needed field is missing from `BookDelta`, extend that struct — do not reach into the book.

---

### Phase 6 — Benchmarks, determinism verifier, and documentation
**Status: complete.**
**Objective.** §13 harness, §10 verifier, complete scenario matrix, publishable README.
**Scope.** `benches/engine.rs`, `obre bench`, `obre verify`, `obre replay` (previously a
placeholder), `obre inspect`, `src/replay.rs`, `src/memprof.rs`, `src/gen.rs` (generator moved
from `bin/obre.rs`), `tests/determinism.rs`, `tests/scenarios.rs`, `README.md`, `Cargo.toml`
release/bench profiles.
**Prerequisites.** Phase 5.
**Acceptance.** Parse-before-timing enforced. Timer baseline measured and reported. Memory
profiling behind `--features memprof`. `obre verify` exits non-zero on digest mismatch. All 21
scenarios of §14.1 present and passing (end-to-end, via `tests/scenarios.rs`, plus the exhaustive
unit/property coverage already in place from Phases 2–5). README contains only reproducible
numbers, each with its machine spec and exact command.
**Audit findings actioned this phase:**
- `OrderBook::check_invariants` was `#[cfg(debug_assertions)]`-only, but unit tests in
  `book/mod.rs` call it unconditionally — this made `cargo test --release` fail to compile. Fixed
  by gating on `#[cfg(any(test, debug_assertions))]`; production call sites in `apply`/
  `install_snapshot` are unaffected (still debug-only, for zero release-path cost).
- `metric_update_cost_is_independent_of_book_depth` was a wall-clock `Instant`-based assertion
  living in `cargo test`'s correctness suite — exactly the CI-timing-dependence §14.2 warns
  against. Removed from `src/metrics.rs` and replaced with a reported (not asserted) criterion
  benchmark, `metrics_on_delta_depth_independence`, in `benches/engine.rs`.
- `ofi_window` was reviewed against this document: it **is** required (§11 table, §11.2 formula)
  and already implemented/tested — kept as-is, no complexity/value trade-off to make.
- No other architecture drift, dead code, accidental floats, accidental full-book scans, or
  `HashMap`-iteration-into-output found on audit.
**Tests.** Full suite green; determinism test across every `testdata/` file (`tests/determinism.rs`).
**Do NOT change.** Any engine semantics. If a benchmark reveals a hot-path problem, record it in
§17 as a follow-up rather than changing correctness behaviour inside a benchmarking session.

---

## 17. Key Design Decisions (ADR summary)

| # | Decision | Reason | Rejected alternative |
|---|---|---|---|
| 1 | Rust | benchmark credibility, determinism, safe arena design, one toolchain | Python (perf/signal), C++ (toolchain + lifetime bugs) |
| 2 | Integer tick prices, integer qty | exact compare/arith, no float formatting nondeterminism | `f64`, `Decimal` |
| 3 | `BTreeMap<Price, PriceLevel>` per side | O(log L) level ops + ordered iteration for free | sorted `Vec` (O(n) insert), tick array (unbounded memory), heap (no arbitrary removal) |
| 4 | Cached `best` per side | O(1) top-of-book; log cost only when the top level empties | recompute per read; full incremental tracking (unnecessary complexity) |
| 5 | Slab arena + `u32` intrusive FIFO links | O(1) alloc/free/unlink, cache-friendly, no `Rc`/`RefCell` | `Box` linked list, `VecDeque` per level (O(n) middle removal) |
| 6 | `HashMap<OrderId, SlotIdx>`, never iterated | O(1) lookup without importing hash order into output | `BTreeMap` (log cost for no benefit given rule §10) |
| 7 | 3-state machine (`Live`/`Recovering`/`Halted`) | fewest states that express the required policy | 4+ states with separate `GapDetected`/`SnapshotLoading` (transitions without behavioural difference) |
| 8 | Never apply across a gap | applying can silently succeed with a phantom book — undetectable afterwards (§7.3) | apply-and-hope, best-effort patching |
| 9 | Trust gate: `book_view() -> Result` | makes INV-6 structural rather than a convention | a `bool` flag callers must remember to check |
| 10 | Single `stale_or_duplicate` counter | seq alone cannot distinguish them; both are dropped anyway | content-hashing every applied event for a distinction with no behavioural consequence |
| 11 | Bounded recovery buffer, halt on overflow | honest failure beats an OOM kill | unbounded buffer |
| 12 | Strict mode default, `--lenient` opt-in | unknown-order/overfill is evidence the book is already wrong | tolerate-by-default (silently accumulates corruption) |
| 13 | Flag crossed books, never auto-repair | crossing is a signal that data was missed; repairing fabricates state and destroys evidence | auto-trim, or halt-on-cross (unusable on real feeds) |
| 14 | MODIFY: size-down retains priority, else loses it | mirrors real exchange priority rules | always-lose (loses fidelity), always-retain (fabricates priority) |
| 15 | OFI = Cont-Kukanov-Stoikov (2014) | canonical, top-of-book only (no aggressor inference needed), integer-valued | trade-signed volume (needs unavailable aggressor side), queue imbalance (a level metric, exposed separately) |
| 16 | `depth_n` via bounded N-level range scan | O(N) ⊥ book size; true O(1) accumulator is error-prone for negligible gain | claiming O(1) incremental depth (unsupportable) |
| 17 | Fixed-point `SCALE = 1e6` for ratio metrics | keeps determinism guarantee absolute; no float in output | `f64` metrics |
| 18 | L3 snapshots required (A4); L2 rejected | queue priority is unrecoverable from L2 — state it rather than degrade silently | silent L2 degradation |
| 19 | Single crate, no traits with one impl | small, readable, no speculative abstraction | workspace + trait-per-module |
| 20 | Single-threaded core | determinism is a first-class requirement; no measured need | threaded pipeline |
| 21 | NDJSON wire format | human-readable fixtures, trivial diffing; not I/O bound (bench pre-parses) | binary/protobuf (opaque fixtures, no measured benefit) |

---

## 18. Open Items

- `rustup` is not installed on the development machine (Phase 1 prerequisite) — resolved; toolchain
  1.97.1 installed and in use throughout.
- `max_recovery_attempts` and `max_buffer` defaults (3 and 65,536) are still unvalidated guesses.
  Phase 6 added the benchmark harness that could inform a revisit (§13), but did not itself run
  against a real captured feed — this remains open, deliberately, rather than backfilled with an
  invented justification.
- **Snapshot transport, resolved (Phase 6):** a single JSON file (`--snapshot path.json`),
  loaded via `ingest::read_snapshot`, applied at most once per `obre replay`/`obre verify` run —
  the moment the engine first enters `Recovering`. This satisfies A1/A2 (§9.1) trivially (a file
  is atomic, and its `last_applied_seq` is exact) but does not model a *second* snapshot arriving
  after a second gap in the same run, or a snapshot arriving after several buffered events rather
  than immediately. Richer multi-snapshot/multi-gap scenarios are exercised directly against
  `Engine::on_snapshot` (see `src/engine.rs` tests and `tests/recovery_property.rs`), which are not
  subject to this simplification. A network or streaming snapshot transport remains out of scope
  (§2 non-goals).
- Real capture vs. synthetic data: v1 uses `obre gen`. If a public L3 capture (e.g. LOBSTER
  sample, ITCH sample) is added later, it needs its own adapter in `ingest.rs` and must not
  change the engine's wire semantics.
