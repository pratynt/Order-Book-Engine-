//! `obre` — Order Book Reconstruction Engine CLI.
//!
//! A thin adapter over the library: every subcommand composes
//! `order_book_engine::{gen, ingest, replay, engine, memprof}` rather than
//! reimplementing engine or replay semantics here (§4/§15 layering rule).
//!
//! Exit codes (`replay`/`verify`/`inspect`; `gen`/`bench` use 0/non-zero only):
//!   0 = `Live` (trusted output) / verify matched / inspect succeeded
//!   1 = `Recovering` (unresolved gap, not fatal) / verify mismatch detected
//!   2 = `Halted` (fatal engine state)
//!   3 = usage/input error (bad path, malformed NDJSON/snapshot JSON, bad args)

use clap::{Parser, Subcommand};
use order_book_engine::engine::{Config, Engine};
use order_book_engine::event::{Event, EventKind};
use order_book_engine::gen::{generate, GenParams};
use order_book_engine::ingest::{read_snapshot, EventReader};
use order_book_engine::output::write_events;
use order_book_engine::replay::{replay_events, sha256_hex, verify_replay, ReplayConfig, StateTag};
use order_book_engine::snapshot::Snapshot;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

#[cfg(feature = "memprof")]
#[global_allocator]
static GLOBAL: order_book_engine::memprof::CountingAllocator =
    order_book_engine::memprof::CountingAllocator;

#[derive(Parser)]
#[command(name = "obre", about = "Order Book Reconstruction Engine")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Generate a deterministic synthetic NDJSON event stream.
    Gen(GenArgs),
    /// Replay a stream through the real Engine and emit canonical output.
    Replay(ReplayArgs),
    /// Replay a stream twice and verify byte-identical canonical output.
    Verify(VerifyArgs),
    /// Run the throughput/latency/memory benchmark harness.
    Bench(BenchArgs),
    /// Structural (ingest-only) inspection of an NDJSON stream.
    Inspect(InspectArgs),
}

#[derive(Parser)]
struct GenArgs {
    /// PRNG seed. Mandatory — the generator has no other source of randomness.
    #[arg(long)]
    seed: u64,
    /// Number of events to generate.
    #[arg(long)]
    events: u64,
    /// Output file. Defaults to stdout.
    #[arg(long)]
    output: Option<PathBuf>,
    /// First sequence number of the stream.
    #[arg(long, default_value_t = 1)]
    start_seq: u64,
    /// Minimum price, in integer ticks.
    #[arg(long, default_value_t = 99_000)]
    price_min: i64,
    /// Maximum price, in integer ticks (exclusive).
    #[arg(long, default_value_t = 101_000)]
    price_max: i64,
    /// Maximum quantity per order (inclusive), minimum is always 1.
    #[arg(long, default_value_t = 1_000)]
    qty_max: u64,
}

impl From<&GenArgs> for GenParams {
    fn from(a: &GenArgs) -> Self {
        GenParams {
            seed: a.seed,
            events: a.events,
            start_seq: a.start_seq,
            price_min: a.price_min,
            price_max: a.price_max,
            qty_max: a.qty_max,
        }
    }
}

/// Flags shared by `replay` and `verify`: everything needed to build a
/// `ReplayConfig` from a real NDJSON file plus an optional snapshot file.
#[derive(clap::Args)]
struct ProcessingArgs {
    /// Path to the NDJSON event stream.
    events: PathBuf,
    /// First sequence number the engine expects.
    #[arg(long, default_value_t = 1)]
    start_seq: u64,
    /// Downgrade unknown-order/duplicate-ID/overfill/zero-qty from Fatal to
    /// counted Reject (§8.2). Default is strict.
    #[arg(long)]
    lenient: bool,
    /// Snapshot JSON file, applied once the engine first enters Recovering
    /// (see `order_book_engine::replay` module docs for the exact model).
    #[arg(long)]
    snapshot: Option<PathBuf>,
    #[arg(long, default_value_t = 65_536)]
    max_buffer: usize,
    #[arg(long, default_value_t = 3)]
    max_recovery_attempts: u32,
    /// Include the trusted metrics view (§11) in the output.
    #[arg(long)]
    metrics: bool,
    /// Cap on reported levels per side. Omit for all levels.
    #[arg(long)]
    depth: Option<usize>,
    /// Include per-order FIFO detail for each reported level.
    #[arg(long)]
    include_orders: bool,
}

#[derive(Parser)]
struct ReplayArgs {
    #[command(flatten)]
    common: ProcessingArgs,
    /// Output file for the canonical replay summary. Defaults to stdout.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Parser)]
struct VerifyArgs {
    #[command(flatten)]
    common: ProcessingArgs,
}

#[derive(Parser)]
struct InspectArgs {
    /// Path to the NDJSON event stream.
    events: PathBuf,
}

#[derive(Parser)]
struct BenchArgs {
    /// Path to a pre-generated NDJSON event stream (e.g. from `obre gen`).
    /// Should be a clean, contiguous, valid stream: `obre bench` measures
    /// engine cost, not sequence-recovery behaviour.
    input: PathBuf,
    /// Fraction of leading events applied untimed, so branch predictors,
    /// caches, and the slab's first-touch page faults are warm before the
    /// timed region starts (§13).
    #[arg(long, default_value_t = 0.1)]
    warmup_frac: f64,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Gen(args) => run_gen(args).map(|()| ExitCode::SUCCESS),
        Command::Replay(args) => run_replay(args),
        Command::Verify(args) => run_verify(args),
        Command::Bench(args) => run_bench(args),
        Command::Inspect(args) => run_inspect(args),
    };
    match result {
        Ok(code) => code,
        Err(e) => {
            eprintln!("obre: {e}");
            ExitCode::from(3u8)
        }
    }
}

// ---- gen --------------------------------------------------------------

fn run_gen(args: GenArgs) -> Result<(), String> {
    if args.price_max <= args.price_min {
        return Err("price_max must be greater than price_min".to_string());
    }
    let params = GenParams::from(&args);
    let events = generate(&params);
    match args.output {
        Some(path) => {
            let mut w = BufWriter::new(
                File::create(&path).map_err(|e| format!("create {}: {e}", path.display()))?,
            );
            write_events(&mut w, &events).map_err(|e| e.to_string())?;
            w.flush().map_err(|e| e.to_string())
        }
        None => {
            let stdout = io::stdout();
            let mut w = BufWriter::new(stdout.lock());
            write_events(&mut w, &events).map_err(|e| e.to_string())?;
            w.flush().map_err(|e| e.to_string())
        }
    }
}

// ---- shared plumbing ----------------------------------------------------

fn read_events(path: &Path) -> Result<Vec<Event>, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut events = Vec::new();
    for result in EventReader::new(BufReader::new(file)) {
        match result {
            Ok(ev) => events.push(ev),
            Err(e) => return Err(format!("{}: malformed input: {e}", path.display())),
        }
    }
    Ok(events)
}

fn read_snapshot_file(path: &Path) -> Result<Snapshot, String> {
    let file = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    read_snapshot(BufReader::new(file))
        .map_err(|e| format!("{}: malformed snapshot: {e}", path.display()))
}

fn build_replay_config(common: &ProcessingArgs) -> Result<ReplayConfig, String> {
    let snapshot = match &common.snapshot {
        Some(p) => Some(read_snapshot_file(p)?),
        None => None,
    };
    Ok(ReplayConfig {
        engine: Config {
            start_seq: common.start_seq,
            strict: !common.lenient,
            max_buffer: common.max_buffer,
            max_recovery_attempts: common.max_recovery_attempts,
        },
        snapshot,
        include_orders: common.include_orders,
        depth: common.depth,
        metrics: common.metrics,
    })
}

fn exit_code_for_state(state: StateTag) -> u8 {
    match state {
        StateTag::Live => 0,
        StateTag::Recovering => 1,
        StateTag::Halted => 2,
    }
}

// ---- replay --------------------------------------------------------------

fn run_replay(args: ReplayArgs) -> Result<ExitCode, String> {
    let events = read_events(&args.common.events)?;
    let cfg = build_replay_config(&args.common)?;
    let result = replay_events(events, &cfg);

    let mut w: Box<dyn Write> = match &args.output {
        Some(path) => Box::new(BufWriter::new(
            File::create(path).map_err(|e| format!("create {}: {e}", path.display()))?,
        )),
        None => Box::new(BufWriter::new(io::stdout())),
    };
    w.write_all(&result.canonical_bytes)
        .map_err(|e| e.to_string())?;
    w.flush().map_err(|e| e.to_string())?;

    Ok(ExitCode::from(exit_code_for_state(result.summary.state)))
}

// ---- verify ----------------------------------------------------------------

fn run_verify(args: VerifyArgs) -> Result<ExitCode, String> {
    let events = read_events(&args.common.events)?;
    let cfg = build_replay_config(&args.common)?;
    let v = verify_replay(&events, &cfg);
    let digest1 = sha256_hex(&v.first.canonical_bytes);

    if v.matches {
        println!(
            "MATCH: {} events replayed, state={:?}, {} bytes, sha256={digest1}",
            v.first.summary.events_read,
            v.first.summary.state,
            v.first.canonical_bytes.len(),
        );
        Ok(ExitCode::SUCCESS)
    } else {
        let digest2 = sha256_hex(&v.second.canonical_bytes);
        eprintln!(
            "MISMATCH: first run sha256={digest1} ({} bytes); second run sha256={digest2} ({} bytes); first differing byte at offset {:?}",
            v.first.canonical_bytes.len(),
            v.second.canonical_bytes.len(),
            v.first_diff_byte,
        );
        Ok(ExitCode::from(1u8))
    }
}

// ---- inspect ---------------------------------------------------------------

fn run_inspect(args: InspectArgs) -> Result<ExitCode, String> {
    let file =
        File::open(&args.events).map_err(|e| format!("open {}: {e}", args.events.display()))?;
    let mut count: u64 = 0;
    let (mut seq_min, mut seq_max): (Option<u64>, Option<u64>) = (None, None);
    let (mut add, mut modify, mut cancel, mut trade) = (0u64, 0u64, 0u64, 0u64);
    let (mut gaps, mut non_increasing) = (0u64, 0u64);
    let mut prev: Option<u64> = None;

    for result in EventReader::new(BufReader::new(file)) {
        let ev = result.map_err(|e| format!("{}: malformed input: {e}", args.events.display()))?;
        count += 1;
        seq_min = Some(seq_min.map_or(ev.seq, |m| m.min(ev.seq)));
        seq_max = Some(seq_max.map_or(ev.seq, |m| m.max(ev.seq)));
        match &ev.kind {
            EventKind::Add { .. } => add += 1,
            EventKind::Modify { .. } => modify += 1,
            EventKind::Cancel { .. } => cancel += 1,
            EventKind::Trade { .. } => trade += 1,
        }
        if let Some(p) = prev {
            if ev.seq <= p {
                non_increasing += 1;
            } else if ev.seq > p + 1 {
                gaps += 1;
            }
        }
        prev = Some(ev.seq);
    }

    println!("events: {count}");
    println!(
        "seq_min: {}",
        seq_min.map_or("n/a".to_string(), |v| v.to_string())
    );
    println!(
        "seq_max: {}",
        seq_max.map_or("n/a".to_string(), |v| v.to_string())
    );
    println!("event_types: ADD={add} MODIFY={modify} CANCEL={cancel} TRADE={trade}");
    println!("apparent_sequence_gaps: {gaps}");
    println!("non_increasing_seqs: {non_increasing}");
    println!(
        "note: structural (ingest-layer) analysis only — does not replay through Engine and does not validate book correctness; run `obre replay` for that."
    );
    Ok(ExitCode::SUCCESS)
}

// ---- bench -----------------------------------------------------------------

fn run_bench(args: BenchArgs) -> Result<ExitCode, String> {
    let events = read_events(&args.input)?;
    let n = events.len();
    if n < 2 {
        return Err("input stream needs at least 2 events for a meaningful benchmark".to_string());
    }
    let warmup_n = (((n as f64) * args.warmup_frac).floor() as usize).min(n - 1);

    let baseline_ns = timer_baseline_ns(20_000);

    let (engine_timed, engine_elapsed) = bench_engine_throughput(&events, warmup_n);
    let (book_timed, book_elapsed) = bench_book_only_throughput(&events, warmup_n);
    let latencies_ns = bench_engine_latencies(&events, warmup_n);
    let p50 = percentile(&latencies_ns, 50.0);
    let p99 = percentile(&latencies_ns, 99.0);
    let p999 = percentile(&latencies_ns, 99.9);
    let memory_report = measure_memory(&events);

    println!("=== obre bench ===");
    println!("input: {} ({n} events)", args.input.display());
    println!(
        "warmup: {warmup_n} events discarded ({:.1}%), untimed",
        args.warmup_frac * 100.0
    );
    println!();
    println!("timer baseline (back-to-back Instant::now(), median of 20k): {baseline_ns} ns");
    println!();
    println!("throughput — engine (book + sequence + metrics + stats):");
    println!(
        "  {engine_timed} events in {engine_elapsed:?} => {:.0} events/sec",
        engine_timed as f64 / engine_elapsed.as_secs_f64()
    );
    println!("throughput — book-only (OrderBook::apply; assumes a clean, gap-free input):");
    println!(
        "  {book_timed} events in {book_elapsed:?} => {:.0} events/sec",
        book_timed as f64 / book_elapsed.as_secs_f64()
    );
    println!();
    println!(
        "per-event latency — engine, {} timed samples:",
        latencies_ns.len()
    );
    println!("  p50:   {p50} ns");
    println!("  p99:   {p99} ns");
    println!("  p99.9: {p999} ns");
    if p50 < baseline_ns.saturating_mul(3) {
        println!(
            "  NOTE: p50 is within ~3x of the timer baseline — at this scale, per-event latency is partly timer-dominated, not purely engine cost (§13)."
        );
    }
    println!();
    println!("{memory_report}");
    Ok(ExitCode::SUCCESS)
}

fn bench_engine_throughput(events: &[Event], warmup_n: usize) -> (usize, std::time::Duration) {
    let mut engine = Engine::new(Config::default());
    for ev in events[..warmup_n].iter().cloned() {
        std::hint::black_box(engine.on_event(ev));
    }
    let start = Instant::now();
    for ev in events[warmup_n..].iter().cloned() {
        std::hint::black_box(engine.on_event(std::hint::black_box(ev)));
    }
    (events.len() - warmup_n, start.elapsed())
}

fn bench_book_only_throughput(events: &[Event], warmup_n: usize) -> (usize, std::time::Duration) {
    let mut book = order_book_engine::book::OrderBook::new();
    for ev in &events[..warmup_n] {
        let _ = std::hint::black_box(book.apply(&ev.kind));
    }
    let start = Instant::now();
    for ev in &events[warmup_n..] {
        let _ = std::hint::black_box(book.apply(std::hint::black_box(&ev.kind)));
    }
    (events.len() - warmup_n, start.elapsed())
}

fn bench_engine_latencies(events: &[Event], warmup_n: usize) -> Vec<u64> {
    let mut engine = Engine::new(Config::default());
    for ev in events[..warmup_n].iter().cloned() {
        engine.on_event(ev);
    }
    let mut latencies = Vec::with_capacity(events.len() - warmup_n);
    for ev in events[warmup_n..].iter().cloned() {
        let t0 = Instant::now();
        std::hint::black_box(engine.on_event(std::hint::black_box(ev)));
        latencies.push(t0.elapsed().as_nanos() as u64);
    }
    latencies.sort_unstable();
    latencies
}

fn timer_baseline_ns(iters: usize) -> u64 {
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let a = Instant::now();
        let b = Instant::now();
        samples.push(b.duration_since(a).as_nanos() as u64);
    }
    samples.sort_unstable();
    percentile(&samples, 50.0)
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((pct / 100.0) * (sorted.len() as f64 - 1.0)).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[cfg(feature = "memprof")]
fn measure_memory(events: &[Event]) -> String {
    order_book_engine::memprof::reset_peak();
    let (live_before, _) = order_book_engine::memprof::snapshot();
    let mut engine = Engine::new(Config::default());
    for ev in events.iter().cloned() {
        engine.on_event(ev);
    }
    let (live_after, peak_after) = order_book_engine::memprof::snapshot();
    let resting = engine
        .book_view()
        .map(|v| v.resting_order_count())
        .unwrap_or(0);
    let per_order_slab = std::mem::size_of::<order_book_engine::book::slab::OrderSlot>();
    if resting == 0 {
        return format!(
            "memory per resting order: n/a (workload did not end Live with resting orders)\n  analytical lower bound (slab slot only): {per_order_slab} bytes/order"
        );
    }
    let live_delta = live_after.saturating_sub(live_before) as u64;
    let peak_delta = peak_after.saturating_sub(live_before) as u64;
    format!(
        "memory per resting order (measured via counting global allocator, --features memprof):\n  live: {live_delta} bytes / {resting} orders = {} bytes/order\n  peak: {peak_delta} bytes / {resting} orders = {} bytes/order\n  analytical lower bound (slab slot only, excludes HashMap/BTreeMap overhead): {per_order_slab} bytes/order",
        live_delta / resting as u64,
        peak_delta / resting as u64,
    )
}

#[cfg(not(feature = "memprof"))]
fn measure_memory(events: &[Event]) -> String {
    // Still run the workload so the analytical estimate is reported against
    // a real resting-order count, even though byte-level allocation is not
    // tracked without the `memprof` feature.
    let mut engine = Engine::new(Config::default());
    for ev in events.iter().cloned() {
        engine.on_event(ev);
    }
    let resting = engine
        .book_view()
        .map(|v| v.resting_order_count())
        .unwrap_or(0);
    let per_order_slab = std::mem::size_of::<order_book_engine::book::slab::OrderSlot>();
    format!(
        "memory per resting order: not measured (rebuild with `--features memprof` for live/peak byte tracking)\n  analytical lower bound (slab slot only, {resting} resting orders, excludes HashMap/BTreeMap overhead): {per_order_slab} bytes/order"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gen_args_convert_to_gen_params() {
        let args = GenArgs {
            seed: 42,
            events: 100,
            output: None,
            start_seq: 5,
            price_min: 10,
            price_max: 20,
            qty_max: 30,
        };
        let params = GenParams::from(&args);
        assert_eq!(params.seed, 42);
        assert_eq!(params.events, 100);
        assert_eq!(params.start_seq, 5);
        assert_eq!(params.price_min, 10);
        assert_eq!(params.price_max, 20);
        assert_eq!(params.qty_max, 30);
    }

    #[test]
    fn price_max_must_exceed_price_min() {
        let args = GenArgs {
            seed: 1,
            events: 10,
            output: None,
            start_seq: 1,
            price_min: 100,
            price_max: 100,
            qty_max: 10,
        };
        assert!(run_gen(args).is_err());
    }

    #[test]
    fn percentile_handles_basic_cases() {
        let v = vec![1u64, 2, 3, 4, 5];
        assert_eq!(percentile(&v, 0.0), 1);
        assert_eq!(percentile(&v, 100.0), 5);
        assert_eq!(percentile(&[], 50.0), 0);
    }
}
