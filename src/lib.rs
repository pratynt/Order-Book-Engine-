//! Order Book Reconstruction Engine.
//!
//! Deterministic L3 order-book reconstruction from a raw MBO/per-order event
//! stream, with explicit sequence-gap detection, snapshot-based recovery, and
//! a trust gate that refuses to expose book state the engine cannot prove is
//! correct. See `docs/ARCHITECTURE.md` for the full design.

pub mod book;
pub mod engine;
pub mod event;
pub mod gen;
pub mod ingest;
#[cfg(feature = "memprof")]
pub mod memprof;
pub mod metrics;
pub mod output;
pub mod recovery;
pub mod replay;
pub mod sequence;
pub mod snapshot;
pub mod types;
