//! Determinism regression test (§10 of `docs/ARCHITECTURE.md`): every
//! committed scenario stream in `testdata/` must replay to byte-identical
//! canonical output across two independent, freshly-constructed engines.
//! This is the automated, regression-tested form of the "same input twice,
//! same output" guarantee that `obre verify` checks on demand — run here
//! over every fixture rather than asserted once (§10, §14.2 layer 5).
//!
//! `testdata/malformed.ndjson` is deliberately excluded: it exists to
//! exercise the ingest error path (`tests/scenarios.rs`), not engine replay,
//! and cannot be parsed into an `Event` stream at all.

use order_book_engine::ingest::EventReader;
use order_book_engine::replay::{verify_replay, ReplayConfig};
use std::fs::File;
use std::io::BufReader;

fn ndjson_fixtures() -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir("testdata")
        .expect("testdata directory must exist")
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|p| p.extension().map(|e| e == "ndjson").unwrap_or(false))
        .filter(|p| !p.to_string_lossy().contains("malformed"))
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "expected at least one .ndjson fixture in testdata/"
    );
    files
}

#[test]
fn every_testdata_ndjson_fixture_replays_deterministically() {
    for path in ndjson_fixtures() {
        let file = File::open(&path).unwrap_or_else(|e| panic!("open {path}: {e}"));
        let events: Vec<_> = EventReader::new(BufReader::new(file))
            .collect::<Result<_, _>>()
            .unwrap_or_else(|e| panic!("{path} must parse cleanly for a determinism check: {e}"));

        let v = verify_replay(&events, &ReplayConfig::default());
        assert!(
            v.matches,
            "{path}: replay was not byte-identical across two independent runs (first diff at byte {:?})",
            v.first_diff_byte
        );
    }
}
