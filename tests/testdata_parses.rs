//! Every committed fixture in `testdata/` must be valid NDJSON per the
//! Phase 1 ingest boundary — this is a structural check only (no sequence
//! or book semantics; those arrive in later phases).

use order_book_engine::ingest::EventReader;
use std::fs::File;
use std::io::BufReader;

fn parse_all(path: &str) -> usize {
    let file = File::open(path).unwrap_or_else(|e| panic!("open {path}: {e}"));
    let reader = EventReader::new(BufReader::new(file));
    let events: Vec<_> = reader
        .collect::<Result<_, _>>()
        .unwrap_or_else(|e| panic!("{path} did not parse cleanly: {e}"));
    events.len()
}

#[test]
fn normal_stream_parses() {
    assert_eq!(parse_all("testdata/normal_stream.ndjson"), 50);
}

#[test]
fn basic_lifecycle_parses() {
    assert_eq!(parse_all("testdata/basic_lifecycle.ndjson"), 6);
}

#[test]
fn sequence_gap_fixture_parses() {
    // Structurally valid NDJSON even though seq 1049 is deliberately
    // missing — gap detection is Phase 3's job, not ingest's.
    assert_eq!(parse_all("testdata/sequence_gap.ndjson"), 3);
}
