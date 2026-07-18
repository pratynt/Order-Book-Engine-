//! NDJSON reader — transport only. Knows nothing about book or sequence
//! semantics (§4 layering rule): it turns bytes into `Event`s or explicit,
//! line-numbered errors, and nothing else.

use crate::event::Event;
use crate::snapshot::Snapshot;
use std::fmt;
use std::io::{BufRead, Read};

/// A malformed-input error, tagged with the 1-based line number it came from
/// so a caller can point a user at the exact offending record.
#[derive(Debug)]
pub struct IngestError {
    pub line: usize,
    pub source: serde_json::Error,
}

impl fmt::Display for IngestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}: {}", self.line, self.source)
    }
}

impl std::error::Error for IngestError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Reads one JSON-encoded `Event` per non-empty line from `reader`.
///
/// Blank lines are skipped (they carry no record, not a malformed one).
/// Every other line either parses into an `Event` or is reported as an
/// `IngestError` carrying its line number; parsing never panics on bad
/// input.
pub struct EventReader<R: BufRead> {
    reader: R,
    line_no: usize,
}

impl<R: BufRead> EventReader<R> {
    pub fn new(reader: R) -> Self {
        Self { reader, line_no: 0 }
    }
}

impl<R: BufRead> Iterator for EventReader<R> {
    type Item = Result<Event, IngestError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut buf = String::new();
            let n = match self.reader.read_line(&mut buf) {
                Ok(0) => return None,
                Ok(n) => n,
                Err(e) => {
                    self.line_no += 1;
                    return Some(Err(IngestError {
                        line: self.line_no,
                        source: serde_json::Error::io(e),
                    }));
                }
            };
            self.line_no += 1;
            let _ = n;
            let trimmed = buf.trim_end_matches(['\n', '\r']);
            if trimmed.is_empty() {
                continue;
            }
            return Some(
                serde_json::from_str::<Event>(trimmed).map_err(|source| IngestError {
                    line: self.line_no,
                    source,
                }),
            );
        }
    }
}

/// Reads a single JSON-encoded `Snapshot` value (§9.1 transport). Unlike
/// `EventReader`, this is not NDJSON — a snapshot is one value, not a stream
/// of records, so the whole reader is consumed and parsed as one JSON
/// document. Malformed input is reported via the underlying
/// `serde_json::Error` (which carries its own line/column), never a panic.
///
/// This function does NOT call `Snapshot::validate()` — transport and
/// domain validation are deliberately separate (§4 layering rule); callers
/// must validate before trusting the result (see `Engine::on_snapshot`).
pub fn read_snapshot<R: Read>(mut reader: R) -> Result<Snapshot, serde_json::Error> {
    let mut buf = String::new();
    reader
        .read_to_string(&mut buf)
        .map_err(serde_json::Error::io)?;
    serde_json::from_str(&buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_multiple_events_in_order() {
        let input = "{\"seq\":1,\"ts\":0,\"type\":\"ADD\",\"order_id\":1,\"side\":\"B\",\"price\":100,\"qty\":10}\n\
                     {\"seq\":2,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":1}\n";
        let events: Vec<_> = EventReader::new(input.as_bytes())
            .collect::<Result<_, _>>()
            .expect("all lines valid");
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].seq, 1);
        assert_eq!(events[1].seq, 2);
    }

    #[test]
    fn skips_blank_lines() {
        let input = "{\"seq\":1,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":1}\n\n\n\
                     {\"seq\":2,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":1}\n";
        let events: Vec<_> = EventReader::new(input.as_bytes())
            .collect::<Result<_, _>>()
            .expect("blank lines skipped");
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn malformed_line_reports_its_line_number() {
        let input = "{\"seq\":1,\"ts\":0,\"type\":\"CANCEL\",\"order_id\":1}\n\
                     not json at all\n";
        let results: Vec<_> = EventReader::new(input.as_bytes()).collect();
        assert!(results[0].is_ok());
        let err = results[1].as_ref().unwrap_err();
        assert_eq!(err.line, 2);
    }

    #[test]
    fn does_not_panic_on_malformed_input() {
        let input = "{{{{not json\n{\"seq\":\"not-a-number\"}\n";
        for result in EventReader::new(input.as_bytes()) {
            assert!(result.is_err());
        }
    }

    #[test]
    fn reads_a_valid_snapshot_file() {
        let input =
            r#"{"last_applied_seq":1047,"orders":[{"order_id":7,"side":"B","price":99,"qty":3}]}"#;
        let snap = read_snapshot(input.as_bytes()).expect("valid snapshot json");
        assert_eq!(snap.last_applied_seq, 1047);
        assert_eq!(snap.orders.len(), 1);
    }

    #[test]
    fn malformed_snapshot_json_is_reported_not_panicked() {
        let input = "not json at all";
        assert!(read_snapshot(input.as_bytes()).is_err());
    }

    #[test]
    fn snapshot_missing_required_field_is_reported() {
        let input = r#"{"orders":[]}"#; // missing last_applied_seq
        assert!(read_snapshot(input.as_bytes()).is_err());
    }
}
