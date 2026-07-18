//! Canonical deterministic NDJSON writer — transport only (§4, §10). Field
//! order is struct declaration order (guaranteed by `serde_json` for
//! structs), one record per line, `\n` endings, no floating point.

use crate::event::Event;
use std::io::{self, Write};

/// Writes a single `Event` as one canonical NDJSON line, `\n`-terminated.
pub fn write_event<W: Write>(writer: &mut W, event: &Event) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, event)?;
    writer.write_all(b"\n")
}

/// Writes every event in `events`, in order, as NDJSON.
pub fn write_events<'a, W: Write, I: IntoIterator<Item = &'a Event>>(
    writer: &mut W,
    events: I,
) -> io::Result<()> {
    for event in events {
        write_event(writer, event)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::EventKind;
    use crate::types::{OrderId, Price, Qty, Side};

    #[test]
    fn writes_ndjson_lines_with_trailing_newline() {
        let events = vec![
            Event {
                seq: 1,
                ts: 0,
                kind: EventKind::Add {
                    order_id: OrderId(1),
                    side: Side::Bid,
                    price: Price(100),
                    qty: Qty(10),
                },
            },
            Event {
                seq: 2,
                ts: 0,
                kind: EventKind::Cancel {
                    order_id: OrderId(1),
                },
            },
        ];
        let mut buf = Vec::new();
        write_events(&mut buf, &events).unwrap();
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(text.ends_with('\n'));
        assert!(!text.ends_with("\n\n"));
    }

    #[test]
    fn round_trips_losslessly_through_write_and_parse() {
        use crate::ingest::EventReader;

        let events = vec![Event {
            seq: 42,
            ts: 999,
            kind: EventKind::Modify {
                order_id: OrderId(7),
                price: Price(-5),
                qty: Qty(3),
            },
        }];
        let mut buf = Vec::new();
        write_events(&mut buf, &events).unwrap();

        let parsed: Vec<Event> = EventReader::new(buf.as_slice())
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(parsed, events);
    }
}
