//! Canonical event schema (§6). Wire-compatible with the NDJSON format:
//! `{"seq":1047,"ts":...,"type":"ADD","order_id":9001,"side":"B","price":100250,"qty":500}`

use crate::types::{OrderId, Price, Qty, Seq, Side};
use serde::{Deserialize, Serialize};

/// One market event: sequence number, venue timestamp (informational only,
/// §6.1), and the typed payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub seq: Seq,
    pub ts: u64,
    #[serde(flatten)]
    pub kind: EventKind,
}

/// Event payload. `MODIFY` carries absolute new values, not deltas (§6.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum EventKind {
    #[serde(rename = "ADD")]
    Add {
        order_id: OrderId,
        side: Side,
        price: Price,
        qty: Qty,
    },
    #[serde(rename = "MODIFY")]
    Modify {
        order_id: OrderId,
        price: Price,
        qty: Qty,
    },
    #[serde(rename = "CANCEL")]
    Cancel { order_id: OrderId },
    #[serde(rename = "TRADE")]
    Trade { order_id: OrderId, qty: Qty },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(line: &str) -> Event {
        let ev: Event = serde_json::from_str(line).expect("parse");
        let out = serde_json::to_string(&ev).expect("serialize");
        let ev2: Event = serde_json::from_str(&out).expect("reparse");
        assert_eq!(ev, ev2);
        ev
    }

    #[test]
    fn add_roundtrips() {
        let ev = roundtrip(
            r#"{"seq":1047,"ts":1721300000000000000,"type":"ADD","order_id":9001,"side":"B","price":100250,"qty":500}"#,
        );
        match ev.kind {
            EventKind::Add {
                order_id,
                side,
                price,
                qty,
            } => {
                assert_eq!(order_id, OrderId(9001));
                assert_eq!(side, Side::Bid);
                assert_eq!(price, Price(100250));
                assert_eq!(qty, Qty(500));
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn modify_roundtrips() {
        let ev = roundtrip(
            r#"{"seq":1048,"ts":1721300000000000001,"type":"MODIFY","order_id":9001,"price":100250,"qty":300}"#,
        );
        assert!(matches!(ev.kind, EventKind::Modify { .. }));
    }

    #[test]
    fn cancel_roundtrips() {
        let ev =
            roundtrip(r#"{"seq":1049,"ts":1721300000000000002,"type":"CANCEL","order_id":9001}"#);
        assert!(matches!(ev.kind, EventKind::Cancel { .. }));
    }

    #[test]
    fn trade_roundtrips() {
        let ev = roundtrip(
            r#"{"seq":1050,"ts":1721300000000000003,"type":"TRADE","order_id":9002,"qty":100}"#,
        );
        assert!(matches!(ev.kind, EventKind::Trade { .. }));
    }

    #[test]
    fn canonical_output_field_order() {
        let ev = Event {
            seq: 1,
            ts: 2,
            kind: EventKind::Add {
                order_id: OrderId(3),
                side: Side::Bid,
                price: Price(100),
                qty: Qty(10),
            },
        };
        let out = serde_json::to_string(&ev).unwrap();
        assert_eq!(
            out,
            r#"{"seq":1,"ts":2,"type":"ADD","order_id":3,"side":"B","price":100,"qty":10}"#
        );
    }

    #[test]
    fn unknown_event_type_is_rejected() {
        let result: Result<Event, _> =
            serde_json::from_str(r#"{"seq":1,"ts":2,"type":"UNKNOWN","order_id":1}"#);
        assert!(result.is_err());
    }

    #[test]
    fn missing_required_field_is_rejected() {
        // ADD without qty.
        let result: Result<Event, _> = serde_json::from_str(
            r#"{"seq":1,"ts":2,"type":"ADD","order_id":1,"side":"B","price":100}"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn invalid_side_is_rejected() {
        let result: Result<Event, _> = serde_json::from_str(
            r#"{"seq":1,"ts":2,"type":"ADD","order_id":1,"side":"X","price":100,"qty":10}"#,
        );
        assert!(result.is_err());
    }

    #[test]
    fn qty_boundary_values_parse() {
        let ev = roundtrip(&format!(
            r#"{{"seq":1,"ts":2,"type":"TRADE","order_id":1,"qty":{}}}"#,
            u64::MAX
        ));
        assert!(matches!(ev.kind, EventKind::Trade { qty: Qty(q), .. } if q == u64::MAX));
    }

    #[test]
    fn negative_price_parses() {
        let ev = roundtrip(
            r#"{"seq":1,"ts":2,"type":"ADD","order_id":1,"side":"S","price":-100,"qty":10}"#,
        );
        assert!(matches!(
            ev.kind,
            EventKind::Add {
                price: Price(-100),
                ..
            }
        ));
    }
}
