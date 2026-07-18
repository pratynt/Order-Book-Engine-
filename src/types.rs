//! Scalar domain primitives. All newtypes over integers — no floating point
//! anywhere in the engine core or in output (§5.1, §10).

use serde::{Deserialize, Serialize};
use std::fmt;

/// Price in integer ticks. Signed to permit instruments with negative-price
/// quoting (e.g. some derivatives).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Price(pub i64);

/// Quantity in integer lots/shares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Qty(pub u64);

/// Venue-assigned order identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OrderId(pub u64);

/// Strictly increasing stream sequence number (§6.1). The only field with
/// correctness authority.
pub type Seq = u64;

/// Book side.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Side {
    #[serde(rename = "B")]
    Bid,
    #[serde(rename = "S")]
    Ask,
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for OrderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Side::Bid => write!(f, "B"),
            Side::Ask => write!(f, "S"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn side_serializes_to_single_letter() {
        assert_eq!(serde_json::to_string(&Side::Bid).unwrap(), "\"B\"");
        assert_eq!(serde_json::to_string(&Side::Ask).unwrap(), "\"S\"");
    }

    #[test]
    fn side_rejects_unknown_letter() {
        let result: Result<Side, _> = serde_json::from_str("\"X\"");
        assert!(result.is_err());
    }

    #[test]
    fn price_ordering_is_numeric() {
        assert!(Price(-5) < Price(0));
        assert!(Price(100) < Price(200));
    }
}
