//! One side of the book: a `BTreeMap<Price, PriceLevel>` with a cached best
//! price (§5.4). Bid best = highest price; ask best = lowest price.

use crate::book::level::PriceLevel;
use crate::types::{Price, Qty, Side};
use std::collections::BTreeMap;

pub struct BookSide {
    levels: BTreeMap<Price, PriceLevel>,
    best: Option<Price>,
    side: Side,
}

impl BookSide {
    pub fn new(side: Side) -> Self {
        BookSide {
            levels: BTreeMap::new(),
            best: None,
            side,
        }
    }

    /// `true` if `candidate` is strictly better than `current` for this
    /// side (higher for bids, lower for asks).
    fn is_better(&self, candidate: Price, current: Price) -> bool {
        match self.side {
            Side::Bid => candidate > current,
            Side::Ask => candidate < current,
        }
    }

    /// O(1) cached best price for this side.
    pub fn best_price(&self) -> Option<Price> {
        self.best
    }

    pub fn best_qty(&self) -> Option<Qty> {
        self.best.map(|p| self.levels[&p].total_qty)
    }

    pub fn level(&self, price: Price) -> Option<&PriceLevel> {
        self.levels.get(&price)
    }

    pub fn level_mut(&mut self, price: Price) -> Option<&mut PriceLevel> {
        self.levels.get_mut(&price)
    }

    /// Get the level at `price`, creating an empty one if absent. Updates
    /// the best-price cache in O(1) if the new/existing level is the new
    /// best. Returns `true` in the second element if the level was just
    /// created.
    pub fn get_or_create_level(&mut self, price: Price) -> (&mut PriceLevel, bool) {
        let created = !self.levels.contains_key(&price);
        if created {
            self.best = Some(match self.best {
                None => price,
                Some(cur) if self.is_better(price, cur) => price,
                Some(cur) => cur,
            });
        }
        let level = self
            .levels
            .entry(price)
            .or_insert_with(|| PriceLevel::new(price));
        (level, created)
    }

    /// Remove the level at `price` (caller must have already emptied it).
    /// If it was the cached best, recompute the new extremum from the map
    /// (O(log n)); otherwise the cache is untouched (O(1)).
    pub fn remove_level(&mut self, price: Price) {
        self.levels.remove(&price);
        if self.best == Some(price) {
            self.best = match self.side {
                Side::Bid => self.levels.keys().next_back().copied(),
                Side::Ask => self.levels.keys().next().copied(),
            };
        }
    }

    /// Deterministic, best-to-worst ordered traversal of `(price, total_qty,
    /// order_count)` for this side. For testing / canonical inspection —
    /// never iterates the order-ID `HashMap`.
    pub fn levels_ordered(&self) -> Vec<(Price, Qty, u32)> {
        let mut v: Vec<(Price, Qty, u32)> = self
            .levels
            .iter()
            .map(|(p, l)| (*p, l.total_qty, l.order_count))
            .collect();
        match self.side {
            Side::Bid => v.reverse(), // BTreeMap is ascending; bids want best (highest) first
            Side::Ask => {}           // already ascending == best first
        }
        v
    }

    #[cfg(any(test, debug_assertions))]
    pub fn actual_extremum(&self) -> Option<Price> {
        match self.side {
            Side::Bid => self.levels.keys().next_back().copied(),
            Side::Ask => self.levels.keys().next().copied(),
        }
    }

    #[cfg(any(test, debug_assertions))]
    pub fn iter_levels(&self) -> impl Iterator<Item = (&Price, &PriceLevel)> {
        self.levels.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_side_has_no_best() {
        let side = BookSide::new(Side::Bid);
        assert_eq!(side.best_price(), None);
    }

    #[test]
    fn first_level_insertion_becomes_best() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(100));
        assert_eq!(side.best_price(), Some(Price(100)));
    }

    #[test]
    fn bid_better_level_insertion_updates_best() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(100));
        side.get_or_create_level(Price(150));
        assert_eq!(side.best_price(), Some(Price(150)));
    }

    #[test]
    fn bid_worse_level_insertion_does_not_update_best() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(100));
        assert_eq!(side.best_price(), Some(Price(150)));
    }

    #[test]
    fn ask_better_level_is_lower_price() {
        let mut side = BookSide::new(Side::Ask);
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(100));
        assert_eq!(side.best_price(), Some(Price(100)));
    }

    #[test]
    fn non_best_level_removal_does_not_change_best() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(100));
        side.remove_level(Price(100));
        assert_eq!(side.best_price(), Some(Price(150)));
    }

    #[test]
    fn best_level_removal_recomputes_from_remaining() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(100));
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(120));
        side.remove_level(Price(150));
        assert_eq!(side.best_price(), Some(Price(120)));
    }

    #[test]
    fn final_level_removal_clears_best() {
        let mut side = BookSide::new(Side::Ask);
        side.get_or_create_level(Price(100));
        side.remove_level(Price(100));
        assert_eq!(side.best_price(), None);
    }

    #[test]
    fn levels_ordered_bid_is_descending() {
        let mut side = BookSide::new(Side::Bid);
        side.get_or_create_level(Price(100));
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(120));
        let prices: Vec<Price> = side
            .levels_ordered()
            .into_iter()
            .map(|(p, _, _)| p)
            .collect();
        assert_eq!(prices, vec![Price(150), Price(120), Price(100)]);
    }

    #[test]
    fn levels_ordered_ask_is_ascending() {
        let mut side = BookSide::new(Side::Ask);
        side.get_or_create_level(Price(150));
        side.get_or_create_level(Price(100));
        side.get_or_create_level(Price(120));
        let prices: Vec<Price> = side
            .levels_ordered()
            .into_iter()
            .map(|(p, _, _)| p)
            .collect();
        assert_eq!(prices, vec![Price(100), Price(120), Price(150)]);
    }
}
