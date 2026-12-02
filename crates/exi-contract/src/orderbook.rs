//! One L2 ladder for exact book values.
//!
//! EXI's own books hold [`WireDecimal`](crate::wire_decimal::WireDecimal)s,
//! each kept at the scale its venue stated. The fixed-point instantiation
//! holds `i128` values, whose integers are counts of
//! 10^-[`FINANCIAL_DECIMAL_SCALE`]. Both run the same ladder algorithms.

use exi_syntax::decimal::{format_fixed_decimal, FINANCIAL_DECIMAL_SCALE};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;

/// Exact values a ladder holds: wire decimals at their own scale, or
/// fixed-point integers at the financial scale.
pub trait BookValue: Clone + Ord + Default + fmt::Debug {
    /// Whether equal values are identical, so an update can keep the resting
    /// key and replace only its quantity.
    const EQUAL_IS_IDENTICAL: bool;
    fn compare_zero(&self) -> Ordering;
    fn format_price(&self) -> String;
    fn format_quantity(&self) -> String;
}

/// EXI's fixed-point instantiation, for a consumer that keeps book values as
/// integer counts of 10^-[`FINANCIAL_DECIMAL_SCALE`]. It is declared here
/// because only the trait's own crate may implement it for `i128`.
impl BookValue for i128 {
    const EQUAL_IS_IDENTICAL: bool = true;
    fn compare_zero(&self) -> Ordering {
        self.cmp(&0)
    }
    fn format_price(&self) -> String {
        format_fixed_decimal(*self, FINANCIAL_DECIMAL_SCALE)
    }
    fn format_quantity(&self) -> String {
        format_fixed_decimal(*self, FINANCIAL_DECIMAL_SCALE)
    }
}

/// Why a whole book update was refused, leaving the prior levels intact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookUpdateError<P, Q> {
    /// A price is nonpositive, or a quantity is invalid for this update kind.
    LevelInvalid { price: P, qty: Q },
    /// The resulting best bid is at or above the best ask.
    BookCrossed { best_bid: P, best_ask: P },
    /// The resulting side has no resting level.
    SideEmpty { is_bid: bool },
}

impl<P: BookValue, Q: BookValue> fmt::Display for BookUpdateError<P, Q> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LevelInvalid { price, qty } => write!(
                formatter,
                "unusable book level price={} qty={}",
                price.format_price(),
                qty.format_quantity()
            ),
            Self::BookCrossed { best_bid, best_ask } => write!(
                formatter,
                "book crossed: best bid {} is not below best ask {}",
                best_bid.format_price(),
                best_ask.format_price()
            ),
            Self::SideEmpty { is_bid } => write!(
                formatter,
                "{} side has no resting level",
                if *is_bid { "bid" } else { "ask" }
            ),
        }
    }
}

impl<P: BookValue, Q: BookValue> Error for BookUpdateError<P, Q> {}

/// An owned, read-only view of native price levels, best first on each side.
/// Later updates to the raw book cannot change this value. Sequence and time
/// belong to the caller that proves the venue protocol, not to the level map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookSnapshot<P, Q> {
    bids: Box<[(P, Q)]>,
    asks: Box<[(P, Q)]>,
}

impl<P, Q> BookSnapshot<P, Q> {
    pub fn bids(&self) -> &[(P, Q)] {
        &self.bids
    }

    pub fn asks(&self) -> &[(P, Q)] {
        &self.asks
    }
}

/// Refuse a level whose price is not positive or whose quantity is negative.
/// A zero quantity is valid only where it removes a level.
pub fn validate_level<P: BookValue, Q: BookValue>(
    price: &P,
    qty: &Q,
    zero_removes_level: bool,
) -> Result<(), BookUpdateError<P, Q>> {
    if price.compare_zero() != Ordering::Greater
        || qty.compare_zero() == Ordering::Less
        || (qty.compare_zero() == Ordering::Equal && !zero_removes_level)
    {
        return Err(BookUpdateError::LevelInvalid {
            price: price.clone(),
            qty: qty.clone(),
        });
    }
    Ok(())
}

/// Remove the worst prices beyond one side's subscribed depth. The returned
/// levels let a caller undo a refused update or retire the evicted
/// liquidity; every book trims by this one price-order rule.
pub fn truncate_side<P: Ord, V>(
    side: &mut BTreeMap<P, V>,
    is_bid: bool,
    levels_per_side: usize,
) -> Vec<(P, V)> {
    let mut removed = Vec::with_capacity(side.len().saturating_sub(levels_per_side));
    while side.len() > levels_per_side {
        let level = if is_bid {
            side.pop_first()
        } else {
            side.pop_last()
        };
        removed.push(level.expect("a side above its depth limit is not empty"));
    }
    removed
}

/// L2 order book for one symbol.
#[derive(Default)]
pub struct OrderBook<P, Q> {
    bids: BTreeMap<P, Q>, // price -> qty, best bid = max key
    asks: BTreeMap<P, Q>, // price -> qty, best ask = min key
}

struct LevelUndo<P, Q> {
    is_bid: bool,
    price: P,
    previous: Option<(P, Q)>,
}

impl<P: BookValue, Q: BookValue> OrderBook<P, Q> {
    /// Insert, update, or remove a single price level without validation.
    /// If `qty == 0`, the level is removed; otherwise it is inserted or updated.
    /// Use `try_apply_deltas` to accept or refuse a complete batch atomically.
    pub fn apply_delta(&mut self, is_bid: bool, price: P, qty: Q) {
        let side = if is_bid {
            &mut self.bids
        } else {
            &mut self.asks
        };
        if qty.compare_zero() == Ordering::Equal {
            side.remove(&price);
        } else if P::EQUAL_IS_IDENTICAL {
            side.insert(price, qty);
        } else {
            // Equal numeric keys can carry different exact wire scales.
            // Keep the representation from this accepted update.
            side.remove(&price);
            side.insert(price, qty);
        }
    }

    /// Replace the entire book without validation. Use `try_apply_snapshot`
    /// when a refused replacement must preserve the existing book.
    pub fn apply_snapshot(&mut self, bids: &[(P, Q)], asks: &[(P, Q)]) {
        self.bids.clear();
        self.asks.clear();
        for (price, qty) in bids {
            self.bids.remove(price);
            self.bids.insert(price.clone(), qty.clone());
        }
        for (price, qty) in asks {
            self.asks.remove(price);
            self.asks.insert(price.clone(), qty.clone());
        }
    }

    /// Replace the book only after exact level, crossing and caller-owned
    /// protocol/coverage validation succeed. Empty-side meaning belongs to
    /// that protocol; a caller that needs both sides passes `require_sides`.
    pub fn try_apply_snapshot<E>(
        &mut self,
        bids: &[(P, Q)],
        asks: &[(P, Q)],
        retained_levels_per_side: Option<usize>,
        validate_final: impl FnOnce(&Self) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<BookUpdateError<P, Q>>,
    {
        for (price, qty) in bids.iter().chain(asks) {
            validate_level(price, qty, false)?;
        }
        let mut next = Self::default();
        next.apply_snapshot(bids, asks);
        if let Some(levels) = retained_levels_per_side {
            next.truncate(levels);
        }
        next.validate_uncrossed()?;
        validate_final(&next)?;
        *self = next;
        Ok(())
    }

    /// Apply one complete delta batch to a book initialized by
    /// `try_apply_snapshot`. Tuples are `(is_bid, price, qty)` in venue order;
    /// zero quantity removes a level. Validation judges the complete batch,
    /// so an intermediate crossed or empty side is allowed.
    ///
    /// A native bounded-depth product trims after the complete event. Any error
    /// restores changed and trimmed levels, including repeated prices.
    /// Callers must prove sequencing before invoking this operation.
    pub fn try_apply_deltas<E>(
        &mut self,
        levels: impl IntoIterator<Item = (bool, P, Q)>,
        retained_levels_per_side: Option<usize>,
        validate_final: impl FnOnce(&Self) -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<BookUpdateError<P, Q>>,
    {
        let mut undo = Vec::new();
        for (is_bid, price, qty) in levels {
            if let Err(error) = validate_level(&price, &qty, true) {
                self.restore(&undo);
                return Err(error.into());
            }
            let side = if is_bid { &self.bids } else { &self.asks };
            let previous = side
                .get_key_value(&price)
                .map(|(price, qty)| (price.clone(), qty.clone()));
            undo.push(LevelUndo {
                is_bid,
                price: price.clone(),
                previous,
            });
            self.apply_delta(is_bid, price, qty);
        }
        if let Some(levels) = retained_levels_per_side {
            undo.extend(
                self.truncate(levels)
                    .into_iter()
                    .map(|(is_bid, price, qty)| LevelUndo {
                        is_bid,
                        price: price.clone(),
                        previous: Some((price, qty)),
                    }),
            );
        }
        if let Err(error) = self
            .validate_uncrossed()
            .map_err(E::from)
            .and_then(|()| validate_final(self))
        {
            self.restore(&undo);
            return Err(error);
        }
        Ok(())
    }

    fn restore(&mut self, undo: &[LevelUndo<P, Q>]) {
        for entry in undo.iter().rev() {
            let side = if entry.is_bid {
                &mut self.bids
            } else {
                &mut self.asks
            };
            side.remove(&entry.price);
            if let Some((previous_price, previous_qty)) = &entry.previous {
                side.insert(previous_price.clone(), previous_qty.clone());
            }
        }
    }

    /// Refuse a book with an empty side. A native live protocol may prove an
    /// empty side instead; callers select the rule before accepting an event.
    pub fn require_sides(&self) -> Result<(), BookUpdateError<P, Q>> {
        if self.bids.is_empty() {
            return Err(BookUpdateError::SideEmpty { is_bid: true });
        }
        if self.asks.is_empty() {
            return Err(BookUpdateError::SideEmpty { is_bid: false });
        }
        Ok(())
    }

    fn validate_uncrossed(&self) -> Result<(), BookUpdateError<P, Q>> {
        let (Some((best_bid, _)), Some((best_ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
        else {
            return Ok(());
        };
        if best_bid >= best_ask {
            return Err(BookUpdateError::BookCrossed {
                best_bid: best_bid.clone(),
                best_ask: best_ask.clone(),
            });
        }
        Ok(())
    }

    /// Retain the subscribed depth and return evicted levels for rollback.
    pub fn truncate(&mut self, levels_per_side: usize) -> Vec<(bool, P, Q)> {
        truncate_side(&mut self.bids, true, levels_per_side)
            .into_iter()
            .map(|(price, qty)| (true, price, qty))
            .chain(
                truncate_side(&mut self.asks, false, levels_per_side)
                    .into_iter()
                    .map(|(price, qty)| (false, price, qty)),
            )
            .collect()
    }

    /// Borrow every native level without a render-depth truncation.
    pub fn levels(&self, is_bid: bool) -> impl DoubleEndedIterator<Item = (&P, &Q)> {
        let side = if is_bid { &self.bids } else { &self.asks };
        side.iter()
    }

    /// Resting quantity at one price level, or `None` when the level is absent.
    pub fn level_qty(&self, is_bid: bool, price: P) -> Option<Q> {
        let side = if is_bid { &self.bids } else { &self.asks };
        side.get(&price).cloned()
    }

    /// Prices resting on one side within `[lo, hi]` inclusive.
    pub fn prices_in_range(&self, is_bid: bool, lo: P, hi: P) -> Vec<P> {
        let side = if is_bid { &self.bids } else { &self.asks };
        side.range(lo..=hi).map(|(p, _)| p.clone()).collect()
    }

    /// Best bid: highest price on the bid side.
    pub fn best_bid(&self) -> Option<(P, Q)> {
        self.bids
            .iter()
            .next_back()
            .map(|(p, q)| (p.clone(), q.clone()))
    }

    /// Best ask: lowest price on the ask side.
    pub fn best_ask(&self) -> Option<(P, Q)> {
        self.asks.iter().next().map(|(p, q)| (p.clone(), q.clone()))
    }

    /// Top N bid levels in descending price order (best first).
    pub fn top_n_bids(&self, n: usize) -> Vec<(P, Q)> {
        self.bids
            .iter()
            .rev()
            .take(n)
            .map(|(p, q)| (p.clone(), q.clone()))
            .collect()
    }

    /// The level `index` places from the best on one side (0 is the best),
    /// read without copying the side.
    pub fn nth_level(&self, is_bid: bool, index: usize) -> Option<(&P, &Q)> {
        if is_bid {
            self.bids.iter().rev().nth(index)
        } else {
            self.asks.iter().nth(index)
        }
    }

    /// Top N bid levels in descending price order (best first), borrowed so a
    /// caller that only reads them copies none.
    pub fn top_bid_levels(&self, n: usize) -> impl Iterator<Item = (&P, &Q)> {
        self.bids.iter().rev().take(n)
    }

    /// Top N ask levels in ascending price order (best first), borrowed.
    pub fn top_ask_levels(&self, n: usize) -> impl Iterator<Item = (&P, &Q)> {
        self.asks.iter().take(n)
    }

    /// Top N ask levels in ascending price order (best first).
    pub fn top_n_asks(&self, n: usize) -> Vec<(P, Q)> {
        self.asks
            .iter()
            .take(n)
            .map(|(p, q)| (p.clone(), q.clone()))
            .collect()
    }

    /// Snapshot every resting level without price grouping or truncation.
    pub fn snapshot(&self) -> BookSnapshot<P, Q> {
        self.top_levels(self.bid_depth().max(self.ask_depth()))
    }

    /// Snapshot at most `levels_per_side` native levels from each side.
    /// No publication depth is chosen by the book itself.
    pub fn top_levels(&self, levels_per_side: usize) -> BookSnapshot<P, Q> {
        BookSnapshot {
            bids: self.top_n_bids(levels_per_side).into_boxed_slice(),
            asks: self.top_n_asks(levels_per_side).into_boxed_slice(),
        }
    }

    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }
}
