//! Exact reconstruction and coverage for sources whose decoder does not
//! already maintain a native ladder. The relay passes every venue delta and
//! snapshot unchanged; joining a delta chain to its snapshot happens here.

use crate::depth_sequence::{source_sequence_broke, stale_delta};
use exi_contract::orderbook::{BookUpdateError, OrderBook};
use exi_contract::wire_decimal::WireDecimal;
use exi_contract::{v1, ContractValidationError, ValidateContract};
use std::collections::VecDeque;
use thiserror::Error;

/// Deltas one book holds while it waits for a snapshot to join them to.
const JOIN_BUFFER_DELTAS: usize = 1_024;

pub(crate) use exi_venues::venue::public_seam::BookSourceDepth as SourceDepth;

#[derive(Debug, Error)]
pub(crate) enum BookSourceError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Ladder(Box<BookUpdateError<WireDecimal, WireDecimal>>),
    #[error("book delta arrived before a usable snapshot")]
    SnapshotRequired,
    #[error("book update crossed a connection epoch")]
    ConnectionChanged,
    #[error("book source sequence is discontinuous")]
    SourceGap,
    #[error("book's proved {0} region has been exhausted")]
    CoverageExhausted(&'static str),
    #[error("selected book source received a different instrument")]
    InstrumentChanged,
    #[error("selected book source received a non-depth event")]
    WrongFamily,
}

impl From<BookUpdateError<WireDecimal, WireDecimal>> for BookSourceError {
    fn from(error: BookUpdateError<WireDecimal, WireDecimal>) -> Self {
        Self::Ladder(Box::new(error))
    }
}

pub(crate) struct SourceBook {
    instrument: v1::InstrumentIdentity,
    depth: SourceDepth,
    levels: OrderBook<WireDecimal, WireDecimal>,
    coverage: Option<v1::BookCoverage>,
    connection_epoch: Option<u64>,
    last_source_sequence: Option<u64>,
    last_delta_source_sequence: Option<u64>,
    needs_snapshot: bool,
    /// Deltas of the newest connection received while no snapshot anchors
    /// the book, oldest first.
    waiting: VecDeque<v1::NormalizedMarketEvent>,
}

impl SourceBook {
    pub(crate) fn new(instrument: v1::InstrumentIdentity, depth: SourceDepth) -> Self {
        Self {
            instrument,
            depth,
            levels: OrderBook::default(),
            coverage: None,
            connection_epoch: None,
            last_source_sequence: None,
            last_delta_source_sequence: None,
            needs_snapshot: true,
            waiting: VecDeque::new(),
        }
    }

    pub(crate) fn invalidate(&mut self) {
        self.needs_snapshot = true;
    }

    pub(crate) fn observe(
        &mut self,
        event: &v1::NormalizedMarketEvent,
        feed_key: &v1::FeedKey,
        observed_at: v1::Timestamp,
        resync_count: u64,
    ) -> Result<Option<v1::BookSnapshot>, BookSourceError> {
        if feed_key.instrument.as_ref() != Some(&self.instrument) {
            return Err(BookSourceError::InstrumentChanged);
        }
        // An old transport's queued suffix cannot restore its source point.
        if self
            .connection_epoch
            .is_some_and(|epoch| event.connection_epoch < epoch)
        {
            return Ok(None);
        }
        let payload = event
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref());
        match payload {
            Some(v1::normalized_event_payload::Payload::DepthSnapshot(snapshot)) => {
                // A snapshot beside a continuous chain is an observation. It
                // neither rewinds nor discards deeper held prices.
                if !self.needs_snapshot
                    && self.connection_epoch == Some(event.connection_epoch)
                    && matches!(self.depth, SourceDepth::Seeded(_))
                {
                    return Ok(None);
                }
                let bids = exact_levels(&snapshot.bid_levels, None)?;
                let asks = exact_levels(&snapshot.ask_levels, None)?;
                let depth = self.depth;
                let mut accepted_coverage = None;
                self.levels
                    .try_apply_snapshot(&bids, &asks, retained_depth(depth), |levels| {
                        let coverage = coverage_for_snapshot(levels, depth)?;
                        require_covered_best(levels, &coverage)?;
                        accepted_coverage = Some(coverage);
                        Ok::<(), BookSourceError>(())
                    })?;
                self.coverage = accepted_coverage;
                self.last_delta_source_sequence = None;
                self.needs_snapshot = false;
                self.connection_epoch = Some(event.connection_epoch);
                self.last_source_sequence = event.source_sequence_last;
                self.join_waiting(event)?;
                Ok(Some(self.snapshot(event, observed_at, resync_count)))
            }
            Some(v1::normalized_event_payload::Payload::DepthDelta(_)) => {
                if self.needs_snapshot || self.connection_epoch != Some(event.connection_epoch) {
                    let connection_changed = !self.needs_snapshot;
                    self.invalidate();
                    self.wait_for_snapshot(event);
                    return if connection_changed {
                        Err(BookSourceError::ConnectionChanged)
                    } else {
                        Ok(None)
                    };
                }
                match self.apply_delta(event) {
                    Ok(true) => Ok(Some(self.snapshot(event, observed_at, resync_count))),
                    Ok(false) => Ok(None),
                    Err(BookSourceError::SourceGap) => {
                        // The delta that broke the chain is the first one the
                        // next snapshot may need.
                        self.wait_for_snapshot(event);
                        Err(BookSourceError::SourceGap)
                    }
                    Err(error) => Err(error),
                }
            }
            _ => Err(BookSourceError::WrongFamily),
        }
    }

    /// Hold a delta until a snapshot of its connection arrives. A newer
    /// connection's delta starts the wait again; the oldest delta leaves first
    /// when the buffer is full, and the join reports a gap if it was needed.
    fn wait_for_snapshot(&mut self, event: &v1::NormalizedMarketEvent) {
        if self
            .waiting
            .back()
            .is_some_and(|last| last.connection_epoch != event.connection_epoch)
        {
            self.waiting.clear();
        }
        if self.waiting.len() == JOIN_BUFFER_DELTAS {
            self.waiting.pop_front();
        }
        self.waiting.push_back(event.clone());
    }

    /// Apply the waiting deltas of the snapshot's connection that follow it.
    fn join_waiting(
        &mut self,
        snapshot: &v1::NormalizedMarketEvent,
    ) -> Result<(), BookSourceError> {
        let mut waiting = std::mem::take(&mut self.waiting);
        while let Some(delta) = waiting.pop_front() {
            if delta.connection_epoch != snapshot.connection_epoch
                || snapshot
                    .source_sequence_last
                    .zip(delta.source_sequence_last)
                    .is_some_and(|(snapshot, delta)| delta <= snapshot)
            {
                continue;
            }
            if let Err(error) = self.apply_delta(&delta) {
                // The snapshot does not join these deltas; they wait for the
                // next one, starting with the delta that broke.
                if matches!(error, BookSourceError::SourceGap) {
                    waiting.push_front(delta);
                    self.waiting = waiting;
                }
                return Err(error);
            }
        }
        Ok(())
    }

    /// Apply one delta to the anchored chain. Returns false for a stale delta.
    fn apply_delta(&mut self, event: &v1::NormalizedMarketEvent) -> Result<bool, BookSourceError> {
        let Some(v1::normalized_event_payload::Payload::DepthDelta(delta)) = event
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref())
        else {
            return Err(BookSourceError::WrongFamily);
        };
        // A sequenced event's message holds no feed key. Every event this
        // book takes is of its instrument, which names the venue's rules.
        if stale_delta(
            self.last_source_sequence,
            self.last_delta_source_sequence.is_none(),
            &self.instrument,
            event,
        ) {
            return Ok(false);
        }
        if source_sequence_broke(
            self.last_source_sequence,
            self.last_delta_source_sequence,
            &self.instrument,
            event,
        ) {
            self.invalidate();
            return Err(BookSourceError::SourceGap);
        }
        // The first delta applied after a seed can straddle it. A row that
        // carries its own sequence at or below the seed's is already in the
        // seed, so it does not apply; every later delta is past the seed.
        let seed = if self.last_delta_source_sequence.is_none() {
            self.last_source_sequence
        } else {
            None
        };
        let bids = exact_levels(&delta.bid_levels, seed)?;
        let asks = exact_levels(&delta.ask_levels, seed)?;
        let updates = bids
            .into_iter()
            .map(|(price, quantity)| (true, price, quantity))
            .chain(
                asks.into_iter()
                    .map(|(price, quantity)| (false, price, quantity)),
            );
        let depth = self.depth;
        let mut coverage = self.coverage.clone().expect("seeded book has coverage");
        if let Err(error) = self
            .levels
            .try_apply_deltas(updates, retained_depth(depth), |levels| {
                if !matches!(depth, SourceDepth::Seeded(_)) {
                    coverage = coverage_for_snapshot(levels, depth)?;
                }
                require_covered_best(levels, &coverage)
            })
        {
            self.invalidate();
            return Err(error);
        }
        self.coverage = Some(coverage);
        self.last_delta_source_sequence = event.source_sequence_last;
        self.last_source_sequence = event.source_sequence_last;
        Ok(true)
    }

    /// The snapshot staged for every applied observation.
    ///
    /// The book's levels are exact decimals its intake validated, so the
    /// snapshot needs no validation here; staging checks the header.
    fn snapshot(
        &self,
        event: &v1::NormalizedMarketEvent,
        observed_at: v1::Timestamp,
        resync_count: u64,
    ) -> v1::BookSnapshot {
        v1::BookSnapshot {
            instrument: Some(self.instrument.clone()),
            state: v1::BookState::Current as i32,
            bid_levels: wire_levels(self.levels.top_bid_levels(usize::MAX)),
            ask_levels: wire_levels(self.levels.top_ask_levels(usize::MAX)),
            venue_timestamps: event.source_timestamps.clone(),
            venue_sequence: self.last_source_sequence,
            source_received_at: event.receive_timestamp,
            coverage: self.coverage.clone(),
            problem: None,
            observed_at: Some(observed_at),
            resync_count,
        }
    }
}

fn retained_depth(depth: SourceDepth) -> Option<usize> {
    match depth {
        SourceDepth::Bounded(levels) => Some(levels),
        _ => None,
    }
}

fn exact_levels(
    levels: &[v1::DepthLevel],
    seed: Option<u64>,
) -> Result<Vec<(WireDecimal, WireDecimal)>, BookSourceError> {
    levels
        .iter()
        .filter(|level| {
            !seed.is_some_and(|boundary| {
                level
                    .source_sequence
                    .is_some_and(|sequence| sequence <= boundary)
            })
        })
        .map(|level| {
            let price = level
                .price
                .clone()
                .ok_or(ContractValidationError::MissingField {
                    field: "depth.price",
                })?;
            let quantity = level
                .quantity
                .clone()
                .ok_or(ContractValidationError::MissingField {
                    field: "depth.quantity",
                })?;
            Ok((
                WireDecimal::try_from(price)?,
                WireDecimal::try_from(quantity)?,
            ))
        })
        .collect()
}

pub(crate) fn wire_levels<'a>(
    levels: impl Iterator<Item = (&'a WireDecimal, &'a WireDecimal)>,
) -> Vec<v1::DepthLevel> {
    levels
        .map(|(price, quantity)| v1::DepthLevel {
            price: Some(price.as_wire().clone()),
            quantity: Some(quantity.as_wire().clone()),
            source_sequence: None,
        })
        .collect()
}

pub(crate) fn coverage_for_snapshot(
    levels: &OrderBook<WireDecimal, WireDecimal>,
    depth: SourceDepth,
) -> Result<v1::BookCoverage, BookSourceError> {
    let (bids_complete, asks_complete) = match depth {
        SourceDepth::Complete => (true, true),
        SourceDepth::Bounded(limit) | SourceDepth::Seeded(limit) => {
            (levels.bid_depth() < limit, levels.ask_depth() < limit)
        }
    };
    // A side's boundary level reads in place, so an incomplete book never
    // materializes just to name its floor or ceiling.
    let coverage = v1::BookCoverage {
        bids_complete,
        asks_complete,
        bid_floor: (!bids_complete)
            .then(|| {
                levels
                    .nth_level(true, levels.bid_depth().saturating_sub(1))
                    .map(|(price, _)| price.as_wire().clone())
            })
            .flatten(),
        ask_ceiling: (!asks_complete)
            .then(|| {
                levels
                    .nth_level(false, levels.ask_depth().saturating_sub(1))
                    .map(|(price, _)| price.as_wire().clone())
            })
            .flatten(),
    };
    coverage.validate_contract()?;
    Ok(coverage)
}

fn require_covered_best(
    levels: &OrderBook<WireDecimal, WireDecimal>,
    coverage: &v1::BookCoverage,
) -> Result<(), BookSourceError> {
    if let Some(floor) = &coverage.bid_floor {
        let floor = WireDecimal::try_from(floor.clone())?;
        if levels.best_bid().is_none_or(|(price, _)| price < floor) {
            return Err(BookSourceError::CoverageExhausted("bid"));
        }
    }
    if let Some(ceiling) = &coverage.ask_ceiling {
        let ceiling = WireDecimal::try_from(ceiling.clone())?;
        if levels.best_ask().is_none_or(|(price, _)| price > ceiling) {
            return Err(BookSourceError::CoverageExhausted("ask"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::parse_venue_decimal;

    fn pair(price: &str, quantity: &str) -> (WireDecimal, WireDecimal) {
        let parse = |text: &str| {
            WireDecimal::try_from(parse_venue_decimal(text.as_bytes()).expect("test decimal"))
                .expect("test decimal is a wire decimal")
        };
        (parse(price), parse(quantity))
    }

    #[test]
    fn borrowed_levels_keep_the_best_first_snapshot_bytes() {
        let bids = [pair("10.10", "1.0"), pair("10.2", "2.00")];
        let asks = [pair("10.30", "3.0"), pair("11.0", "4.000")];
        let mut book = OrderBook::default();
        book.apply_snapshot(&bids, &asks);

        let previous = book.snapshot();
        let borrowed_bids = wire_levels(book.top_bid_levels(usize::MAX));
        let borrowed_asks = wire_levels(book.top_ask_levels(usize::MAX));
        let previous_bids = wire_levels(
            previous
                .bids()
                .iter()
                .map(|(price, quantity)| (price, quantity)),
        );
        let previous_asks = wire_levels(
            previous
                .asks()
                .iter()
                .map(|(price, quantity)| (price, quantity)),
        );

        assert_eq!(borrowed_bids, previous_bids);
        assert_eq!(borrowed_asks, previous_asks);
        assert_eq!(
            borrowed_bids[0].price,
            Some(parse_venue_decimal(b"10.2").unwrap())
        );
        assert_eq!(
            borrowed_bids[1].price,
            Some(parse_venue_decimal(b"10.10").unwrap())
        );
        assert_eq!(
            borrowed_asks[0].price,
            Some(parse_venue_decimal(b"10.30").unwrap())
        );
        assert_eq!(
            borrowed_asks[1].price,
            Some(parse_venue_decimal(b"11.0").unwrap())
        );
    }
}
