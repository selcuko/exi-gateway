//! How a venue's depth deltas chain, read by the relay's gap check and by the
//! book. Nothing here drops or reorders an event.

use exi_contract::v1;
use exi_venues::venue::declaration::{DepthContinuity, DepthSequence, StaleDeltaRule};
use exi_venues::venue_registry::find_declaration;

/// Whether this delta of `instrument` fails to continue the chain from the
/// last applied sequence (`last_source_sequence`) and the last delta's
/// sequence.
pub(crate) fn source_sequence_broke(
    last_source_sequence: Option<u64>,
    last_delta_source_sequence: Option<u64>,
    instrument: &v1::InstrumentIdentity,
    event: &v1::NormalizedMarketEvent,
) -> bool {
    let Some(last_source_sequence) = last_source_sequence else {
        return false;
    };
    let source_range = event.source_sequence_first.zip(event.source_sequence_last);
    if depth_rules(instrument).continuity == DepthContinuity::ConnectionOrdered {
        // The session proves continuity across every channel/product envelope.
        // One instrument's subsequence can skip counters. Ordered events in
        // one envelope share its native counter and retain publication order.
        return source_range
            .is_some_and(|(first, last)| first > last || last < last_source_sequence);
    }
    if let Some(last_delta_source_sequence) = last_delta_source_sequence {
        match event.source_sequence_previous {
            Some(previous) if previous != last_delta_source_sequence => return true,
            Some(_) => {}
            None => {
                let Some((first, last)) = source_range else {
                    return false;
                };
                if !sequence_range_bridges(last_delta_source_sequence, first, last) {
                    return true;
                }
            }
        }
    }
    let Some((first, last)) = source_range else {
        return false;
    };
    event.source_sequence_previous != Some(last_source_sequence)
        && !sequence_range_bridges(last_source_sequence, first, last)
}

/// A delta of `instrument` whose last source sequence does not pass the last
/// applied one is stale under the venue's declared rule.
pub(crate) fn stale_delta(
    last_source_sequence: Option<u64>,
    before_first_delta: bool,
    instrument: &v1::InstrumentIdentity,
    event: &v1::NormalizedMarketEvent,
) -> bool {
    let Some(last_source_sequence) = last_source_sequence else {
        return false;
    };
    let applies = match depth_rules(instrument).stale_delta {
        StaleDeltaRule::Never => false,
        StaleDeltaRule::BeforeFirstDelta => before_first_delta,
        StaleDeltaRule::Always => true,
    };
    applies
        && event
            .source_sequence_last
            .is_some_and(|received| received <= last_source_sequence)
}

/// A venue that declares it may move a books sequence counter backwards gets
/// a declared reset only when the same delta proves continuity from both
/// prior source watermarks; every other backwards move remains a gap.
pub(crate) fn declared_sequence_reset(
    last_source_sequence: Option<u64>,
    last_delta_source_sequence: Option<u64>,
    instrument: &v1::InstrumentIdentity,
    event: &v1::NormalizedMarketEvent,
) -> bool {
    if !depth_rules(instrument).declared_reset_on_backwards {
        return false;
    }
    match (
        last_source_sequence,
        last_delta_source_sequence,
        event.source_sequence_previous,
        event.source_sequence_first,
        event.source_sequence_last,
    ) {
        (Some(source), Some(delta), Some(previous), Some(first), Some(last)) => {
            source == previous && delta == previous && first == last && last < previous
        }
        _ => false,
    }
}

/// Whether the instrument's venue sends its WebSocket snapshots on a stream of
/// their own, so a snapshot must not move a continuous delta chain.
pub(crate) fn snapshots_on_own_stream(instrument: &v1::InstrumentIdentity) -> bool {
    depth_rules(instrument).snapshots_on_own_stream
}

/// The declared depth-sequence rules of the instrument's venue and market. The
/// caller names the instrument: a sequenced event holds its feed key apart
/// from the message.
fn depth_rules(instrument: &v1::InstrumentIdentity) -> DepthSequence {
    let market = v1::MarketType::try_from(instrument.market_type).unwrap_or_default();
    v1::ExiVenue::try_from(instrument.venue)
        .ok()
        .and_then(find_declaration)
        .and_then(|declaration| declaration.market(market))
        .map_or(DepthSequence::PLAIN, |market| market.depth)
}

fn sequence_range_bridges(previous: u64, first: u64, last: u64) -> bool {
    previous
        .checked_add(1)
        .is_some_and(|expected| first <= expected && expected <= last)
}
