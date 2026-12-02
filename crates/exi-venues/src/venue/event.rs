use exi_contract::v1;

use crate::UnsequencedMarketEvent;

use super::{
    RawVenueFrame, SourceSequence, VenueDecodeError, VenueEventDraft, VenueEventDraftError,
};

#[allow(clippy::too_many_arguments)]
pub fn build_ws_event(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    family: v1::EventFamily,
    parameters: v1::FeedParameters,
    source_channel: Option<v1::SourceChannel>,
    payload: v1::normalized_event_payload::Payload,
    source_timestamps: &[v1::Timestamp],
    source_sequence: Option<SourceSequence>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    build_source_event(
        frame,
        symbol,
        family,
        parameters,
        v1::SourceKind::Websocket,
        source_channel,
        payload,
        source_timestamps,
        source_sequence,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_source_event(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    family: v1::EventFamily,
    parameters: v1::FeedParameters,
    source_kind: v1::SourceKind,
    source_channel: Option<v1::SourceChannel>,
    payload: v1::normalized_event_payload::Payload,
    source_timestamps: &[v1::Timestamp],
    source_sequence: Option<SourceSequence>,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let feed_key = frame_feed_key(frame, symbol, family, parameters)?;
    let mut draft = VenueEventDraft::new(
        feed_key,
        source_kind,
        source_channel,
        frame.connection_epoch(),
        frame.receive_timestamp().clone(),
        v1::NormalizedEventPayload {
            payload: Some(payload),
        },
    )
    .map_err(map_draft_error)?;
    if let Some(source_sequence) = source_sequence {
        draft = draft.with_source_sequence(source_sequence);
    }
    for timestamp in source_timestamps {
        draft = draft
            .with_source_timestamp(timestamp.clone())
            .map_err(map_draft_error)?;
    }
    draft.build().map_err(map_draft_error)
}

/// The feed key an event of this frame's venue and market carries.
pub fn frame_feed_key(
    frame: &RawVenueFrame<'_>,
    symbol: String,
    family: v1::EventFamily,
    parameters: v1::FeedParameters,
) -> Result<v1::FeedKey, VenueDecodeError> {
    let _venue = venue_name(frame.venue())?;
    let _market = market_name(frame.market_type())?;
    Ok(v1::FeedKey {
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: exi_contract::format_instrument_id(
                frame.venue(),
                frame.market_type(),
                &symbol,
            ),
            venue: frame.venue() as i32,
            market_type: frame.market_type() as i32,
            venue_symbol: symbol,
        }),
        family: family as i32,
        parameters: Some(parameters),
    })
}

pub fn source_timestamp(epoch_ms: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

pub fn empty_parameters() -> v1::FeedParameters {
    v1::FeedParameters {
        depth_extent: None,

        depth_levels: None,
        interval: None,
        aggregation_cadence: None,
        snapshot_cadence: None,
    }
}

pub fn interval_parameters(interval: &str) -> v1::FeedParameters {
    v1::FeedParameters {
        interval: Some(interval.to_owned()),
        ..empty_parameters()
    }
}

pub fn depth_parameters(levels: u32) -> v1::FeedParameters {
    v1::FeedParameters {
        depth_levels: Some(levels),
        ..empty_parameters()
    }
}

pub fn source_sequence(
    first: u64,
    last: u64,
    previous: Option<u64>,
) -> Result<SourceSequence, VenueDecodeError> {
    SourceSequence::new(first, last, previous).map_err(|_| VenueDecodeError::InvalidSourceSequence)
}

pub fn source_sequence_inclusive_zero(
    first: u64,
    last: u64,
    previous: Option<u64>,
) -> Result<SourceSequence, VenueDecodeError> {
    SourceSequence::new_inclusive_zero(first, last, previous)
        .map_err(|_| VenueDecodeError::InvalidSourceSequence)
}

fn venue_name(venue: v1::ExiVenue) -> Result<&'static str, VenueDecodeError> {
    crate::venue::venue_token(venue).ok_or(VenueDecodeError::MalformedFrame("unspecified venue"))
}

fn market_name(market: v1::MarketType) -> Result<&'static str, VenueDecodeError> {
    match market {
        v1::MarketType::Spot => Ok("spot"),
        v1::MarketType::Futures => Ok("futures"),
        v1::MarketType::Unspecified => Err(VenueDecodeError::MalformedFrame("unspecified market")),
    }
}

fn map_draft_error(error: VenueEventDraftError) -> VenueDecodeError {
    match error {
        VenueEventDraftError::Contract(error) => VenueDecodeError::Contract(error),
        VenueEventDraftError::ZeroConnectionEpoch => VenueDecodeError::ZeroConnectionEpoch,
        VenueEventDraftError::InvalidSourceSequence => VenueDecodeError::InvalidSourceSequence,
        VenueEventDraftError::InvalidSourceTimestamp => {
            VenueDecodeError::MalformedFrame("invalid source timestamp")
        }
        VenueEventDraftError::MarketStream(_) => {
            VenueDecodeError::MalformedFrame("invalid normalized event")
        }
    }
}
