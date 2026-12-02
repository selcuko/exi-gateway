//! MEXC's REST depth seed. The deep depth product joins the venue's one delta
//! stream to a REST snapshot; the 20-level product keeps its WebSocket snapshot.

use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, depth_parameters, ladder, raw_object_field, source_sequence,
    source_timestamp, RawObject, RawVenueFrame, VenueDecodeError,
};
use crate::{UnsequencedMarketEvent, VenueEndpoints};
use exi_contract::{v1, validate_public_feed_parameters, DepthAcquisition, ValidateContract};
use serde_json::Value;

impl SupplementVenue for super::Adapter {
    fn plan(
        &self,
        endpoints: &VenueEndpoints,
        feed: v1::FeedKey,
        connection_epoch: u64,
        _now_ms: i64,
    ) -> Result<SupplementRequest, SupplementError> {
        let admission =
            validate_public_feed_parameters(&feed).map_err(|_| SupplementError::UnsupportedFeed)?;
        let transport = admission.transport_parameters();
        if admission.family() != v1::EventFamily::DepthSnapshot
            || transport.depth_acquisition() != Some(DepthAcquisition::RestSeed)
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let levels = transport
            .depth_levels()
            .expect("admitted depth seed always declares levels")
            .to_string();
        let market_type = admission.market_type();
        let mut url = match market_type {
            v1::MarketType::Spot => {
                let mut url = endpoints.spot_rest.clone();
                url.set_path("/api/v3/depth");
                url.query_pairs_mut()
                    .clear()
                    .append_pair("symbol", admission.venue_symbol());
                url
            }
            v1::MarketType::Futures => {
                let wire_symbol = super::mexc_futures_wire_symbol(admission.venue_symbol())
                    .ok_or(SupplementError::UnsupportedFeed)?;
                let mut url = endpoints.futures_rest.clone();
                url.set_path(&format!("/api/v1/contract/depth/{wire_symbol}"));
                url.query_pairs_mut().clear();
                url
            }
            v1::MarketType::Unspecified => return Err(SupplementError::UnsupportedFeed),
        };
        url.query_pairs_mut().append_pair("limit", &levels);
        // Spot `/api/v3/depth` costs 1 IP weight; a futures depth read is one
        // of the 20 requests MEXC admits per 2 seconds.
        Ok(SupplementRequest {
            venue: v1::ExiVenue::Mexc,
            market_type,
            url,
            feed_keys: vec![feed],
            connection_epoch,
            weight: 1,
            companion: None,
        })
    }

    fn depth_snapshot_feed(
        &self,
        delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        delta_feed.validate_contract()?;
        let admission = validate_public_feed_parameters(delta_feed)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if admission.venue() != v1::ExiVenue::Mexc
            || admission.family() != v1::EventFamily::DepthDelta
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let mut snapshot_feed = delta_feed.clone();
        snapshot_feed.family = v1::EventFamily::DepthSnapshot as i32;
        let seed = validate_public_feed_parameters(&snapshot_feed)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if seed.transport_parameters().depth_acquisition() != Some(DepthAcquisition::RestSeed) {
            return Err(SupplementError::UnsupportedFeed);
        }
        Ok(snapshot_feed)
    }

    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        _companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        if feed.family != v1::EventFamily::DepthSnapshot as i32 {
            return Err(SupplementError::UnsupportedFeed);
        }
        let instrument = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument");
        let levels = feed
            .parameters
            .as_ref()
            .and_then(|parameters| parameters.depth_levels)
            .expect("validated depth seed always declares levels");
        decode_depth_snapshot(&frame, &instrument.venue_symbol, levels).map_err(Into::into)
    }
}

fn decode_depth_snapshot(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    depth_levels: u32,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    if frame.venue() != v1::ExiVenue::Mexc {
        return Err(VenueDecodeError::MalformedFrame(
            "MEXC depth snapshot received another venue",
        ));
    }
    let root: Value = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid MEXC depth snapshot JSON"))?;
    let raw_root: RawObject = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid MEXC depth snapshot JSON"))?;
    let (book, raw_book, sequence_field, contract) = match frame.market_type() {
        // A spot answer carries no venue time.
        v1::MarketType::Spot => (root, raw_root, "lastUpdateId", None),
        v1::MarketType::Futures => {
            let native_symbol = super::mexc_futures_wire_symbol(symbol).ok_or(
                VenueDecodeError::MalformedFrame("MEXC futures symbol is not a USDT contract"),
            )?;
            let contract = super::futures_contract(&native_symbol)?;
            if root.get("success") != Some(&Value::Bool(true)) {
                return Err(VenueDecodeError::MalformedFrame(
                    "MEXC futures depth snapshot reports a failure",
                ));
            }
            let data = root
                .get("data")
                .cloned()
                .ok_or(VenueDecodeError::MissingField("data"))?;
            (
                data,
                raw_object_field(&raw_root, "data")?,
                "version",
                Some(contract),
            )
        }
        v1::MarketType::Unspecified => {
            return Err(VenueDecodeError::MalformedFrame(
                "MEXC depth snapshot has no market",
            ))
        }
    };
    let sequence = book
        .get(sequence_field)
        .and_then(Value::as_u64)
        .ok_or(VenueDecodeError::MissingField("depth snapshot sequence"))?;
    let timestamps = book
        .get("timestamp")
        .and_then(Value::as_i64)
        .map(|value| source_timestamp(value, v1::TimestampKind::SourceEvent))
        .into_iter()
        .collect::<Vec<_>>();
    let mut bid_levels = ladder(&raw_book, "bids")?;
    let mut ask_levels = ladder(&raw_book, "asks")?;
    if let Some(contract) = &contract {
        bid_levels = super::base_ladder(contract, bid_levels, "bids")?;
        ask_levels = super::base_ladder(contract, ask_levels, "asks")?;
    }
    Ok(vec![build_source_event(
        frame,
        symbol.to_owned(),
        v1::EventFamily::DepthSnapshot,
        depth_parameters(depth_levels),
        v1::SourceKind::RestPoll,
        None,
        v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels,
            ask_levels,
        }),
        &timestamps,
        Some(source_sequence(sequence, sequence, None)?),
    )?])
}
