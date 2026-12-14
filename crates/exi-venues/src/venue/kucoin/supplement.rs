use super::catalog::instrument_for_wire;
use super::public::{flexible_i64, flexible_u64, required_object, required_string};
use super::ws::depth_levels;
use crate::venue::{
    build_source_event, depth_parameters, parse_venue_decimal, raw_object_field, source_sequence,
    RawObject, RawVenueFrame, VenueDecodeError,
};
use crate::UnsequencedMarketEvent;
use exi_contract::v1;
use serde_json::value::RawValue;
use serde_json::Value;

#[derive(Debug, Default)]
pub struct KucoinSupplementDecoder;

impl KucoinSupplementDecoder {
    /// Decode a REST depth seed: the spot UTA full-depth answer,
    /// `GET /api/ua/v2/market/orderbook?tradeType=SPOT&symbol=…&limit=FULL`,
    /// or the futures `GET /api/v1/level2/snapshot`. The UTA answer states an
    /// integer `sequence`, rows `[price, size]` with no sequence of their own,
    /// and no time at all.
    pub fn decode_depth_snapshot(
        &mut self,
        frame: RawVenueFrame<'_>,
        requested_symbol: &str,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Kucoin {
            return Err(VenueDecodeError::MalformedFrame(
                "KuCoin supplement received another venue",
            ));
        }
        let root: Value = serde_json::from_slice(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid KuCoin depth snapshot JSON"))?;
        let root = root.as_object().ok_or(VenueDecodeError::MalformedFrame(
            "KuCoin depth snapshot must be an object",
        ))?;
        if required_string(root, "code")? != "200000" {
            return Err(VenueDecodeError::MalformedFrame(
                "KuCoin depth snapshot reports an upstream failure",
            ));
        }
        let data = required_object(root, "data")?;
        let raw_root: RawObject = serde_json::from_slice(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid KuCoin depth snapshot JSON"))?;
        let raw_data = raw_object_field(&raw_root, "data")?;
        let wire_symbol = match frame.market_type() {
            v1::MarketType::Spot => requested_symbol.to_owned(),
            v1::MarketType::Futures => required_string(data, "symbol")?,
            v1::MarketType::Unspecified => unreachable!(),
        };
        let metadata = instrument_for_wire(frame.market_type(), &wire_symbol)
            .map_err(|_| VenueDecodeError::MalformedFrame("KuCoin catalog unavailable"))?
            .ok_or(VenueDecodeError::MalformedFrame(
                "KuCoin snapshot instrument absent from catalog",
            ))?;
        if metadata.canonical_symbol != requested_symbol {
            return Err(VenueDecodeError::MalformedFrame(
                "KuCoin depth snapshot symbol mismatch",
            ));
        }
        let sequence = flexible_u64(data, "sequence")?;
        // The UTA full-depth answer states no time, so the seed carries none
        // and the book states EXI's own observation time; the futures snapshot
        // states its nanosecond `ts`.
        let source_timestamp = match frame.market_type() {
            v1::MarketType::Spot => None,
            v1::MarketType::Futures => Some(timestamp(
                flexible_i64(data, "ts")?,
                v1::TimeUnit::Nanoseconds,
            )?),
            v1::MarketType::Unspecified => unreachable!(),
        };
        Ok(vec![build_source_event(
            &frame,
            metadata.canonical_symbol.clone(),
            v1::EventFamily::DepthSnapshot,
            depth_parameters(depth_levels(frame.market_type())),
            v1::SourceKind::RestPoll,
            Some(v1::SourceChannel::KucoinBooks),
            v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
                bid_levels: ladder(&raw_data, "bids", &metadata, frame.market_type())?,
                ask_levels: ladder(&raw_data, "asks", &metadata, frame.market_type())?,
            }),
            source_timestamp.as_slice(),
            Some(source_sequence(sequence, sequence, None)?),
        )?])
    }
}

fn ladder(
    map: &RawObject,
    field: &'static str,
    metadata: &super::catalog::KucoinInstrument,
    market_type: v1::MarketType,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let rows: Vec<Vec<Box<RawValue>>> = serde_json::from_str(
        map.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get(),
    )
    .map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "array of price and quantity arrays",
    })?;
    // The spot seed is the venue's whole book, so it drops no row. The futures
    // snapshot keeps the declared depth.
    let kept = match market_type {
        v1::MarketType::Spot => usize::MAX,
        v1::MarketType::Futures => depth_levels(market_type) as usize,
        v1::MarketType::Unspecified => unreachable!(),
    };
    rows.into_iter()
        .take(kept)
        .map(|row| {
            if row.len() < 2 {
                return Err(VenueDecodeError::MissingField("depth level quantity"));
            }
            let price = parse_venue_decimal(row[0].get().as_bytes()).map_err(|error| {
                VenueDecodeError::InvalidDecimal {
                    field,
                    message: error.to_string(),
                }
            })?;
            let wire_quantity = parse_venue_decimal(row[1].get().as_bytes()).map_err(|error| {
                VenueDecodeError::InvalidDecimal {
                    field,
                    message: error.to_string(),
                }
            })?;
            let quantity = metadata.base_quantity(&wire_quantity).map_err(|error| {
                VenueDecodeError::InvalidDecimal {
                    field,
                    message: error.to_string(),
                }
            })?;
            Ok(v1::DepthLevel {
                price: Some(price),
                quantity: Some(quantity),
                source_sequence: None,
            })
        })
        .collect()
}

fn timestamp(value: i64, unit: v1::TimeUnit) -> Result<v1::Timestamp, VenueDecodeError> {
    if value < 0 {
        return Err(VenueDecodeError::MalformedFrame(
            "KuCoin snapshot timestamp is negative",
        ));
    }
    Ok(v1::Timestamp {
        epoch_value: value,
        unit: unit as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}
