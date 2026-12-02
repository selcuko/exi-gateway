use exi_contract::v1;
use serde::Deserialize;
use serde_json::Value;

use crate::venue::{RawVenueFrame, VenueDecodeError};
use crate::UnsequencedMarketEvent;

use crate::venue::{
    build_source_event, decimal_text, depth_parameters, empty_parameters, interval_parameters,
    ladder, source_sequence, source_timestamp, RawObject,
};

#[derive(Debug, Clone, Copy)]
pub struct BinanceRestSupplement<'a> {
    pub family: v1::EventFamily,
    pub venue_symbol: &'a str,
    pub interval: Option<&'a str>,
    /// The depth product a snapshot read seeds.
    pub depth_levels: Option<u32>,
}

#[derive(Debug, Default)]
pub struct BinanceSupplementDecoder;

impl BinanceSupplementDecoder {
    pub fn decode(
        &mut self,
        frame: RawVenueFrame<'_>,
        supplement: BinanceRestSupplement<'_>,
    ) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
        if frame.venue() != v1::ExiVenue::Binance {
            return Err(VenueDecodeError::MalformedFrame(
                "Binance public supplement received another venue",
            ));
        }
        match supplement.family {
            v1::EventFamily::DepthSnapshot => decode_depth_snapshot(
                &frame,
                supplement.venue_symbol,
                supplement
                    .depth_levels
                    .ok_or(VenueDecodeError::MissingField("depth_levels"))?,
            ),
            _ if frame.market_type() != v1::MarketType::Futures => {
                Err(VenueDecodeError::MalformedFrame(
                    "Binance metric supplements require the futures scope",
                ))
            }
            v1::EventFamily::OpenInterest => decode_open_interest(&frame, supplement.venue_symbol),
            v1::EventFamily::TakerVolume => decode_taker_volume(
                &frame,
                supplement.venue_symbol,
                required_interval(supplement.interval)?,
            ),
            v1::EventFamily::LongShortRatio => decode_long_short_ratio(
                &frame,
                supplement.venue_symbol,
                required_interval(supplement.interval)?,
                v1::EventFamily::LongShortRatio,
            ),
            v1::EventFamily::TopTraderRatio => decode_long_short_ratio(
                &frame,
                supplement.venue_symbol,
                required_interval(supplement.interval)?,
                v1::EventFamily::TopTraderRatio,
            ),
            v1::EventFamily::OiHistory => decode_oi_history(
                &frame,
                supplement.venue_symbol,
                required_interval(supplement.interval)?,
            ),
            _ => Err(VenueDecodeError::UnsupportedChannel),
        }
    }
}

fn decode_depth_snapshot(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    depth_levels: u32,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let payload: Value = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance depth snapshot JSON"))?;
    let payload = payload.as_object().ok_or(VenueDecodeError::MalformedFrame(
        "Binance depth snapshot must be an object",
    ))?;
    let raw_payload: RawObject = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance depth snapshot JSON"))?;
    let last_update_id = payload.get("lastUpdateId").and_then(Value::as_u64).ok_or(
        VenueDecodeError::MalformedFrame("Binance depth snapshot is missing lastUpdateId"),
    )?;
    // Futures answers carry the venue's message-output and transaction times;
    // spot answers carry no venue time at all.
    let source_ms = payload
        .get("E")
        .or_else(|| payload.get("T"))
        .and_then(Value::as_i64);
    Ok(vec![build_source_event(
        frame,
        symbol.to_owned(),
        v1::EventFamily::DepthSnapshot,
        depth_parameters(depth_levels),
        v1::SourceKind::RestPoll,
        None,
        v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels: ladder(&raw_payload, "bids")?,
            ask_levels: ladder(&raw_payload, "asks")?,
        }),
        &source_ms
            .map(|value| source_timestamp(value, v1::TimestampKind::SourceEvent))
            .into_iter()
            .collect::<Vec<_>>(),
        Some(source_sequence(last_update_id, last_update_id, None)?),
    )?])
}

#[derive(Debug, Deserialize)]
struct OpenInterestResponse {
    #[serde(rename = "openInterest")]
    open_interest: String,
    symbol: String,
    time: i64,
}

fn decode_open_interest(
    frame: &RawVenueFrame<'_>,
    requested_symbol: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let response: OpenInterestResponse = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance open-interest JSON"))?;
    if response.symbol != requested_symbol {
        return Err(VenueDecodeError::MalformedFrame(
            "Binance open-interest response symbol mismatch",
        ));
    }
    Ok(vec![build_source_event(
        frame,
        response.symbol,
        v1::EventFamily::OpenInterest,
        empty_parameters(),
        v1::SourceKind::RestPoll,
        None,
        v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
            open_interest_usd: None,
            open_interest: Some(decimal_text(&response.open_interest, "openInterest")?),
            open_interest_quote: None,
        }),
        &[source_timestamp(
            response.time,
            v1::TimestampKind::SourceEvent,
        )],
        None,
    )?])
}

#[derive(Debug, Deserialize)]
struct TakerVolumeRow {
    #[serde(rename = "buyVol")]
    buy_volume: String,
    #[serde(rename = "sellVol")]
    sell_volume: String,
    timestamp: i64,
}

fn decode_taker_volume(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    interval: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let rows: Vec<TakerVolumeRow> = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance taker-volume JSON"))?;
    rows.into_iter()
        .map(|row| {
            build_source_event(
                frame,
                symbol.to_owned(),
                v1::EventFamily::TakerVolume,
                interval_parameters(interval),
                v1::SourceKind::RestPoll,
                None,
                v1::normalized_event_payload::Payload::TakerVolume(v1::TakerVolumePayload {
                    buy_volume: Some(decimal_text(&row.buy_volume, "buyVol")?),
                    sell_volume: Some(decimal_text(&row.sell_volume, "sellVol")?),
                }),
                &[source_timestamp(
                    row.timestamp,
                    v1::TimestampKind::SourceEvent,
                )],
                None,
            )
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct LongShortRatioRow {
    #[serde(rename = "longShortRatio")]
    ratio: String,
    #[serde(rename = "longAccount")]
    long_account: String,
    #[serde(rename = "shortAccount")]
    short_account: String,
    timestamp: i64,
}

fn decode_long_short_ratio(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    interval: &str,
    family: v1::EventFamily,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let rows: Vec<LongShortRatioRow> = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance ratio JSON"))?;
    rows.into_iter()
        .map(|row| {
            let payload = match family {
                v1::EventFamily::LongShortRatio => {
                    v1::normalized_event_payload::Payload::LongShortRatio(
                        v1::LongShortRatioPayload {
                            ratio: Some(decimal_text(&row.ratio, "longShortRatio")?),
                            long_account_percentage: Some(decimal_text(
                                &row.long_account,
                                "longAccount",
                            )?),
                            short_account_percentage: Some(decimal_text(
                                &row.short_account,
                                "shortAccount",
                            )?),
                            ratio_origin: None,
                            shares_origin: None,
                        },
                    )
                }
                v1::EventFamily::TopTraderRatio => {
                    v1::normalized_event_payload::Payload::TopTraderRatio(
                        v1::TopTraderRatioPayload {
                            ratio: Some(decimal_text(&row.ratio, "longShortRatio")?),
                            long_account_percentage: Some(decimal_text(
                                &row.long_account,
                                "longAccount",
                            )?),
                            short_account_percentage: Some(decimal_text(
                                &row.short_account,
                                "shortAccount",
                            )?),
                            ratio_origin: None,
                            shares_origin: None,
                        },
                    )
                }
                _ => return Err(VenueDecodeError::UnsupportedChannel),
            };
            build_source_event(
                frame,
                symbol.to_owned(),
                family,
                interval_parameters(interval),
                v1::SourceKind::RestPoll,
                None,
                payload,
                &[source_timestamp(
                    row.timestamp,
                    v1::TimestampKind::SourceEvent,
                )],
                None,
            )
        })
        .collect()
}

#[derive(Debug, Deserialize)]
struct OpenInterestHistoryRow {
    #[serde(rename = "sumOpenInterest")]
    open_interest: String,
    #[serde(rename = "sumOpenInterestValue")]
    open_interest_quote: String,
    timestamp: i64,
}

fn decode_oi_history(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    interval: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    let rows: Vec<OpenInterestHistoryRow> = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Binance OI-history JSON"))?;
    rows.into_iter()
        .map(|row| {
            build_source_event(
                frame,
                symbol.to_owned(),
                v1::EventFamily::OiHistory,
                interval_parameters(interval),
                v1::SourceKind::RestPoll,
                None,
                v1::normalized_event_payload::Payload::OiHistory(v1::OiHistoryPayload {
                    open_interest_usd: None,
                    interval: interval.to_owned(),
                    open_interest: Some(decimal_text(&row.open_interest, "sumOpenInterest")?),
                    open_interest_quote: Some(decimal_text(
                        &row.open_interest_quote,
                        "sumOpenInterestValue",
                    )?),
                    open_interest_quote_origin: None,
                }),
                &[source_timestamp(
                    row.timestamp,
                    v1::TimestampKind::SourceEvent,
                )],
                None,
            )
        })
        .collect()
}

fn required_interval(interval: Option<&str>) -> Result<&str, VenueDecodeError> {
    interval
        .filter(|value| !value.trim().is_empty())
        .ok_or(VenueDecodeError::MissingField("interval"))
}
