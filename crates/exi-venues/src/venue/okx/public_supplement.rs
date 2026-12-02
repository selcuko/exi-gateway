//! OKX's REST-polled instrument statistics for USDT swaps: taker volume, the
//! all-account and top-trader long/short account ratios, and open-interest
//! history (`/api/v5/rubik/stat/...`).

use exi_contract::{v1, validate_public_feed_parameters};
use serde_json::Value;

use crate::kline_interval::canonical_chart_kline_interval;
use crate::venue::catalog::CatalogLookup;
use crate::venue::derived::shares_from_ratio;
use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, interval_parameters, parse_venue_decimal, source_timestamp, RawVenueFrame,
    VenueDecodeError,
};
use crate::{UnsequencedMarketEvent, VenueEndpoints};

/// OKX's statistics period for one canonical interval label.
fn native_period(interval: &str) -> Option<&'static str> {
    Some(match interval {
        "5m" => "5m",
        "15m" => "15m",
        "30m" => "30m",
        "1h" => "1H",
        "2h" => "2H",
        "4h" => "4H",
        "6h" => "6Hutc",
        "12h" => "12Hutc",
        "1d" => "1Dutc",
        _ => return None,
    })
}

/// OKX can revise taker-volume rows for several minutes after their period ends.
const TAKER_VOLUME_FINALITY_MARGIN_MS: i64 = 10 * 60 * 1_000;

pub fn taker_volume_period_ms(event: &UnsequencedMarketEvent) -> i64 {
    event
        .contract()
        .source_timestamps
        .iter()
        .find(|timestamp| timestamp.kind == v1::TimestampKind::SourceEvent as i32)
        .expect("OKX taker-volume rows carry their period start")
        .epoch_value
}

/// Keep rows newer than the delivered watermark, oldest period first.
pub fn taker_volume_rows_after(
    events: Vec<UnsequencedMarketEvent>,
    last_delivered_period_ms: Option<i64>,
) -> Vec<UnsequencedMarketEvent> {
    let mut events = events;
    events.sort_by_key(taker_volume_period_ms);
    events
        .into_iter()
        .filter(|event| {
            last_delivered_period_ms.is_none_or(|last| taker_volume_period_ms(event) > last)
        })
        .collect()
}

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
        if admission.venue() != v1::ExiVenue::Okx
            || admission.market_type() != v1::MarketType::Futures
            || !admission.support().rest_supplement
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let period = admission
            .transport_parameters()
            .interval_token()
            .and_then(native_period)
            .ok_or(SupplementError::UnsupportedFeed)?;
        let symbol = admission.venue_symbol();
        let native = match super::catalog::catalog_lookup(v1::MarketType::Futures, symbol)
            .map_err(SupplementError::catalog)?
        {
            CatalogLookup::Present(native) => native,
            CatalogLookup::NotLoaded => {
                return Err(SupplementError::CatalogNotLoaded {
                    venue: "OKX",
                    market: v1::MarketType::Futures.as_str_name(),
                });
            }
            CatalogLookup::Missing => {
                return Err(SupplementError::catalog(
                    super::OkxCatalogError::UnknownInstrument(symbol.to_owned()),
                ));
            }
        };
        let (path, unit, weight) = match admission.family() {
            // `unit=0` states the volumes in the base currency.
            v1::EventFamily::TakerVolume => ("/api/v5/rubik/stat/taker-volume-contract", true, 4),
            v1::EventFamily::LongShortRatio => (
                "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract",
                false,
                4,
            ),
            v1::EventFamily::TopTraderRatio => (
                "/api/v5/rubik/stat/contracts/long-short-account-ratio-contract-top-trader",
                false,
                4,
            ),
            v1::EventFamily::OiHistory => (
                "/api/v5/rubik/stat/contracts/open-interest-history",
                false,
                2,
            ),
            _ => return Err(SupplementError::UnsupportedFeed),
        };
        let period_ms = canonical_chart_kline_interval(
            admission
                .transport_parameters()
                .interval_token()
                .expect("admitted statistics feed has an interval"),
        )
        .and_then(|metadata| metadata.boundary.fixed_duration_ms())
        .ok_or(SupplementError::UnsupportedFeed)?;
        let limit = if admission.family() == v1::EventFamily::TakerVolume {
            // One open row, the margin window, and two eligible periods after one missed poll.
            3 + (TAKER_VOLUME_FINALITY_MARGIN_MS + period_ms - 1) / period_ms
        } else {
            2
        };
        let mut url = endpoints.futures_rest.clone();
        url.set_path(path);
        {
            let mut query = url.query_pairs_mut();
            query
                .clear()
                .append_pair("instId", &native.native_instrument_id)
                .append_pair("period", period);
            if unit {
                query.append_pair("unit", "0");
            }
            query.append_pair("limit", &limit.to_string());
        }
        Ok(SupplementRequest {
            venue: v1::ExiVenue::Okx,
            market_type: v1::MarketType::Futures,
            url,
            feed_keys: vec![feed],
            connection_epoch,
            weight,
            companion: None,
        })
    }

    fn depth_snapshot_feed(
        &self,
        _delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        Err(SupplementError::UnsupportedFeed)
    }

    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        _companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let symbol = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument")
            .venue_symbol
            .clone();
        let interval = feed
            .parameters
            .as_ref()
            .and_then(|parameters| parameters.interval.clone())
            .ok_or(SupplementError::UnsupportedFeed)?;
        let family = v1::EventFamily::try_from(feed.family)
            .expect("validated feed key always has a known family");
        let period_ms = canonical_chart_kline_interval(&interval)
            .and_then(|metadata| metadata.boundary.fixed_duration_ms())
            .ok_or(SupplementError::UnsupportedFeed)?;
        let receive_ms = crate::clock::timestamp_scalar(frame.receive_timestamp()) / 1_000_000;
        let root: Value = serde_json::from_slice(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid OKX JSON"))?;
        if root.get("code").and_then(Value::as_str) != Some("0") {
            return Err(
                VenueDecodeError::MalformedFrame("OKX statistics answer is not code 0").into(),
            );
        }
        let rows = root
            .get("data")
            .and_then(Value::as_array)
            .ok_or(VenueDecodeError::MissingField("data"))?;
        let mut events = Vec::new();
        for position in 0..rows.len() {
            let index = if family == v1::EventFamily::TakerVolume {
                rows.len() - position - 1
            } else {
                position
            };
            let row = &rows[index];
            let values = row.as_array().ok_or(VenueDecodeError::TypeMismatch {
                field: "data[]",
                expected: "array",
            })?;
            let text = |index: usize, name: &'static str| {
                values
                    .get(index)
                    .and_then(Value::as_str)
                    .ok_or(VenueDecodeError::MissingField(name))
            };
            let value = |index: usize, name: &'static str| {
                parse_venue_decimal(text(index, name)?.as_bytes()).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: name,
                        message: error.to_string(),
                    }
                })
            };
            let time_ms: i64 = text(0, "ts")?
                .parse()
                .map_err(|_| VenueDecodeError::MalformedFrame("invalid OKX statistic time"))?;
            // OKX lists the newest period first, and it may still be open.
            let period_end_ms = i128::from(time_ms) + i128::from(period_ms);
            if period_end_ms > receive_ms {
                continue;
            }
            if family == v1::EventFamily::TakerVolume
                && period_end_ms + i128::from(TAKER_VOLUME_FINALITY_MARGIN_MS) > receive_ms
            {
                continue;
            }
            let shares = |ratio: &v1::ExactDecimal| {
                shares_from_ratio(ratio).map_err(|error| VenueDecodeError::InvalidDecimal {
                    field: "longShortAcctRatio",
                    message: error.to_string(),
                })
            };
            let payload = match family {
                // [ts, sellVol, buyVol]
                v1::EventFamily::TakerVolume => {
                    v1::normalized_event_payload::Payload::TakerVolume(v1::TakerVolumePayload {
                        buy_volume: Some(value(2, "buyVol")?),
                        sell_volume: Some(value(1, "sellVol")?),
                    })
                }
                // [ts, longShortAcctRatio]; OKX states no shares.
                v1::EventFamily::LongShortRatio => {
                    let ratio = value(1, "longShortAcctRatio")?;
                    let (long, short) = shares(&ratio)?;
                    v1::normalized_event_payload::Payload::LongShortRatio(
                        v1::LongShortRatioPayload {
                            ratio: Some(ratio),
                            long_account_percentage: Some(long),
                            short_account_percentage: Some(short),
                            ratio_origin: None,
                            shares_origin: Some(v1::ValueOrigin::Derived as i32),
                        },
                    )
                }
                v1::EventFamily::TopTraderRatio => {
                    let ratio = value(1, "longShortAcctRatio")?;
                    let (long, short) = shares(&ratio)?;
                    v1::normalized_event_payload::Payload::TopTraderRatio(
                        v1::TopTraderRatioPayload {
                            ratio: Some(ratio),
                            long_account_percentage: Some(long),
                            short_account_percentage: Some(short),
                            ratio_origin: None,
                            shares_origin: Some(v1::ValueOrigin::Derived as i32),
                        },
                    )
                }
                // [ts, oi (contracts), oiCcy (base), oiUsd]
                v1::EventFamily::OiHistory => {
                    v1::normalized_event_payload::Payload::OiHistory(v1::OiHistoryPayload {
                        open_interest_usd: Some(value(3, "oiUsd")?),
                        interval: interval.clone(),
                        open_interest: Some(value(2, "oiCcy")?),
                        open_interest_quote: None,
                        open_interest_quote_origin: None,
                    })
                }
                _ => return Err(SupplementError::UnsupportedFeed),
            };
            let event = build_source_event(
                &frame,
                symbol.clone(),
                family,
                interval_parameters(&interval),
                v1::SourceKind::RestPoll,
                None,
                payload,
                &[source_timestamp(time_ms, v1::TimestampKind::SourceEvent)],
                None,
            )?;
            if family != v1::EventFamily::TakerVolume {
                return Ok(vec![event]);
            }
            events.push(event);
        }
        Ok(events)
    }
}
