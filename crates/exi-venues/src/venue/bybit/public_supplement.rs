//! Bybit's REST-polled public statistics: the all-holder account ratio and
//! open-interest history, both USDT linear.

use exi_contract::{v1, validate_public_feed_parameters};
use serde_json::{Map, Value};

use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, decimal, field, interval_parameters, object, raw_array_field,
    raw_object_field, source_timestamp, string, RawObject, RawVenueFrame, VenueDecodeError,
};
use crate::{UnsequencedMarketEvent, VenueEndpoints};

/// Bybit's statistics period and mark-price candle interval for one canonical
/// interval label.
fn native_period(interval: &str) -> Option<(&'static str, &'static str)> {
    Some(match interval {
        "5m" => ("5min", "5"),
        "15m" => ("15min", "15"),
        "30m" => ("30min", "30"),
        "1h" => ("1h", "60"),
        "4h" => ("4h", "240"),
        "1d" => ("1d", "D"),
        _ => return None,
    })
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
        if admission.venue() != v1::ExiVenue::Bybit
            || admission.market_type() != v1::MarketType::Futures
            || !admission.support().rest_supplement
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let interval = admission
            .transport_parameters()
            .interval_token()
            .ok_or(SupplementError::UnsupportedFeed)?;
        let (period, candle) = native_period(interval).ok_or(SupplementError::UnsupportedFeed)?;
        let symbol = admission.venue_symbol().to_owned();
        let url = |path: &str, pairs: &[(&str, &str)]| {
            let mut url = endpoints.futures_rest.clone();
            url.set_path(path);
            url.query_pairs_mut()
                .clear()
                .append_pair("category", "linear")
                .append_pair("symbol", &symbol)
                .extend_pairs(pairs);
            url
        };
        let (url, companion) = match admission.family() {
            v1::EventFamily::LongShortRatio => (
                url(
                    "/v5/market/account-ratio",
                    &[("period", period), ("limit", "1")],
                ),
                None,
            ),
            // The quote value is open interest times the mark price at the
            // bucket time, the open of the mark candle that starts there.
            v1::EventFamily::OiHistory => (
                url(
                    "/v5/market/open-interest",
                    &[("intervalTime", period), ("limit", "1")],
                ),
                Some(url(
                    "/v5/market/mark-price-kline",
                    &[("interval", candle), ("limit", "2")],
                )),
            ),
            _ => return Err(SupplementError::UnsupportedFeed),
        };
        Ok(SupplementRequest {
            venue: v1::ExiVenue::Bybit,
            market_type: v1::MarketType::Futures,
            url,
            feed_keys: vec![feed],
            connection_epoch,
            weight: 1,
            companion,
        })
    }

    fn depth_snapshot_feed(
        &self,
        _delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        // Bybit's books arrive whole over WebSocket.
        Err(SupplementError::UnsupportedFeed)
    }

    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let instrument = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument");
        let interval = feed
            .parameters
            .as_ref()
            .and_then(|parameters| parameters.interval.as_deref())
            .ok_or(SupplementError::UnsupportedFeed)?;
        let family = v1::EventFamily::try_from(feed.family)
            .expect("validated feed key always has a known family");
        let symbol = instrument.venue_symbol.as_str();
        let (root, raw_root) = result(frame.payload())?;
        let rows = list(&root, &raw_root)?;
        let events = match family {
            v1::EventFamily::LongShortRatio => rows
                .into_iter()
                .map(|(row, raw_row)| account_ratio(&frame, symbol, interval, &row, &raw_row))
                .collect::<Result<Vec<_>, _>>()?,
            v1::EventFamily::OiHistory => {
                let companion = companion.ok_or(VenueDecodeError::MissingField(
                    "Bybit mark-price-kline answer",
                ))?;
                let marks = mark_opens(companion)?;
                rows.into_iter()
                    .map(|(row, raw_row)| {
                        open_interest(&frame, symbol, interval, &row, &raw_row, &marks)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            }
            _ => return Err(SupplementError::UnsupportedFeed),
        };
        Ok(events)
    }
}

/// The `result` object of a successful Bybit answer, in both JSON views.
fn result(payload: &[u8]) -> Result<(Map<String, Value>, RawObject), VenueDecodeError> {
    let root: Value = serde_json::from_slice(payload)
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Bybit JSON"))?;
    let root = object(&root, "root")?;
    if root.get("retCode").and_then(Value::as_i64) != Some(0) {
        return Err(VenueDecodeError::MalformedFrame(
            "Bybit statistics answer is not retCode 0",
        ));
    }
    let raw_root: RawObject = serde_json::from_slice(payload)
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Bybit JSON"))?;
    let result = object(field(root, "result")?, "result")?.clone();
    let raw_result = raw_object_field(&raw_root, "result")?;
    Ok((result, raw_result))
}

/// One statistics row in both JSON views.
type Row = (Map<String, Value>, RawObject);

fn list(result: &Map<String, Value>, raw_result: &RawObject) -> Result<Vec<Row>, VenueDecodeError> {
    let rows = field(result, "list")?
        .as_array()
        .ok_or(VenueDecodeError::TypeMismatch {
            field: "list",
            expected: "array",
        })?;
    let raw_rows = raw_array_field(raw_result, "list")?;
    if rows.len() != raw_rows.len() {
        return Err(VenueDecodeError::MalformedFrame(
            "Bybit statistics JSON views disagree",
        ));
    }
    rows.iter()
        .zip(raw_rows)
        .map(|(row, raw_row)| Ok((object(row, "list[]")?.clone(), raw_row)))
        .collect()
}

fn timestamp_ms(row: &Map<String, Value>) -> Result<i64, VenueDecodeError> {
    string(row, "timestamp")?
        .parse()
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Bybit statistics timestamp"))
}

/// `buyRatio` and `sellRatio` are the long and short shares of all position
/// holders, as fractions; Bybit states no ratio, so it is their exact quotient.
fn account_ratio(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    interval: &str,
    row: &Map<String, Value>,
    raw_row: &RawObject,
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    if string(row, "symbol")? != symbol {
        return Err(VenueDecodeError::MalformedFrame(
            "Bybit account ratio symbol disagrees with the request",
        ));
    }
    let long = decimal(raw_row, "buyRatio")?;
    let short = decimal(raw_row, "sellRatio")?;
    let ratio = super::public_history::account_ratio(&long, &short).map_err(|problem| {
        VenueDecodeError::InvalidDecimal {
            field: "buyRatio/sellRatio",
            message: problem.detail,
        }
    })?;
    build_source_event(
        frame,
        symbol.to_owned(),
        v1::EventFamily::LongShortRatio,
        interval_parameters(interval),
        v1::SourceKind::RestPoll,
        None,
        v1::normalized_event_payload::Payload::LongShortRatio(v1::LongShortRatioPayload {
            ratio: Some(ratio),
            long_account_percentage: Some(long),
            short_account_percentage: Some(short),
            ratio_origin: Some(v1::ValueOrigin::Derived as i32),
            shares_origin: None,
        }),
        &[source_timestamp(
            timestamp_ms(row)?,
            v1::TimestampKind::SourceEvent,
        )],
        None,
    )
}

/// Mark candle opens by start time, from `mark-price-kline` rows
/// `[startTime, open, high, low, close]`.
fn mark_opens(payload: &[u8]) -> Result<Vec<(i64, v1::ExactDecimal)>, VenueDecodeError> {
    let (result, _) = result(payload)?;
    field(&result, "list")?
        .as_array()
        .ok_or(VenueDecodeError::TypeMismatch {
            field: "list",
            expected: "array",
        })?
        .iter()
        .map(|row| {
            let row = row.as_array().ok_or(VenueDecodeError::TypeMismatch {
                field: "list[]",
                expected: "array",
            })?;
            let text = |index: usize, name: &'static str| {
                row.get(index)
                    .and_then(Value::as_str)
                    .ok_or(VenueDecodeError::MissingField(name))
            };
            let start = text(0, "startTime")?
                .parse()
                .map_err(|_| VenueDecodeError::MalformedFrame("invalid Bybit candle start"))?;
            Ok((start, crate::venue::decimal_text(text(1, "open")?, "open")?))
        })
        .collect()
}

/// `openInterest` is both sides in the base asset. The quote value is that
/// times the open of the mark candle starting at the bucket time.
fn open_interest(
    frame: &RawVenueFrame<'_>,
    symbol: &str,
    interval: &str,
    row: &Map<String, Value>,
    raw_row: &RawObject,
    marks: &[(i64, v1::ExactDecimal)],
) -> Result<UnsequencedMarketEvent, VenueDecodeError> {
    let time_ms = timestamp_ms(row)?;
    let open_interest = decimal(raw_row, "openInterest")?;
    let mark = marks
        .iter()
        .find(|(start, _)| *start == time_ms)
        .map(|(_, open)| open)
        .ok_or(VenueDecodeError::MalformedFrame(
            "Bybit states no mark candle at the open-interest bucket time",
        ))?;
    let quote = crate::venue::multiply_venue_decimals(&open_interest, mark).map_err(|error| {
        VenueDecodeError::InvalidDecimal {
            field: "openInterest",
            message: error.to_string(),
        }
    })?;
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
            open_interest: Some(open_interest),
            open_interest_quote: Some(quote),
            open_interest_quote_origin: Some(v1::ValueOrigin::Derived as i32),
        }),
        &[source_timestamp(time_ms, v1::TimestampKind::SourceEvent)],
        None,
    )
}
