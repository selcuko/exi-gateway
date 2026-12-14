use crate::venue::catalog::CatalogLookup;
use crate::venue::derived::quote_value;
use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, interval_parameters, parse_venue_decimal, source_timestamp, RawVenueFrame,
    VenueDecodeError,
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
        now_ms: i64,
    ) -> Result<SupplementRequest, SupplementError> {
        match v1::EventFamily::try_from(feed.family) {
            Ok(v1::EventFamily::DepthSnapshot) => plan_depth(endpoints, feed, connection_epoch),
            Ok(v1::EventFamily::OpenInterest | v1::EventFamily::OiHistory) => {
                plan_interest(endpoints, feed, connection_epoch, now_ms)
            }
            _ => Err(SupplementError::UnsupportedFeed),
        }
    }
    fn depth_snapshot_feed(
        &self,
        delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        delta_feed.validate_contract()?;
        let admission = validate_public_feed_parameters(delta_feed)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if admission.venue() != v1::ExiVenue::Kucoin
            || admission.family() != v1::EventFamily::DepthDelta
            || admission.transport_parameters().depth_acquisition()
                != Some(DepthAcquisition::WebSocket)
            || admission.transport_parameters().depth_levels()
                != Some(super::depth_levels(admission.market_type()))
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
        companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let instrument = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument");
        let family = v1::EventFamily::try_from(feed.family)
            .expect("validated feed key always has a known family");
        if matches!(
            family,
            v1::EventFamily::OpenInterest | v1::EventFamily::OiHistory
        ) {
            return decode_interest(&frame, companion, feed, family);
        }
        if family != v1::EventFamily::DepthSnapshot {
            return Err(SupplementError::UnsupportedFeed);
        }
        super::KucoinSupplementDecoder
            .decode_depth_snapshot(frame, &instrument.venue_symbol)
            .map_err(Into::into)
    }
}

fn plan_depth(
    endpoints: &VenueEndpoints,
    snapshot_feed: v1::FeedKey,
    connection_epoch: u64,
) -> Result<SupplementRequest, SupplementError> {
    let instrument = snapshot_feed
        .instrument
        .as_ref()
        .expect("validated depth seed always has an instrument");
    let market_type = v1::MarketType::try_from(instrument.market_type)
        .expect("validated depth seed always has a known market type");
    let native = match super::catalog::catalog_lookup(market_type, &instrument.venue_symbol)
        .map_err(SupplementError::catalog)?
    {
        CatalogLookup::Present(native) => native,
        CatalogLookup::NotLoaded => {
            return Err(SupplementError::CatalogNotLoaded {
                venue: "KuCoin",
                market: market_type.as_str_name(),
            });
        }
        CatalogLookup::Missing => {
            return Err(SupplementError::InstrumentUnavailable {
                venue: "KuCoin",
                title: "KuCoin instrument metadata is unavailable",
                symbol: instrument.venue_symbol.clone(),
            });
        }
    };

    let mut url = match market_type {
        v1::MarketType::Spot => endpoints.spot_rest.clone(),
        v1::MarketType::Futures => endpoints.futures_rest.clone(),
        v1::MarketType::Unspecified => return Err(SupplementError::UnsupportedFeed),
    };
    url.set_path(match market_type {
        v1::MarketType::Spot => "/api/ua/v2/market/orderbook",
        v1::MarketType::Futures => "/api/v1/level2/snapshot",
        v1::MarketType::Unspecified => unreachable!(),
    });
    let mut query = url.query_pairs_mut();
    query.clear();
    if market_type == v1::MarketType::Spot {
        // UTA's full-depth product: one credential-free answer holding the
        // venue's whole spot book.
        query
            .append_pair("tradeType", "SPOT")
            .append_pair("limit", "FULL");
    }
    query.append_pair("symbol", &native.native_symbol);
    drop(query);
    // KuCoin charges a book by how deep it is read: the spot UTA full-depth
    // read costs weight 250 against the IP-scoped 2,000-per-30s public pool,
    // and the futures `level2/snapshot` costs 3 against 2,000 per 30s. One
    // FULL seed is 250 of that 2,000, so recovery pacing — five reads a second
    // apart, then 30s doubling to 600s — is what keeps re-seeds inside the
    // pool; a book does not read again on demand.
    Ok(SupplementRequest {
        venue: v1::ExiVenue::Kucoin,
        market_type,
        url,
        feed_keys: vec![snapshot_feed],
        connection_epoch,
        weight: if market_type == v1::MarketType::Spot {
            250
        } else {
            3
        },
        companion: None,
    })
}

/// UTA's statistics interval for one canonical label.
fn uta_period(interval: &str) -> Option<(&'static str, i64)> {
    Some(match interval {
        "5m" => ("5min", 300),
        "15m" => ("15min", 900),
        "30m" => ("30min", 1_800),
        "1h" => ("1hour", 3_600),
        "4h" => ("4hour", 14_400),
        "1d" => ("1day", 86_400),
        _ => return None,
    })
}

fn futures_instrument(
    symbol: &str,
) -> Result<std::sync::Arc<super::catalog::KucoinInstrument>, SupplementError> {
    match super::catalog::catalog_lookup(v1::MarketType::Futures, symbol)
        .map_err(SupplementError::catalog)?
    {
        CatalogLookup::Present(native) => Ok(native),
        CatalogLookup::NotLoaded => Err(SupplementError::CatalogNotLoaded {
            venue: "KuCoin",
            market: v1::MarketType::Futures.as_str_name(),
        }),
        CatalogLookup::Missing => Err(SupplementError::InstrumentUnavailable {
            venue: "KuCoin",
            title: "KuCoin instrument metadata is unavailable",
            symbol: symbol.to_owned(),
        }),
    }
}

/// Open interest is the contract's `openInterest` from
/// `GET /api/v1/contracts/{symbol}`. OI history reads UTA's three newest
/// interval rows, `GET /api/ua/v2/market/open-interest`, with the UTA mark
/// candles of the last three buckets as companion: the quote value is open
/// interest times the open of the mark candle starting at the bucket time.
fn plan_interest(
    endpoints: &VenueEndpoints,
    feed: v1::FeedKey,
    connection_epoch: u64,
    now_ms: i64,
) -> Result<SupplementRequest, SupplementError> {
    let admission =
        validate_public_feed_parameters(&feed).map_err(|_| SupplementError::UnsupportedFeed)?;
    if admission.venue() != v1::ExiVenue::Kucoin
        || admission.market_type() != v1::MarketType::Futures
        || !admission.support().rest_supplement
    {
        return Err(SupplementError::UnsupportedFeed);
    }
    let native = futures_instrument(admission.venue_symbol())?;
    let (url, companion, weight) = match admission.family() {
        v1::EventFamily::OpenInterest => {
            let mut url = endpoints.futures_rest.clone();
            url.set_path(&format!("/api/v1/contracts/{}", native.native_symbol));
            url.set_query(None);
            (url, None, 3)
        }
        v1::EventFamily::OiHistory => {
            let (period, seconds) = admission
                .transport_parameters()
                .interval_token()
                .and_then(uta_period)
                .ok_or(SupplementError::UnsupportedFeed)?;
            let mut url = endpoints.spot_rest.clone();
            url.set_path("/api/ua/v2/market/open-interest");
            url.query_pairs_mut()
                .clear()
                .append_pair("symbol", &native.native_symbol)
                .append_pair("interval", period)
                .append_pair("pageSize", "3");
            let now_s = now_ms.div_euclid(1_000);
            let mut marks = endpoints.spot_rest.clone();
            marks.set_path("/api/ua/v2/market/kline");
            marks
                .query_pairs_mut()
                .clear()
                .append_pair("symbol", &native.native_symbol)
                .append_pair("tradeType", "FUTURES")
                .append_pair("klineType", "MARK_PRICE")
                .append_pair("interval", period)
                .append_pair("startAt", &(now_s - 3 * seconds).to_string())
                .append_pair("endAt", &now_s.to_string());
            (url, Some(marks), 10)
        }
        _ => return Err(SupplementError::UnsupportedFeed),
    };
    Ok(SupplementRequest {
        venue: v1::ExiVenue::Kucoin,
        market_type: v1::MarketType::Futures,
        url,
        feed_keys: vec![feed],
        connection_epoch,
        weight,
        companion,
    })
}

fn kucoin_data(payload: &[u8]) -> Result<Value, VenueDecodeError> {
    let root: Value = serde_json::from_slice(payload)
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid KuCoin JSON"))?;
    if root.get("code").and_then(Value::as_str) != Some("200000") {
        return Err(VenueDecodeError::MalformedFrame(
            "KuCoin answer is not code 200000",
        ));
    }
    root.get("data")
        .cloned()
        .ok_or(VenueDecodeError::MissingField("data"))
}

fn decimal_token(value: &Value, name: &'static str) -> Result<v1::ExactDecimal, VenueDecodeError> {
    let text = match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => number.to_string(),
        _ => return Err(VenueDecodeError::MissingField(name)),
    };
    parse_venue_decimal(text.as_bytes()).map_err(|error| VenueDecodeError::InvalidDecimal {
        field: name,
        message: error.to_string(),
    })
}

fn decode_interest(
    frame: &RawVenueFrame<'_>,
    companion: Option<&[u8]>,
    feed: &v1::FeedKey,
    family: v1::EventFamily,
) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
    let symbol = feed
        .instrument
        .as_ref()
        .expect("validated feed key always has an instrument")
        .venue_symbol
        .clone();
    let native = futures_instrument(&symbol)?;
    let base = |contracts: &v1::ExactDecimal| {
        native
            .base_quantity(contracts)
            .map_err(|error| VenueDecodeError::InvalidDecimal {
                field: "openInterest",
                message: error.to_string(),
            })
    };
    let data = kucoin_data(frame.payload())?;
    match family {
        v1::EventFamily::OpenInterest => {
            let contracts = decimal_token(
                data.get("openInterest").unwrap_or(&Value::Null),
                "openInterest",
            )?;
            Ok(vec![build_source_event(
                frame,
                symbol,
                family,
                crate::venue::empty_parameters(),
                v1::SourceKind::RestPoll,
                None,
                v1::normalized_event_payload::Payload::OpenInterest(v1::OpenInterestPayload {
                    open_interest_usd: None,
                    open_interest: Some(base(&contracts)?),
                    open_interest_quote: None,
                }),
                &[],
                None,
            )?])
        }
        v1::EventFamily::OiHistory => {
            let interval = feed
                .parameters
                .as_ref()
                .and_then(|parameters| parameters.interval.clone())
                .ok_or(SupplementError::UnsupportedFeed)?;
            let (_, interval_s) = uta_period(&interval).ok_or(SupplementError::UnsupportedFeed)?;
            let marks = kucoin_data(
                companion.ok_or(VenueDecodeError::MissingField("KuCoin mark-price candles"))?,
            )?;
            let marks = marks
                .get("list")
                .and_then(Value::as_array)
                .ok_or(VenueDecodeError::MissingField("list"))?;
            // KuCoin states a bucket's row seconds before the mark candle that
            // starts with it, and a row of the interval still open is not
            // known to be final. The read answers the newest listed bucket
            // whose interval had ended by the frame's receive time, which the
            // poller takes after the read's last answer, the candles', arrived.
            let receive_ms = crate::clock::timestamp_scalar(frame.receive_timestamp()) / 1_000_000;
            let rows = data.as_array().ok_or(VenueDecodeError::TypeMismatch {
                field: "data",
                expected: "array",
            })?;
            let mut answered = None;
            for row in rows {
                let time_ms = row
                    .get("ts")
                    .and_then(Value::as_i64)
                    .ok_or(VenueDecodeError::MissingField("ts"))?;
                if i128::from(time_ms) + i128::from(interval_s) * 1_000 <= receive_ms
                    && answered.is_none_or(|(newest_ms, _)| time_ms > newest_ms)
                {
                    answered = Some((time_ms, row));
                }
            }
            let Some((time_ms, row)) = answered else {
                if rows.is_empty() {
                    return Ok(Vec::new());
                }
                return Err(VenueDecodeError::MalformedFrame(
                    "KuCoin lists no open-interest bucket whose interval has ended",
                )
                .into());
            };
            let open_interest = base(&decimal_token(
                row.get("openInterest").unwrap_or(&Value::Null),
                "openInterest",
            )?)?;
            // Mark rows are `[start seconds, open, high, low, close, …]`.
            let mark = marks
                .iter()
                .find_map(|candle| {
                    let candle = candle.as_array()?;
                    (candle.first()?.as_i64()? * 1_000 == time_ms)
                        .then(|| candle.get(1).cloned())
                        .flatten()
                })
                .ok_or(VenueDecodeError::MalformedFrame(
                    "KuCoin states no mark candle at the open-interest bucket time",
                ))?;
            let quote =
                quote_value(&open_interest, &decimal_token(&mark, "open")?).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: "openInterest",
                        message: error.to_string(),
                    }
                })?;
            Ok(vec![build_source_event(
                frame,
                symbol,
                family,
                interval_parameters(&interval),
                v1::SourceKind::RestPoll,
                None,
                v1::normalized_event_payload::Payload::OiHistory(v1::OiHistoryPayload {
                    open_interest_usd: None,
                    interval: interval.clone(),
                    open_interest: Some(open_interest),
                    open_interest_quote: Some(quote),
                    open_interest_quote_origin: Some(v1::ValueOrigin::Derived as i32),
                }),
                &[source_timestamp(time_ms, v1::TimestampKind::SourceEvent)],
                None,
            )?])
        }
        _ => Err(SupplementError::UnsupportedFeed),
    }
}
