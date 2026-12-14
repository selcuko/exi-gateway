use crate::venue::catalog::CatalogLookup;
use crate::venue::derived::shares_from_ratio;
use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, depth_parameters, interval_parameters, ladder, parse_venue_decimal,
    source_sequence, source_timestamp, RawObject, RawVenueFrame, VenueDecodeError,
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
        if admission.venue() == v1::ExiVenue::Gateio && STAT_FAMILIES.contains(&admission.family())
        {
            return plan_stats(endpoints, &admission, feed, connection_epoch);
        }
        if admission.venue() != v1::ExiVenue::Gateio
            || admission.family() != v1::EventFamily::DepthSnapshot
            || admission.transport_parameters().depth_acquisition()
                != Some(DepthAcquisition::RestSeed)
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let market = admission.market_type();
        let metadata = match super::catalog_lookup(market, admission.venue_symbol())
            .map_err(SupplementError::catalog)?
        {
            CatalogLookup::Present(metadata) => metadata,
            CatalogLookup::NotLoaded => {
                return Err(SupplementError::CatalogNotLoaded {
                    venue: "Gate",
                    market: market.as_str_name(),
                });
            }
            CatalogLookup::Missing => {
                return Err(SupplementError::InstrumentUnavailable {
                    venue: "Gate",
                    title: "Gate instrument metadata is unavailable",
                    symbol: admission.venue_symbol().to_owned(),
                });
            }
        };
        let mut url = match market {
            v1::MarketType::Spot => endpoints.spot_rest.clone(),
            v1::MarketType::Futures => endpoints.futures_rest.clone(),
            v1::MarketType::Unspecified => return Err(SupplementError::UnsupportedFeed),
        };
        let symbol_key = match market {
            v1::MarketType::Spot => {
                url.set_path("/api/v4/spot/order_book");
                "currency_pair"
            }
            v1::MarketType::Futures => {
                url.set_path("/api/v4/futures/usdt/order_book");
                "contract"
            }
            v1::MarketType::Unspecified => unreachable!(),
        };
        url.query_pairs_mut()
            .clear()
            .append_pair(symbol_key, &metadata.native_symbol)
            .append_pair(
                "limit",
                &exi_contract::GATE_ORDERBOOK_DEPTH_LEVELS.to_string(),
            )
            .append_pair("with_id", "true");
        Ok(SupplementRequest {
            venue: v1::ExiVenue::Gateio,
            market_type: market,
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
        if admission.venue() != v1::ExiVenue::Gateio
            || admission.family() != v1::EventFamily::DepthDelta
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let mut snapshot = delta_feed.clone();
        snapshot.family = v1::EventFamily::DepthSnapshot as i32;
        let seed = validate_public_feed_parameters(&snapshot)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if seed.transport_parameters().depth_acquisition() != Some(DepthAcquisition::RestSeed) {
            return Err(SupplementError::UnsupportedFeed);
        }
        Ok(snapshot)
    }

    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        _companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let family = v1::EventFamily::try_from(feed.family)
            .expect("validated feed key always has a known family");
        if STAT_FAMILIES.contains(&family) {
            return decode_stats(&frame, feed, family);
        }
        if family != v1::EventFamily::DepthSnapshot {
            return Err(SupplementError::UnsupportedFeed);
        }
        let instrument = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument");
        decode_depth_snapshot(&frame, &instrument.venue_symbol).map_err(Into::into)
    }
}

/// The families one `contract_stats` row serves.
const STAT_FAMILIES: [v1::EventFamily; 4] = [
    v1::EventFamily::TakerVolume,
    v1::EventFamily::LongShortRatio,
    v1::EventFamily::OiHistory,
    v1::EventFamily::TopTraderRatio,
];

fn futures_instrument(
    symbol: &str,
) -> Result<std::sync::Arc<super::GateInstrument>, SupplementError> {
    match super::catalog_lookup(v1::MarketType::Futures, symbol)
        .map_err(SupplementError::catalog)?
    {
        CatalogLookup::Present(metadata) => Ok(metadata),
        CatalogLookup::NotLoaded => Err(SupplementError::CatalogNotLoaded {
            venue: "Gate",
            market: v1::MarketType::Futures.as_str_name(),
        }),
        CatalogLookup::Missing => Err(SupplementError::InstrumentUnavailable {
            venue: "Gate",
            title: "Gate instrument metadata is unavailable",
            symbol: symbol.to_owned(),
        }),
    }
}

/// `GET /api/v4/futures/usdt/contract_stats`, the latest row. All four
/// families of one contract and interval share the read.
fn plan_stats(
    endpoints: &VenueEndpoints,
    admission: &exi_contract::PublicFeedAdmission,
    feed: v1::FeedKey,
    connection_epoch: u64,
) -> Result<SupplementRequest, SupplementError> {
    if admission.market_type() != v1::MarketType::Futures || !admission.support().rest_supplement {
        return Err(SupplementError::UnsupportedFeed);
    }
    let interval = admission
        .transport_parameters()
        .interval_token()
        .ok_or(SupplementError::UnsupportedFeed)?;
    let metadata = futures_instrument(admission.venue_symbol())?;
    let mut url = endpoints.futures_rest.clone();
    url.set_path("/api/v4/futures/usdt/contract_stats");
    url.query_pairs_mut()
        .clear()
        .append_pair("contract", &metadata.native_symbol)
        .append_pair("interval", interval)
        .append_pair("limit", "1");
    Ok(SupplementRequest {
        venue: v1::ExiVenue::Gateio,
        market_type: v1::MarketType::Futures,
        url,
        feed_keys: vec![feed],
        connection_epoch,
        weight: 1,
        companion: None,
    })
}

/// One `contract_stats` row as one family's event. Sizes are contracts,
/// converted by the quanto multiplier; `lsr_account` and `top_lsr_account`
/// are ratios with no shares, so the shares are derived.
fn decode_stats(
    frame: &RawVenueFrame<'_>,
    feed: &v1::FeedKey,
    family: v1::EventFamily,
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
    let metadata = futures_instrument(&symbol)?;
    let rows: Vec<RawObject> = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Gate contract_stats JSON"))?;
    rows.iter()
        .map(|row| {
            let value = |name: &'static str| -> Result<v1::ExactDecimal, VenueDecodeError> {
                let raw = row.get(name).ok_or(VenueDecodeError::MissingField(name))?;
                parse_venue_decimal(raw.get().as_bytes()).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: name,
                        message: error.to_string(),
                    }
                })
            };
            let base = |name: &'static str| -> Result<v1::ExactDecimal, VenueDecodeError> {
                metadata.base_quantity(&value(name)?).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: name,
                        message: error.to_string(),
                    }
                })
            };
            let shares = |name: &'static str| {
                let ratio = value(name)?;
                let (long, short) = shares_from_ratio(&ratio).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: name,
                        message: error.to_string(),
                    }
                })?;
                Ok::<_, VenueDecodeError>((ratio, long, short))
            };
            let time_s: i64 = row
                .get("time")
                .ok_or(VenueDecodeError::MissingField("time"))?
                .get()
                .parse()
                .map_err(|_| VenueDecodeError::MalformedFrame("invalid Gate statistic time"))?;
            let payload = match family {
                v1::EventFamily::TakerVolume => {
                    v1::normalized_event_payload::Payload::TakerVolume(v1::TakerVolumePayload {
                        buy_volume: Some(base("long_taker_size")?),
                        sell_volume: Some(base("short_taker_size")?),
                    })
                }
                v1::EventFamily::LongShortRatio => {
                    let (ratio, long, short) = shares("lsr_account")?;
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
                    let (ratio, long, short) = shares("top_lsr_account")?;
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
                v1::EventFamily::OiHistory => {
                    v1::normalized_event_payload::Payload::OiHistory(v1::OiHistoryPayload {
                        open_interest_usd: Some(value("open_interest_usd")?),
                        interval: interval.clone(),
                        open_interest: Some(base("open_interest")?),
                        open_interest_quote: None,
                        open_interest_quote_origin: None,
                    })
                }
                _ => return Err(SupplementError::UnsupportedFeed),
            };
            build_source_event(
                frame,
                symbol.clone(),
                family,
                interval_parameters(&interval),
                v1::SourceKind::RestPoll,
                None,
                payload,
                &[source_timestamp(
                    time_s
                        .checked_mul(1_000)
                        .ok_or(VenueDecodeError::MalformedFrame(
                            "Gate statistic time overflow",
                        ))?,
                    v1::TimestampKind::SourceEvent,
                )],
                None,
            )
            .map_err(Into::into)
        })
        .collect()
}

fn decode_depth_snapshot(
    frame: &RawVenueFrame<'_>,
    canonical_symbol: &str,
) -> Result<Vec<UnsequencedMarketEvent>, VenueDecodeError> {
    if frame.venue() != v1::ExiVenue::Gateio {
        return Err(VenueDecodeError::MalformedFrame(
            "Gate depth snapshot received another venue",
        ));
    }
    let root: Value = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Gate depth snapshot JSON"))?;
    let root = root.as_object().ok_or(VenueDecodeError::MalformedFrame(
        "Gate depth snapshot must be an object",
    ))?;
    let raw_root: RawObject = serde_json::from_slice(frame.payload())
        .map_err(|_| VenueDecodeError::MalformedFrame("invalid Gate depth snapshot JSON"))?;
    let sequence = root
        .get("id")
        .and_then(Value::as_u64)
        .ok_or(VenueDecodeError::MissingField("id"))?;
    let metadata = super::instrument_for_canonical(frame.market_type(), canonical_symbol)
        .map_err(|_| VenueDecodeError::MalformedFrame("Gate catalog unavailable"))?
        .ok_or(VenueDecodeError::MalformedFrame(
            "Gate snapshot instrument absent from catalog",
        ))?;
    let timestamp = match frame.market_type() {
        v1::MarketType::Spot => {
            raw_integer_timestamp(&raw_root, "update", v1::TimeUnit::Milliseconds)?
        }
        v1::MarketType::Futures => raw_decimal_seconds_timestamp(&raw_root, "update")?,
        v1::MarketType::Unspecified => {
            return Err(VenueDecodeError::MalformedFrame(
                "Gate depth snapshot has no market",
            ))
        }
    };
    let (bids, asks) = match frame.market_type() {
        v1::MarketType::Spot => (ladder(&raw_root, "bids")?, ladder(&raw_root, "asks")?),
        v1::MarketType::Futures => (
            futures_ladder(&raw_root, "bids", &metadata)?,
            futures_ladder(&raw_root, "asks", &metadata)?,
        ),
        v1::MarketType::Unspecified => unreachable!(),
    };
    Ok(vec![build_source_event(
        frame,
        canonical_symbol.to_owned(),
        v1::EventFamily::DepthSnapshot,
        depth_parameters(exi_contract::GATE_ORDERBOOK_DEPTH_LEVELS),
        v1::SourceKind::RestPoll,
        Some(v1::SourceChannel::GateBooks),
        v1::normalized_event_payload::Payload::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels: bids,
            ask_levels: asks,
        }),
        &[timestamp],
        Some(source_sequence(sequence, sequence, None)?),
    )?])
}

fn futures_ladder(
    root: &RawObject,
    field: &'static str,
    metadata: &super::GateInstrument,
) -> Result<Vec<v1::DepthLevel>, VenueDecodeError> {
    let rows: Vec<RawObject> = serde_json::from_str(
        root.get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get(),
    )
    .map_err(|_| VenueDecodeError::TypeMismatch {
        field,
        expected: "array of price and size objects",
    })?;
    rows.into_iter()
        .map(|row| {
            let price = raw_decimal(&row, "p")?;
            let native_quantity = raw_decimal(&row, "s")?;
            let quantity = metadata.base_quantity(&native_quantity).map_err(|error| {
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

fn raw_decimal(
    object: &RawObject,
    field: &'static str,
) -> Result<v1::ExactDecimal, VenueDecodeError> {
    parse_venue_decimal(
        object
            .get(field)
            .ok_or(VenueDecodeError::MissingField(field))?
            .get()
            .as_bytes(),
    )
    .map_err(|error| VenueDecodeError::InvalidDecimal {
        field,
        message: error.to_string(),
    })
}

fn raw_integer_timestamp(
    object: &RawObject,
    field: &'static str,
    unit: v1::TimeUnit,
) -> Result<v1::Timestamp, VenueDecodeError> {
    let raw = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?;
    let value =
        serde_json::from_str::<i64>(raw.get()).map_err(|_| VenueDecodeError::TypeMismatch {
            field,
            expected: "integer timestamp",
        })?;
    Ok(v1::Timestamp {
        epoch_value: value,
        unit: unit as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}

fn raw_decimal_seconds_timestamp(
    object: &RawObject,
    field: &'static str,
) -> Result<v1::Timestamp, VenueDecodeError> {
    let raw = object
        .get(field)
        .ok_or(VenueDecodeError::MissingField(field))?;
    let text = serde_json::from_str::<String>(raw.get()).unwrap_or_else(|_| raw.get().to_owned());
    let epoch_value = decimal_seconds_to_nanos(&text).ok_or(VenueDecodeError::TypeMismatch {
        field,
        expected: "nonnegative decimal seconds",
    })?;
    Ok(v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Nanoseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    })
}

fn decimal_seconds_to_nanos(value: &str) -> Option<i64> {
    let (seconds, fraction) = value.split_once('.').unwrap_or((value, ""));
    if seconds.starts_with('-')
        || fraction.len() > 9
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let seconds = seconds.parse::<i64>().ok()?;
    let fraction_value = fraction.parse::<i64>().unwrap_or(0);
    let mut denominator = 1_i64;
    for _ in 0..fraction.len() {
        denominator = denominator.checked_mul(10)?;
    }
    let scaled_fraction = fraction_value.checked_mul(1_000_000_000)?;
    if scaled_fraction.rem_euclid(denominator) != 0 {
        return None;
    }
    seconds
        .checked_mul(1_000_000_000)?
        .checked_add(scaled_fraction.checked_div(denominator)?)
}
