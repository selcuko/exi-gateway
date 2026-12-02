use exi_contract::{v1, ValidateContract};

use crate::clock::timestamp_scalar;
use crate::venue::dispatch::{now_ms, row_refusal_for};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use crate::venue::language::dependency_problem;
use crate::venue::RawObject;

use super::{catalog, global_response, protocol, protocol::ProtocolError, response};

fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}

fn malformed(error: impl std::fmt::Display) -> v1::Problem {
    dependency_problem(&error.to_string())
}

fn millis(time: &v1::Timestamp) -> Result<i64, v1::Problem> {
    i64::try_from(timestamp_scalar(time).div_euclid(1_000_000)).map_err(malformed)
}

fn ceil_unit(time: &v1::Timestamp, nanoseconds: i128) -> i128 {
    let scalar = timestamp_scalar(time);
    scalar.div_euclid(nanoseconds) + i128::from(scalar.rem_euclid(nanoseconds) != 0)
}

async fn get(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    query: &[(String, String)],
) -> Result<Vec<u8>, v1::Problem> {
    let query: Vec<_> = query
        .iter()
        .map(|(key, value)| (key.as_str(), value.clone()))
        .collect();
    let request = acquisition.build_get(path, &query)?;
    acquisition.read(request, 1).await
}

pub async fn read(
    call: &PublicHistoryCall,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    match call {
        PublicHistoryCall::GetHistoricalTrades(request) => {
            let page = trades(request, acquisition).await?;
            Ok(PublicHistoryReply::GetHistoricalTrades(v1::HistoricalTradeResult {
                outcome: Some(v1::historical_trade_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetRecentIndexPrices(request) => {
            let page = index(request, acquisition).await?;
            Ok(PublicHistoryReply::GetRecentIndexPrices(v1::RecentIndexPriceResult {
                outcome: Some(v1::recent_index_price_result::Outcome::Page(page)),
            }))
        }
        PublicHistoryCall::GetHistoricalMarkPrices(_) => Err(unavailable(
            "spot has no mark-price history; gateway mark history serves selected options, not the admitted perpetuals",
        )),
        PublicHistoryCall::GetHistoricalIndexPrices(_)
        | PublicHistoryCall::GetHistoricalIndexPriceKlines(_) => Err(unavailable(
            "gateway index charts have relative ranges; use GetRecentIndexPrices for the native one-hour observations",
        )),
        PublicHistoryCall::GetHistoricalLiquidations(_) => Err(unavailable(
            "bankruptcy settlements are aggregates, not individual liquidation orders",
        )),
        PublicHistoryCall::GetHistoricalRateKlines(_) => Err(unavailable(
            "gateway hourly funding observations and scalar funding values have no admitted rate-candle or settled-list mapping",
        )),
        _ => Err(unavailable("the selected retail lanes publish no history source for this fact")),
    }
}

async fn trades(
    request: &v1::HistoricalTradeRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<v1::HistoricalTradePage, v1::Problem> {
    if request.kind != v1::HistoricalTradeKind::Individual as i32 {
        return Err(unavailable(
            "Coinbase history exposes individual trades only",
        ));
    }
    let identity = request.instrument.as_ref().expect("validated instrument");
    let market = v1::MarketType::try_from(identity.market_type).expect("validated market");
    let instrument = catalog::lookup_canonical(market, &identity.venue_symbol)
        .map_err(malformed)?
        .resolve(crate::venue::catalog_not_discovered_problem, || {
            malformed(ProtocolError::UnknownInstrument(
                identity.venue_symbol.clone(),
            ))
        })?;
    if instrument.alias.is_some() {
        return Err(unavailable(
            "an aliased public feed is not this exact instrument's history",
        ));
    }
    let start = request
        .continuation
        .as_ref()
        .and_then(|c| c.start_time.as_ref())
        .or(request.start_time.as_ref())
        .expect("validated start");
    let end = request
        .continuation
        .as_ref()
        .and_then(|c| c.end_time_exclusive.as_ref())
        .or(request.end_time_exclusive.as_ref())
        .expect("validated end");
    let mut query = Vec::new();
    let (path, count) = if market == v1::MarketType::Spot {
        if request.native_start_id.is_some() {
            return Err(unavailable(
                "Advanced Trade ticker has no native starting-ID parameter",
            ));
        }
        let boundary_count = request
            .continuation
            .as_ref()
            .map_or(0, |c| c.boundary_rows.len());
        let count = request.page_size as usize + boundary_count;
        if count > exi_contract::MAX_HISTORICAL_KLINE_PAGE_SIZE as usize {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "the whole-second trade boundary cannot advance within the admitted page size",
            ));
        }
        query.extend([
            ("limit".into(), count.to_string()),
            (
                "start".into(),
                timestamp_scalar(start)
                    .div_euclid(1_000_000_000)
                    .to_string(),
            ),
            ("end".into(), ceil_unit(end, 1_000_000_000).to_string()),
        ]);
        (
            format!(
                "/api/v3/brokerage/market/products/{}/ticker",
                instrument.native
            ),
            count,
        )
    } else {
        query.extend([
            ("instrument_name".into(), instrument.native.clone()),
            ("count".into(), request.page_size.to_string()),
            ("sorting".into(), "asc".into()),
            ("start_timestamp".into(), millis(start)?.to_string()),
            (
                "end_timestamp".into(),
                (ceil_unit(end, 1_000_000) - 1).to_string(),
            ),
        ]);
        let cursor = request
            .continuation
            .as_ref()
            .map(|c| c.native_cursor.as_slice());
        let sequence = cursor
            .map(|c| std::str::from_utf8(c).map_err(malformed))
            .transpose()?
            .or(request.native_start_id.as_deref());
        if let Some(sequence) = sequence {
            let sequence: u64 = sequence.parse().map_err(malformed)?;
            query.retain(|(key, _)| key != "start_timestamp");
            query.push(("start_seq".into(), sequence.to_string()));
        }
        (
            "/api/v2/public/get_last_trades_by_instrument".into(),
            request.page_size as usize,
        )
    };
    let body = get(acquisition, &path, &query).await?;
    let received = acquisition.received_at()?;
    let envelope: RawObject = protocol::decode(&body).map_err(malformed)?;
    let envelope = if market == v1::MarketType::Spot {
        envelope
    } else {
        protocol::read(&envelope, "result").map_err(malformed)?
    };
    let rows: Vec<RawObject> = protocol::read(&envelope, "trades").map_err(malformed)?;
    if rows.len() > count {
        return Err(acquisition.bound_problem());
    }
    let more = if market == v1::MarketType::Spot {
        rows.len() == count
    } else {
        protocol::read(&envelope, "has_more").map_err(malformed)?
    };
    let observed = now_ms(None).map_err(|e| {
        crate::venue::dispatch::private_failure_problem(crate::venue::dispatch::read_failure(e))
    })?;
    let mut page = v1::HistoricalTradePage {
        instrument: request.instrument.clone(),
        observed_at: Some(response::observed(observed)),
        ..Default::default()
    };
    let mut identities = Vec::new();
    let mut last_sequence = None;
    for row in rows {
        // Identity is needed even for a refused financial row, so pagination cannot skip it.
        let native_id: String = protocol::read(&row, "trade_id").map_err(malformed)?;
        let time = if market == v1::MarketType::Spot {
            protocol::rfc3339(
                &protocol::read::<String>(&row, "time").map_err(malformed)?,
                v1::TimestampKind::SourceEvent,
            )
            .map_err(malformed)?
        } else {
            protocol::timestamp_ms(
                protocol::integer(&row, "timestamp").map_err(malformed)?,
                v1::TimestampKind::SourceEvent,
            )
        };
        let sequence = if market == v1::MarketType::Futures {
            let seq: u64 = protocol::read(&row, "trade_seq").map_err(malformed)?;
            if last_sequence.is_some_and(|last| seq <= last) {
                return Err(history_problem(
                    v1::HistoricalPageProblemId::NoCursorProgress,
                    "gateway trade sequences do not advance",
                ));
            }
            last_sequence = Some(seq);
            Some(seq.to_string())
        } else {
            None
        };
        let id = v1::HistoricalRecordIdentity {
            native_id: native_id.clone(),
            source_time: Some(time.clone()),
            native_sequence: sequence,
        };
        let t = timestamp_scalar(&time);
        if !(timestamp_scalar(start)..timestamp_scalar(end)).contains(&t) {
            continue;
        }
        identities.push(id.clone());
        if request
            .continuation
            .as_ref()
            .is_some_and(|c| c.boundary_rows.contains(&id))
        {
            continue;
        }
        match trade(&row, &instrument, id, received) {
            Ok(record) => page.records.push(record),
            Err(error) => page.refused_rows.push(row_refusal_for(native_id, &error)),
        }
    }
    page.records.sort_by(|a, b| {
        let a = a.identity.as_ref().expect("decoded identity");
        let b = b.identity.as_ref().expect("decoded identity");
        timestamp_scalar(a.source_time.as_ref().expect("decoded time"))
            .cmp(&timestamp_scalar(
                b.source_time.as_ref().expect("decoded time"),
            ))
            .then_with(|| a.native_id.cmp(&b.native_id))
    });
    if more {
        if market == v1::MarketType::Spot && page.records.is_empty() && page.refused_rows.is_empty()
        {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "the native trade page supplied no new identity within the window",
            ));
        }
        let mut continuation = v1::HistoricalPageContinuation {
            start_time: Some(start.clone()),
            end_time_exclusive: Some(end.clone()),
            query_fingerprint_sha256: request.query_fingerprint(),
            ..Default::default()
        };
        if market == v1::MarketType::Spot {
            let earliest = identities
                .iter()
                .map(|id| timestamp_scalar(id.source_time.as_ref().expect("decoded time")))
                .min()
                .expect("a progressing page has an identity");
            let second = earliest.div_euclid(1_000_000_000);
            let boundary_end = (second + 1) * 1_000_000_000;
            if boundary_end < timestamp_scalar(end) {
                continuation.end_time_exclusive = Some(v1::Timestamp {
                    epoch_value: i64::try_from(second + 1).map_err(malformed)?,
                    unit: v1::TimeUnit::Seconds as i32,
                    kind: v1::TimestampKind::SourceEvent as i32,
                });
            }
            continuation.boundary_rows = identities
                .into_iter()
                .filter(|id| {
                    timestamp_scalar(id.source_time.as_ref().expect("decoded time"))
                        .div_euclid(1_000_000_000)
                        == second
                })
                .collect();
            if let Some(previous) = &request.continuation {
                for id in &previous.boundary_rows {
                    if timestamp_scalar(id.source_time.as_ref().expect("our boundary has time"))
                        .div_euclid(1_000_000_000)
                        == second
                        && !continuation.boundary_rows.contains(id)
                    {
                        continuation.boundary_rows.push(id.clone());
                    }
                }
            }
            // The ticker has no ID cursor. The boundary witness distinguishes expanding reads.
            continuation.native_cursor = continuation
                .boundary_rows
                .iter()
                .map(|id| id.native_id.as_str())
                .collect::<Vec<_>>()
                .join(",")
                .into_bytes();
        } else {
            continuation.native_cursor = last_sequence
                .expect("gateway page has a sequence")
                .checked_add(1)
                .ok_or_else(|| unavailable("gateway trade sequence overflow"))?
                .to_string()
                .into_bytes();
        }
        page.continuation = Some(continuation);
    }
    Ok(page)
}

fn trade(
    row: &RawObject,
    instrument: &catalog::Instrument,
    identity: v1::HistoricalRecordIdentity,
    received: &v1::Timestamp,
) -> Result<v1::HistoricalTrade, ProtocolError> {
    let spot = instrument.market == v1::MarketType::Spot;
    let native: String = protocol::read(
        row,
        if spot {
            "product_id"
        } else {
            "instrument_name"
        },
    )?;
    if native != instrument.native {
        return Err(ProtocolError::Malformed("trade product identity"));
    }
    let maker_or_taker = response::side(&protocol::read::<String>(
        row,
        if spot { "side" } else { "direction" },
    )?)?;
    let side = if spot {
        match maker_or_taker {
            v1::OrderSide::Buy => v1::OrderSide::Sell,
            v1::OrderSide::Sell => v1::OrderSide::Buy,
            _ => unreachable!(),
        }
    } else {
        maker_or_taker
    };
    let quantity = if spot {
        protocol::decimal(row, "size")?
    } else {
        global_response::amount(row, instrument)?
    };
    let record = v1::HistoricalTrade {
        identity: Some(identity),
        kind: v1::HistoricalTradeKind::Individual as i32,
        price: Some(protocol::decimal(row, "price")?),
        quantity: Some(v1::HistoricalQuantity {
            value: Some(quantity),
            unit: v1::HistoricalValueUnit::BaseAsset as i32,
            asset: Some(instrument.base.clone()),
        }),
        taker_side: Some(side as i32),
        receive_time: Some(received.clone()),
        ..Default::default()
    };
    record.validate_contract()?;
    Ok(record)
}

async fn index(
    request: &v1::RecentIndexPriceRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<v1::RecentIndexPricePage, v1::Problem> {
    let identity = request.index.as_ref().expect("validated index");
    let absent =
        || unavailable("the index and quote asset are not stated by the admitted gateway catalog");
    if identity.market_type != v1::MarketType::Futures as i32 {
        return Err(absent());
    }
    let instruments = catalog::instruments(v1::MarketType::Futures).map_err(malformed)?;
    if !instruments.iter().any(|i| {
        i.price_index.as_ref() == Some(&identity.native_index_symbol)
            && i.quote == identity.quote_asset
    }) {
        return Err(acquisition.catalog_miss(absent()));
    }
    let body = get(
        acquisition,
        "/api/v2/public/get_index_chart_data",
        &[
            ("index_name".into(), identity.native_index_symbol.clone()),
            ("range".into(), "1h".into()),
        ],
    )
    .await?;
    let envelope: RawObject = protocol::decode(&body).map_err(malformed)?;
    let points: Vec<Vec<Box<serde_json::value::RawValue>>> =
        protocol::read(&envelope, "result").map_err(malformed)?;
    let records = points
        .into_iter()
        .map(|point| {
            if point.len() != 2 {
                return Err(malformed("gateway index point requires time and price"));
            }
            let time: i64 = protocol::decode(point[0].get().as_bytes()).map_err(malformed)?;
            Ok(v1::HistoricalIndexPrice {
                identity: Some(v1::HistoricalRecordIdentity {
                    native_id: String::new(),
                    source_time: Some(protocol::timestamp_ms(time, v1::TimestampKind::SourceEvent)),
                    native_sequence: None,
                }),
                price: Some(protocol::raw_decimal(&point[1]).map_err(malformed)?),
                source_granularity: None,
            })
        })
        .collect::<Result<Vec<_>, v1::Problem>>()?;
    Ok(v1::RecentIndexPricePage {
        index: request.index.clone(),
        records,
        native_range: Some(v1::Duration {
            duration_value: 3_600,
            unit: v1::TimeUnit::Seconds as i32,
        }),
        observed_at: Some(response::observed(now_ms(None).map_err(|e| {
            crate::venue::dispatch::private_failure_problem(crate::venue::dispatch::read_failure(e))
        })?)),
    })
}
