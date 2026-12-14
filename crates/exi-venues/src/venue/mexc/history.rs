//! Native public history. Recent lists establish only the observations they hold.
use super::facts::*;
use crate::venue::historical::{CalendarWeekAnchor, HistoricalInterval};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use exi_contract::v1;
use serde_json::Value;

fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn ingress(detail: String) -> v1::Problem {
    crate::venue::language::dependency_problem(&detail)
}
fn ms(time: &v1::Timestamp) -> Result<i64, v1::Problem> {
    crate::venue::historical::contract_timestamp_ceil_ms(time).map_err(|e| ingress(e.to_string()))
}
async fn read(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    query: &[(&str, String)],
    weight: u32,
) -> Result<Value, v1::Problem> {
    let request = acquisition.build_get(path, query)?;
    let bytes = acquisition.read(request, weight).await?;
    document(&bytes).map_err(ingress)
}
fn observed() -> Result<v1::Timestamp, v1::Problem> {
    crate::clock::epoch_ms_now()
        .map(crate::venue::dispatch::producer_timestamp_ms)
        .map_err(|e| ingress(e.to_string()))
}

pub(super) async fn history(
    call: &PublicHistoryCall,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    match call {
        PublicHistoryCall::GetHistoricalTrades(request) => trades(request,acquisition).await,
        PublicHistoryCall::GetHistoricalIndexPriceKlines(request) => index_candles(request,acquisition).await,
        PublicHistoryCall::GetRecentDepthCommits(request) => depth(request,acquisition).await,
        _ => Err(unavailable("MEXC publishes no historical source for this fact; fair and index history are candles, not price observations")),
    }
}

async fn trades(
    request: &v1::HistoricalTradeRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    let instrument = request
        .instrument
        .as_ref()
        .expect("validated trade instrument");
    let futures = instrument.market_type == v1::MarketType::Futures as i32;
    let assets = if futures {
        None
    } else {
        Some(
            super::catalog::spot_assets(&instrument.venue_symbol)
                .map_err(|e| ingress(e.to_string()))?
                .ok_or_else(|| {
                    acquisition.catalog_miss(unavailable(
                        "MEXC trade assets are absent from the spot catalog",
                    ))
                })?,
        )
    };
    let aggregate = request.kind == v1::HistoricalTradeKind::Aggregate as i32;
    if request.kind == v1::HistoricalTradeKind::Block as i32
        || (futures && aggregate)
        || request.native_start_id.is_some()
    {
        return Err(unavailable(
            "MEXC has no block-trade route, futures aggregate history, or native trade-ID cursor",
        ));
    }
    let start = ms(request
        .continuation
        .as_ref()
        .and_then(|c| c.start_time.as_ref())
        .or(request.start_time.as_ref())
        .expect("validated start"))?;
    let end = ms(request
        .continuation
        .as_ref()
        .and_then(|c| c.end_time_exclusive.as_ref())
        .or(request.end_time_exclusive.as_ref())
        .expect("validated end"))?;
    if !aggregate && request.continuation.is_some() {
        return Err(unavailable(
            "MEXC recent individual trades have no historical continuation",
        ));
    }
    let mut query = vec![(
        "limit",
        if aggregate {
            request.page_size.to_string()
        } else if futures {
            "100".to_owned()
        } else {
            "1000".to_owned()
        },
    )];
    let path = if futures {
        format!(
            "/api/v1/contract/deals/{}",
            super::mexc_futures_wire_symbol(&instrument.venue_symbol)
                .ok_or_else(|| unavailable("MEXC futures history requires a USDT contract"))?
        )
    } else {
        query.push(("symbol", instrument.venue_symbol.clone()));
        if aggregate {
            query.extend([
                ("startTime", start.to_string()),
                ("endTime", (end - 1).to_string()),
            ]);
        }
        if aggregate {
            "/api/v3/aggTrades".to_owned()
        } else {
            "/api/v3/trades".to_owned()
        }
    };
    let response = read(
        acquisition,
        &path,
        &query,
        if futures || aggregate { 1 } else { 5 },
    )
    .await?;
    let native = rows(if futures {
        payload(&response).map_err(ingress)?
    } else {
        &response
    })
    .map_err(ingress)?;
    let observed = observed()?;
    let time_key = if futures {
        "t"
    } else if aggregate {
        "T"
    } else {
        "time"
    };
    let oldest = native
        .iter()
        .filter_map(|r| integer(r, time_key).ok())
        .min();
    if !aggregate && oldest.is_none_or(|oldest| start < oldest) {
        return Err(history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention,"requested trade window begins before MEXC's observed recent list; the venue states no older retention guarantee"));
    }
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    for row in native {
        let decode = || -> Result<Option<v1::HistoricalTrade>, v1::Problem> {
            let time = integer(row, time_key).map_err(ingress)?;
            if !(start..end).contains(&time) {
                return Ok(None);
            }
            let id_key = if futures {
                "i"
            } else if aggregate {
                "a"
            } else {
                "id"
            };
            let id = row
                .get(id_key)
                .filter(|v| !v.is_null())
                .map(text)
                .transpose()
                .map_err(ingress)?
                .unwrap_or_default();
            let identity = v1::HistoricalRecordIdentity {
                native_id: id,
                source_time: Some(source_time(time)),
                native_sequence: None,
            };
            if let Some(c) = &request.continuation {
                if c.already_delivered(&identity)
                    .map_err(|e| ingress(e.to_string()))?
                {
                    return Ok(None);
                }
            }
            let side = if futures {
                match integer(row, "T").map_err(ingress)? {
                    1 => v1::OrderSide::Buy,
                    2 => v1::OrderSide::Sell,
                    _ => return Err(ingress("invalid MEXC trade side".to_owned())),
                }
            } else {
                match field(row, if aggregate { "m" } else { "isBuyerMaker" })
                    .map_err(ingress)?
                    .as_bool()
                {
                    Some(true) => v1::OrderSide::Sell,
                    Some(false) => v1::OrderSide::Buy,
                    None => return Err(ingress("invalid MEXC maker flag".to_owned())),
                }
            };
            let record = v1::HistoricalTrade {
                identity: Some(identity),
                kind: request.kind,
                price: Some(
                    amount(row, if futures || aggregate { "p" } else { "price" })
                        .map_err(ingress)?,
                ),
                quantity: Some(quantity(
                    amount(
                        row,
                        if futures {
                            "v"
                        } else if aggregate {
                            "q"
                        } else {
                            "qty"
                        },
                    )
                    .map_err(ingress)?,
                    if futures {
                        v1::HistoricalValueUnit::Contracts
                    } else {
                        v1::HistoricalValueUnit::BaseAsset
                    },
                    assets.as_ref().map(|a| a.0.clone()),
                )),
                taker_side: Some(side as i32),
                first_trade_id: row
                    .get("f")
                    .filter(|v| !v.is_null())
                    .map(text)
                    .transpose()
                    .map_err(ingress)?,
                last_trade_id: row
                    .get("l")
                    .filter(|v| !v.is_null())
                    .map(text)
                    .transpose()
                    .map_err(ingress)?,
                quote_quantity: optional_amount(row, "quoteQty").map_err(ingress)?.map(|v| {
                    quantity(
                        v,
                        v1::HistoricalValueUnit::QuoteAsset,
                        assets.as_ref().map(|a| a.1.clone()),
                    )
                }),
                receive_time: Some(acquisition.received_at()?.clone()),
            };
            exi_contract::ValidateContract::validate_contract(&record)
                .map_err(|e| ingress(e.to_string()))?;
            Ok(Some(record))
        };
        match decode() {
            Ok(Some(record)) => records.push(record),
            Ok(None) => (),
            Err(problem) => refused_rows.push(v1::RowRefusal {
                row: row.to_string(),
                problem: Some(problem),
                instrument: None,
            }),
        }
    }
    records.sort_by(|a, b| {
        let a = a.identity.as_ref().expect("decoded identity");
        let b = b.identity.as_ref().expect("decoded identity");
        a.source_time
            .as_ref()
            .expect("decoded time")
            .epoch_value
            .cmp(&b.source_time.as_ref().expect("decoded time").epoch_value)
            .then_with(|| a.native_id.cmp(&b.native_id))
    });
    if records.len() + refused_rows.len() > request.page_size as usize {
        return Err(history_problem(v1::HistoricalPageProblemId::AcquisitionBoundExceeded,"the recent list's requested window contains more records than this page; narrow the window or request a larger page"));
    }
    let continuation = if aggregate && native.len() >= request.page_size as usize {
        let boundary = records
            .first()
            .and_then(|r| r.identity.as_ref())
            .and_then(|i| i.source_time.as_ref())
            .ok_or_else(|| {
                history_problem(
                    v1::HistoricalPageProblemId::NoCursorProgress,
                    "MEXC aggregate list supplied no advancing identity",
                )
            })?
            .epoch_value;
        if boundary + 1 >= end
            || records
                .iter()
                .any(|r| r.identity.as_ref().expect("identity").native_id.is_empty())
        {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "a full MEXC aggregate page without native IDs cannot prove an inclusive boundary",
            ));
        }
        Some(v1::HistoricalPageContinuation {
            start_time: Some(source_time(start)),
            end_time_exclusive: Some(source_time(boundary + 1)),
            query_fingerprint_sha256: request.query_fingerprint(),
            native_cursor: Vec::new(),
            boundary_rows: records
                .iter()
                .filter_map(|r| r.identity.clone())
                .filter(|i| i.source_time.as_ref().expect("time").epoch_value == boundary)
                .collect(),
        })
    } else {
        None
    };
    Ok(PublicHistoryReply::GetHistoricalTrades(
        v1::HistoricalTradeResult {
            outcome: Some(v1::historical_trade_result::Outcome::Page(
                v1::HistoricalTradePage {
                    instrument: request.instrument.clone(),
                    records,
                    continuation,
                    observed_at: Some(observed),
                    refused_rows,
                },
            )),
        },
    ))
}

async fn index_candles(
    request: &v1::HistoricalIndexPriceKlineRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    let index = request.index.as_ref().expect("validated index");
    if index.market_type != v1::MarketType::Futures as i32 || index.quote_asset != "USDT" {
        return Err(unavailable(
            "MEXC index candles require a futures USDT native contract symbol",
        ));
    }
    // Resolve the exact native series through the same catalog that admits the contract.
    super::catalog::futures_contract_lookup(&index.native_index_symbol)
        .map_err(|e| ingress(e.to_string()))?
        .resolve(crate::venue::catalog_not_discovered_problem, || {
            unavailable("MEXC index contract is absent from the public catalog")
        })?;
    let metadata = crate::kline_interval::canonical_chart_kline_interval(&request.interval)
        .ok_or_else(|| unavailable("unsupported MEXC historical interval"))?;
    let wire = exi_contract::historical_kline_interval_token(
        v1::ExiVenue::Mexc,
        v1::MarketType::Futures,
        &request.interval,
    )
    .ok_or_else(|| unavailable("unsupported MEXC historical interval"))?;
    let interval = HistoricalInterval {
        canonical: metadata.token,
        boundary: metadata.boundary,
        calendar_week_anchor: Some(CalendarWeekAnchor::Monday),
        wire,
    };
    let start = ms(request
        .continuation
        .as_ref()
        .and_then(|c| c.start_time.as_ref())
        .or(request.start_time.as_ref())
        .expect("validated start"))?;
    let end = ms(request
        .continuation
        .as_ref()
        .and_then(|c| c.end_time_exclusive.as_ref())
        .or(request.end_time_exclusive.as_ref())
        .expect("validated end"))?;
    let cursor = interval
        .align_open_ms(start)
        .map_err(|e| ingress(e.to_string()))?;
    let clock = read(acquisition, "/api/v1/contract/ping", &[], 1).await?;
    let venue_ms = text(payload(&clock).map_err(ingress)?)
        .map_err(ingress)?
        .parse::<i64>()
        .map_err(|_| ingress("MEXC server time is not milliseconds".to_owned()))?;
    let effective_end = interval
        .floor_open_ms(venue_ms)
        .map_err(|e| ingress(e.to_string()))?
        .min(end);
    let page_end = interval
        .page_end_exclusive_ms(cursor, effective_end, request.page_size as usize)
        .map_err(|e| ingress(e.to_string()))?;
    if cursor >= effective_end {
        return Ok(PublicHistoryReply::GetHistoricalIndexPriceKlines(
            v1::HistoricalIndexPriceKlineResult {
                outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(
                    v1::HistoricalIndexPriceKlinePage {
                        index: request.index.clone(),
                        records: Vec::new(),
                        continuation: None,
                        observed_at: Some(observed()?),
                        refused_rows: Vec::new(),
                    },
                )),
            },
        ));
    }
    let response = read(
        acquisition,
        &format!(
            "/api/v1/contract/kline/index_price/{}",
            index.native_index_symbol
        ),
        &[
            ("interval", wire.to_owned()),
            ("start", (cursor / 1000).to_string()),
            ("end", ((page_end - 1) / 1000).to_string()),
        ],
        1,
    )
    .await?;
    let candles = super::historical::decode_price_candles(
        &serde_json::to_vec(&response).map_err(|e| ingress(e.to_string()))?,
        interval,
    )
    .map_err(|e| ingress(e.to_string()))?;
    let records = candles
        .into_iter()
        .filter(|c| {
            let time = c.open_time.as_ref().expect("decoded open").epoch_value;
            time >= cursor
                && time < page_end
                && c.close_time.as_ref().expect("decoded close").epoch_value < end
        })
        .map(|c| v1::HistoricalPriceCandle {
            open_time: c.open_time,
            close_time: c.close_time,
            open: c.open,
            high: c.high,
            low: c.low,
            close: c.close,
        })
        .collect();
    let continuation = (page_end < effective_end).then(|| v1::HistoricalPageContinuation {
        start_time: Some(source_time(page_end)),
        end_time_exclusive: Some(source_time(end)),
        query_fingerprint_sha256: request.query_fingerprint(),
        native_cursor: Vec::new(),
        boundary_rows: Vec::new(),
    });
    Ok(PublicHistoryReply::GetHistoricalIndexPriceKlines(
        v1::HistoricalIndexPriceKlineResult {
            outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(
                v1::HistoricalIndexPriceKlinePage {
                    index: request.index.clone(),
                    records,
                    continuation,
                    observed_at: Some(observed()?),
                    refused_rows: Vec::new(),
                },
            )),
        },
    ))
}
async fn depth(
    request: &v1::RecentDepthCommitRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    let instrument = request.instrument.as_ref().expect("validated instrument");
    if instrument.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable("MEXC spot has no recent depth-commit route"));
    }
    let symbol = super::mexc_futures_wire_symbol(&instrument.venue_symbol)
        .ok_or_else(|| unavailable("MEXC depth commits require a futures USDT symbol"))?;
    let response = read(
        acquisition,
        &format!("/api/v1/contract/depth_commits/{symbol}/{}", request.count),
        &[],
        1,
    )
    .await?;
    let observed = observed()?;
    let native = rows(payload(&response).map_err(ingress)?).map_err(ingress)?;
    let ladder = |row: &Value, key: &str| -> Result<Vec<v1::HistoricalDepthLevel>, v1::Problem> {
        rows(field(row, key).map_err(ingress)?)
            .map_err(ingress)?
            .iter()
            .map(|level| {
                let level = rows(level).map_err(ingress)?;
                if level.len() < 2 {
                    return Err(ingress("short MEXC depth level".to_owned()));
                }
                Ok(v1::HistoricalDepthLevel {
                    price: Some(decimal(&level[0]).map_err(ingress)?),
                    quantity: Some(quantity(
                        decimal(&level[1]).map_err(ingress)?,
                        v1::HistoricalValueUnit::Contracts,
                        None,
                    )),
                })
            })
            .collect()
    };
    let commits = native
        .iter()
        .map(|row| {
            Ok(v1::RecentDepthCommit {
                native_version: token(row, "version").map_err(ingress)?,
                bids: ladder(row, "bids")?,
                asks: ladder(row, "asks")?,
                source_time: None,
                receive_time: Some(acquisition.received_at()?.clone()),
            })
        })
        .collect::<Result<Vec<_>, v1::Problem>>()?;
    Ok(PublicHistoryReply::GetRecentDepthCommits(
        v1::RecentDepthCommitResult {
            outcome: Some(v1::recent_depth_commit_result::Outcome::Page(
                v1::RecentDepthCommitPage {
                    instrument: request.instrument.clone(),
                    commits,
                    observed_at: Some(observed),
                },
            )),
        },
    ))
}
