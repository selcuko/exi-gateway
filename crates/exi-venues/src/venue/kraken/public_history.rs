//! Kraken's admitted public history facts. Analytics without proved units stay unavailable.
use crate::clock::{producer_timestamp_now, receive_timestamp_now, timestamp_scalar};
use crate::venue::dispatch::row_refusal;
use crate::venue::historical::{build_mark_price_kline, HistoricalInterval};
use crate::venue::history_acquisition::{
    history_problem, HistoryAcquisition, PublicHistoryCall, PublicHistoryReply,
};
use crate::venue::{authenticated_from_slice, parse_venue_decimal};
use exi_contract::{historical_kline_interval_token, v1, ValidateContract};
use serde_json::Value;
use std::time::Duration;

pub(super) fn unavailable(detail: &str) -> v1::Problem {
    history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        detail,
    )
}
fn malformed(error: impl std::fmt::Display) -> v1::Problem {
    crate::venue::language::dependency_problem(&format!("Kraken history: {error}"))
}
pub(super) fn value<'a>(row: &'a Value, name: &str) -> Result<&'a Value, v1::Problem> {
    row.get(name)
        .ok_or_else(|| malformed(format!("missing {name}")))
}
pub(super) fn text<'a>(row: &'a Value, name: &str) -> Result<&'a str, v1::Problem> {
    value(row, name)?
        .as_str()
        .ok_or_else(|| malformed(format!("invalid {name}")))
}
pub(super) fn array(row: &Value) -> Result<&[Value], v1::Problem> {
    row.as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| malformed("expected an array"))
}
pub(super) fn decimal(row: &Value) -> Result<v1::ExactDecimal, v1::Problem> {
    let token = match row {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => return Err(malformed("invalid decimal token")),
    };
    parse_venue_decimal(token.as_bytes()).map_err(malformed)
}
pub(super) fn integer(row: &Value) -> Result<i64, v1::Problem> {
    row.as_i64().ok_or_else(|| malformed("invalid integer"))
}
pub(super) fn source_ms(ms: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}
fn seconds(row: &Value) -> Result<v1::Timestamp, v1::Problem> {
    super::response::unix_seconds_value(row, v1::TimestampKind::SourceEvent).map_err(malformed)
}
fn identity(id: String, time: v1::Timestamp) -> v1::HistoricalRecordIdentity {
    v1::HistoricalRecordIdentity {
        native_id: id,
        source_time: Some(time),
        native_sequence: None,
    }
}
fn native(
    instrument: &v1::InstrumentIdentity,
) -> Result<std::sync::Arc<super::catalog::KrakenInstrument>, v1::Problem> {
    super::catalog::catalog_lookup(instrument.market_type(), &instrument.venue_symbol)
        .map_err(malformed)?
        .resolve(crate::venue::catalog_not_discovered_problem, || {
            unavailable("instrument is absent from Kraken's catalog")
        })
}
fn quantity(
    value: v1::ExactDecimal,
    metadata: &super::catalog::KrakenInstrument,
    futures: bool,
) -> v1::HistoricalQuantity {
    v1::HistoricalQuantity {
        value: Some(value),
        unit: if futures {
            v1::HistoricalValueUnit::Contracts
        } else {
            v1::HistoricalValueUnit::BaseAsset
        } as i32,
        asset: (!futures).then(|| metadata.base_asset.clone()),
    }
}

struct Window<'a> {
    start: &'a v1::Timestamp,
    end: &'a v1::Timestamp,
    previous: Option<&'a v1::HistoricalPageContinuation>,
    fingerprint: Vec<u8>,
}
impl<'a> Window<'a> {
    fn new(
        start: &'a Option<v1::Timestamp>,
        end: &'a Option<v1::Timestamp>,
        previous: &'a Option<v1::HistoricalPageContinuation>,
        fingerprint: Vec<u8>,
    ) -> Self {
        let (start, end) = match previous.as_ref() {
            Some(previous) => (
                previous
                    .start_time
                    .as_ref()
                    .expect("validated continuation start"),
                previous
                    .end_time_exclusive
                    .as_ref()
                    .expect("validated continuation end"),
            ),
            None => (
                start.as_ref().expect("validated history start"),
                end.as_ref().expect("validated history end"),
            ),
        };
        Self {
            start,
            end,
            previous: previous.as_ref(),
            fingerprint,
        }
    }
    fn contains(&self, time: &v1::Timestamp) -> bool {
        (timestamp_scalar(self.start)..timestamp_scalar(self.end)).contains(&timestamp_scalar(time))
    }
    fn cursor(&self) -> Result<Option<String>, v1::Problem> {
        self.previous
            .filter(|p| !p.native_cursor.is_empty())
            .map(|p| String::from_utf8(p.native_cursor.clone()).map_err(malformed))
            .transpose()
    }
    fn next(
        &self,
        cursor: Option<String>,
        boundary_rows: Vec<v1::HistoricalRecordIdentity>,
    ) -> Result<Option<v1::HistoricalPageContinuation>, v1::Problem> {
        cursor
            .map(|cursor| {
                if self
                    .previous
                    .is_some_and(|p| p.native_cursor == cursor.as_bytes())
                {
                    return Err(history_problem(
                        v1::HistoricalPageProblemId::NoCursorProgress,
                        "Kraken returned the same continuation",
                    ));
                }
                Ok(v1::HistoricalPageContinuation {
                    start_time: Some(self.start.clone()),
                    end_time_exclusive: Some(self.end.clone()),
                    query_fingerprint_sha256: self.fingerprint.clone(),
                    native_cursor: cursor.into_bytes(),
                    boundary_rows,
                })
            })
            .transpose()
    }
}
async fn read(
    acquisition: &mut HistoryAcquisition<'_>,
    path: &str,
    query: Vec<(&str, String)>,
) -> Result<Value, v1::Problem> {
    let market = if path.starts_with("/0/") {
        v1::MarketType::Spot
    } else {
        v1::MarketType::Futures
    };
    let mut url = acquisition.url(market, path);
    url.query_pairs_mut().clear().extend_pairs(query);
    let body = acquisition
        .read(reqwest::Request::new(reqwest::Method::GET, url), 1)
        .await?;
    let root: Value = authenticated_from_slice(&body).map_err(malformed)?;
    if let Some((code, message)) =
        super::authenticated::envelope_failure(&root, market).map_err(malformed)?
    {
        let retry_after_s = super::authenticated::throttled_retry_after_s(&code);
        if let Some(seconds) = retry_after_s {
            acquisition.record_venue_deferral(
                market,
                Duration::from_secs(seconds),
                &format!("Kraken {code} on a public history read"),
            )?;
        }
        let failure = super::authenticated::KrakenApiFailure {
            http_status: 200,
            kind: super::authenticated::classify_failure(200, &code),
            retry_after_s,
            code: Some(code),
            message,
        };
        return Err(crate::venue::dispatch::private_failure_problem(
            crate::venue::dispatch::read_failure(super::dispatch::kraken_error(
                super::authenticated::KrakenRestClientError::Api(Box::new(failure)),
                None,
            )),
        ));
    }
    Ok(root)
}
fn spot_rows<'a>(root: &'a Value, native: &str) -> Result<&'a [Value], v1::Problem> {
    array(value(value(root, "result")?, native)?)
}

async fn trades(
    request: &v1::HistoricalTradeRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    if request.kind != v1::HistoricalTradeKind::Individual as i32
        || request.native_start_id.is_some()
    {
        return Err(unavailable("Kraken uses time/continuation paging for individual executions; no block/aggregate or trade-ID lookup is admitted"));
    }
    let instrument = request.instrument.as_ref().expect("validated instrument");
    let metadata = native(instrument)?;
    let futures = instrument.market_type == v1::MarketType::Futures as i32;
    let window = Window::new(
        &request.start_time,
        &request.end_time_exclusive,
        &request.continuation,
        request.query_fingerprint(),
    );
    let cursor = window.cursor()?;
    // Spot's last cursor repeats its boundary trade. One extra native row
    // lets a one-record continuation advance without redelivering that ID.
    let wire_count = if !futures && window.previous.is_some() {
        (request.page_size + 1).min(1_000)
    } else {
        request.page_size
    };
    let root = if futures {
        let mut q = vec![
            (
                "since",
                (timestamp_scalar(window.start).div_euclid(1_000_000)).to_string(),
            ),
            (
                "before",
                (-(-timestamp_scalar(window.end)).div_euclid(1_000_000)).to_string(),
            ),
            ("count", request.page_size.to_string()),
            ("sort", "asc".to_owned()),
        ];
        if let Some(c) = cursor {
            q.push(("continuation_token", c));
        }
        read(
            acquisition,
            &format!(
                "/api/history/v3/market/{}/executions",
                metadata.native_symbol
            ),
            q,
        )
        .await?
    } else {
        read(
            acquisition,
            "/0/public/Trades",
            vec![
                ("pair", metadata.native_symbol.clone()),
                ("count", wire_count.to_string()),
                (
                    "since",
                    cursor.unwrap_or_else(|| (timestamp_scalar(window.start) - 1).to_string()),
                ),
            ],
        )
        .await?
    };
    let receive = receive_timestamp_now().map_err(malformed)?;
    let rows = if futures {
        array(value(&root, "elements")?)?
    } else {
        spot_rows(&root, &metadata.native_symbol)?
    };
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    let mut reached_end = false;
    for row in rows {
        let result: Result<Option<v1::HistoricalTrade>, v1::Problem> = (|| {
            let (id, time, price, size, side) = if futures {
                let execution = value(
                    value(value(value(row, "event")?, "Execution")?, "execution")?,
                    "takerOrder",
                )?;
                if text(execution, "tradeable")? != metadata.native_symbol {
                    return Err(malformed("execution has the wrong product"));
                }
                let detail = value(value(value(row, "event")?, "Execution")?, "execution")?;
                (
                    text(detail, "uid")?.to_owned(),
                    source_ms(integer(value(detail, "timestamp")?)?),
                    decimal(value(detail, "price")?)?,
                    decimal(value(detail, "quantity")?)?,
                    match text(execution, "direction")? {
                        "Buy" => Some(v1::OrderSide::Buy as i32),
                        "Sell" => Some(v1::OrderSide::Sell as i32),
                        "Unknown" => None,
                        _ => return Err(malformed("unknown taker direction")),
                    },
                )
            } else {
                let cols = array(row)?;
                if cols.len() != 7 {
                    return Err(malformed("invalid spot trade columns"));
                }
                (
                    cols[6].to_string(),
                    seconds(&cols[2])?,
                    decimal(&cols[0])?,
                    decimal(&cols[1])?,
                    match cols[3].as_str() {
                        Some("b") => Some(v1::OrderSide::Buy as i32),
                        Some("s") => Some(v1::OrderSide::Sell as i32),
                        _ => return Err(malformed("unknown spot side")),
                    },
                )
            };
            if timestamp_scalar(&time) >= timestamp_scalar(window.end) {
                reached_end = true;
            }
            if !window.contains(&time) {
                return Ok(None);
            }
            let record = v1::HistoricalTrade {
                identity: Some(identity(id, time)),
                kind: request.kind,
                price: Some(price),
                quantity: Some(quantity(size, &metadata, futures)),
                taker_side: side,
                quote_quantity: if futures {
                    Some(v1::HistoricalQuantity {
                        value: Some(decimal(value(
                            value(value(value(row, "event")?, "Execution")?, "execution")?,
                            "usdValue",
                        )?)?),
                        unit: v1::HistoricalValueUnit::QuoteAsset as i32,
                        asset: Some("USD".to_owned()),
                    })
                } else {
                    None
                },
                receive_time: Some(receive.clone()),
                ..Default::default()
            };
            record.validate_contract().map_err(malformed)?;
            if !futures {
                if let Some(previous) = window.previous {
                    if previous
                        .already_delivered(record.identity.as_ref().expect("trade identity"))
                        .map_err(malformed)?
                    {
                        return Ok(None);
                    }
                }
            }
            Ok(Some(record))
        })();
        match result {
            Ok(Some(r)) => records.push(r),
            Ok(None) => (),
            Err(p) => refused_rows.push(row_refusal(row.to_string(), &p.detail)),
        }
    }
    let next = if futures {
        root.get("continuationToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    } else if rows.len() == wire_count as usize && !reached_end {
        Some(text(value(&root, "result")?, "last")?.to_owned())
    } else {
        None
    };
    if futures && rows.len() == request.page_size as usize && next.is_none() && !reached_end {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "full Kraken execution page has no continuation",
        ));
    }
    let mut boundary_rows = Vec::new();
    if !futures {
        if let Some(last) = records.last().and_then(|r| r.identity.as_ref()) {
            let time = timestamp_scalar(last.source_time.as_ref().expect("spot trade time"));
            if let Some(previous) = window.previous {
                boundary_rows.extend(
                    previous
                        .boundary_rows
                        .iter()
                        .filter(|r| {
                            r.source_time
                                .as_ref()
                                .is_some_and(|t| timestamp_scalar(t) == time)
                        })
                        .cloned(),
                );
            }
            boundary_rows.extend(
                records
                    .iter()
                    .filter_map(|r| r.identity.as_ref())
                    .filter(|r| {
                        r.source_time
                            .as_ref()
                            .is_some_and(|t| timestamp_scalar(t) == time)
                    })
                    .cloned(),
            );
        }
    }
    Ok(PublicHistoryReply::GetHistoricalTrades(
        v1::HistoricalTradeResult {
            outcome: Some(v1::historical_trade_result::Outcome::Page(
                v1::HistoricalTradePage {
                    instrument: request.instrument.clone(),
                    records,
                    continuation: window.next(next, boundary_rows)?,
                    observed_at: Some(producer_timestamp_now().map_err(malformed)?),
                    refused_rows,
                },
            )),
        },
    ))
}

async fn spread(
    request: &v1::HistoricalBboRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    let instrument = request.instrument.as_ref().expect("validated instrument");
    if instrument.market_type != v1::MarketType::Spot as i32 {
        return Err(unavailable(
            "Kraken futures spread analytics are time buckets with no admitted BBO mapping",
        ));
    }
    let metadata = native(instrument)?;
    let window = Window::new(
        &request.start_time,
        &request.end_time_exclusive,
        &request.continuation,
        request.query_fingerprint(),
    );
    // Read the complete recent set to establish its observed retention boundary.
    let root = read(
        acquisition,
        "/0/public/Spread",
        vec![("pair", metadata.native_symbol.clone())],
    )
    .await?;
    let rows = spot_rows(&root, &metadata.native_symbol)?;
    if rows.is_empty()
        || timestamp_scalar(&seconds(
            array(&rows[0])?
                .first()
                .ok_or_else(|| malformed("empty spread row"))?,
        )?) > timestamp_scalar(window.start)
    {
        return Err(history_problem(v1::HistoricalPageProblemId::OutsideVenueRetention, "Kraken Spread keeps approximately 200 recent observations; the requested start is not covered"));
    }
    let mut records = Vec::new();
    for row in rows {
        let cols = array(row)?;
        if cols.len() != 3 {
            return Err(malformed("invalid spread columns"));
        }
        let time = seconds(&cols[0])?;
        if window.contains(&time) {
            records.push(v1::HistoricalBbo {
                identity: Some(identity(String::new(), time)),
                bid_price: Some(decimal(&cols[1])?),
                ask_price: Some(decimal(&cols[2])?),
                bid_quantity: None,
                ask_quantity: None,
            });
        }
    }
    let mut continuation = None;
    if records.len() > request.page_size as usize {
        let boundary = records[request.page_size as usize]
            .identity
            .as_ref()
            .expect("spread identity")
            .source_time
            .as_ref()
            .expect("spread time")
            .clone();
        records.retain(|r| {
            timestamp_scalar(
                r.identity
                    .as_ref()
                    .expect("spread identity")
                    .source_time
                    .as_ref()
                    .expect("spread time"),
            ) < timestamp_scalar(&boundary)
        });
        if records.is_empty() {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "the spread page cannot hold the complete same-second group without native row IDs",
            ));
        }
        continuation = Some(v1::HistoricalPageContinuation {
            start_time: Some(boundary),
            end_time_exclusive: Some(window.end.clone()),
            query_fingerprint_sha256: window.fingerprint,
            native_cursor: vec![],
            boundary_rows: vec![],
        });
    }
    Ok(PublicHistoryReply::GetHistoricalBbo(
        v1::HistoricalBboResult {
            outcome: Some(v1::historical_bbo_result::Outcome::Page(
                v1::HistoricalBboPage {
                    instrument: request.instrument.clone(),
                    records,
                    continuation,
                    observed_at: Some(producer_timestamp_now().map_err(malformed)?),
                    refused_rows: vec![],
                },
            )),
        },
    ))
}

async fn marks(
    request: &v1::HistoricalMarkPriceRequest,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    let instrument = request.instrument.as_ref().expect("validated instrument");
    if instrument.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable("Kraken Spot has no mark history"));
    }
    let metadata = native(instrument)?;
    let window = Window::new(
        &request.start_time,
        &request.end_time_exclusive,
        &request.continuation,
        request.query_fingerprint(),
    );
    let mut q = vec![
        (
            "since",
            timestamp_scalar(window.start)
                .div_euclid(1_000_000)
                .to_string(),
        ),
        (
            "before",
            (-(-timestamp_scalar(window.end)).div_euclid(1_000_000)).to_string(),
        ),
        ("count", request.page_size.to_string()),
        ("sort", "asc".to_owned()),
    ];
    if let Some(c) = window.cursor()? {
        q.push(("continuation_token", c));
    }
    let root = read(
        acquisition,
        &format!("/api/history/v3/market/{}/price", metadata.native_symbol),
        q,
    )
    .await?;
    let rows = array(value(&root, "elements")?)?;
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    for row in rows {
        let result: Result<Option<v1::HistoricalMarkPrice>, v1::Problem> = (|| {
            let time = source_ms(integer(value(row, "timestamp")?)?);
            if !window.contains(&time) {
                return Ok(None);
            }
            let record = v1::HistoricalMarkPrice {
                identity: Some(identity(text(row, "uid")?.to_owned(), time)),
                price: Some(decimal(value(
                    value(value(row, "event")?, "MarkPriceChanged")?,
                    "price",
                )?)?),
            };
            record.validate_contract().map_err(malformed)?;
            Ok(Some(record))
        })();
        match result {
            Ok(Some(r)) => records.push(r),
            Ok(None) => (),
            Err(p) => refused_rows.push(row_refusal(row.to_string(), &p.detail)),
        }
    }
    let next = root
        .get("continuationToken")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if rows.len() == request.page_size as usize && next.is_none() {
        return Err(history_problem(
            v1::HistoricalPageProblemId::NoCursorProgress,
            "full Kraken mark page has no continuation",
        ));
    }
    Ok(PublicHistoryReply::GetHistoricalMarkPrices(
        v1::HistoricalMarkPriceResult {
            outcome: Some(v1::historical_mark_price_result::Outcome::Page(
                v1::HistoricalMarkPricePage {
                    instrument: request.instrument.clone(),
                    records,
                    continuation: window.next(next, vec![])?,
                    observed_at: Some(producer_timestamp_now().map_err(malformed)?),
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
    if index.market_type != v1::MarketType::Futures as i32 {
        return Err(unavailable("Kraken Spot has no index-candle history"));
    }
    // Kraken charts name the underlying index by the futures product symbol.
    let metadata =
        super::catalog::instrument_for_wire(v1::MarketType::Futures, &index.native_index_symbol)
            .map_err(malformed)?
            .ok_or_else(|| {
                acquisition.catalog_miss(unavailable(
                    "index chart product is absent from Kraken's catalog",
                ))
            })?;
    if metadata.quote_asset != index.quote_asset {
        return Err(unavailable(
            "index quote asset disagrees with Kraken's catalog",
        ));
    }
    let canonical = crate::kline_interval::canonical_chart_kline_interval(&request.interval)
        .ok_or_else(|| unavailable("unsupported Kraken chart interval"))?;
    let wire = historical_kline_interval_token(
        v1::ExiVenue::Kraken,
        v1::MarketType::Futures,
        &request.interval,
    )
    .ok_or_else(|| unavailable("unsupported Kraken chart interval"))?;
    let interval = HistoricalInterval {
        canonical: canonical.token,
        boundary: canonical.boundary,
        calendar_week_anchor: None,
        wire,
    };
    let window = Window::new(
        &request.start_time,
        &request.end_time_exclusive,
        &request.continuation,
        request.query_fingerprint(),
    );
    let start =
        i64::try_from(timestamp_scalar(window.start).div_euclid(1_000_000)).map_err(malformed)?;
    let end =
        i64::try_from(-(-timestamp_scalar(window.end)).div_euclid(1_000_000)).map_err(malformed)?;
    let clock = read(acquisition, "/derivatives/api/v3/tickers", vec![]).await?;
    let now = crate::venue::historical::rfc3339_epoch_ms(
        text(&clock, "serverTime")?,
        "invalid Kraken exchange time",
    )
    .map_err(malformed)?;
    let root = read(
        acquisition,
        &format!("/api/charts/v1/spot/{}/{wire}", metadata.native_symbol),
        vec![
            ("from", start.div_euclid(1000).to_string()),
            ("to", (end - 1).div_euclid(1000).to_string()),
            ("count", request.page_size.to_string()),
        ],
    )
    .await?;
    let mut records = Vec::new();
    let mut last_open = None;
    for row in array(value(&root, "candles")?)? {
        let open = integer(value(row, "time")?)?;
        last_open = Some(open);
        let raw = |name| {
            serde_json::value::RawValue::from_string(value(row, name)?.to_string())
                .map_err(malformed)
        };
        let candle = build_mark_price_kline(
            open,
            interval,
            &raw("open")?,
            &raw("high")?,
            &raw("low")?,
            &raw("close")?,
        )
        .map_err(malformed)?;
        if open < start
            || open >= end
            || interval.advance_open_ms(open, 1).map_err(malformed)? > now
        {
            continue;
        }
        records.push(v1::HistoricalPriceCandle {
            open_time: candle.open_time,
            close_time: candle.close_time,
            open: candle.open,
            high: candle.high,
            low: candle.low,
            close: candle.close,
        });
    }
    let continuation = if value(&root, "more_candles")?.as_bool() == Some(true) {
        let next = interval
            .advance_open_ms(
                last_open.ok_or_else(|| malformed("empty chart claims more candles"))?,
                1,
            )
            .map_err(malformed)?;
        if next <= start {
            return Err(history_problem(
                v1::HistoricalPageProblemId::NoCursorProgress,
                "Kraken index candles did not advance",
            ));
        }
        (next < end).then(|| v1::HistoricalPageContinuation {
            start_time: Some(source_ms(next)),
            end_time_exclusive: Some(window.end.clone()),
            query_fingerprint_sha256: window.fingerprint,
            native_cursor: vec![],
            boundary_rows: vec![],
        })
    } else {
        None
    };
    Ok(PublicHistoryReply::GetHistoricalIndexPriceKlines(
        v1::HistoricalIndexPriceKlineResult {
            outcome: Some(v1::historical_index_price_kline_result::Outcome::Page(
                v1::HistoricalIndexPriceKlinePage {
                    index: request.index.clone(),
                    records,
                    continuation,
                    observed_at: Some(producer_timestamp_now().map_err(malformed)?),
                    refused_rows: vec![],
                },
            )),
        },
    ))
}

pub async fn history(
    call: &PublicHistoryCall,
    acquisition: &mut HistoryAcquisition<'_>,
) -> Result<PublicHistoryReply, v1::Problem> {
    match call {
        PublicHistoryCall::GetHistoricalTrades(r) => trades(r, acquisition).await,
        PublicHistoryCall::GetHistoricalBbo(r) => spread(r, acquisition).await,
        PublicHistoryCall::GetHistoricalMarkPrices(r) => marks(r, acquisition).await,
        PublicHistoryCall::GetHistoricalIndexPriceKlines(r) => index_candles(r, acquisition).await,
        PublicHistoryCall::GetHistoricalOpenInterest(_) => Err(unavailable("Kraken open-interest analytics contain OHLC buckets without a documented scalar/unit mapping")),
        PublicHistoryCall::GetHistoricalLongShortRatios(_) | PublicHistoryCall::GetHistoricalTopTraderRatios(_) => Err(unavailable("Kraken analytics do not establish the requested account/position ratio and source population; ratio must not be relabeled")),
        PublicHistoryCall::GetHistoricalTakerVolumes(_) => Err(unavailable("Kraken trade-volume and aggressor-differential do not state separate buy/sell or long/short volumes")),
        PublicHistoryCall::GetHistoricalLiquidations(_) => Err(unavailable("Kraken liquidation-volume is aggregate chart data, not native liquidation orders")),
        PublicHistoryCall::GetRecentDepthCommits(_) => Err(unavailable("Kraken public order events and orderbook analytics are not complete L2 commits")),
        _ => Err(unavailable("Kraken offers no admitted source for this history kind")),
    }
}
