//! Manual public REST history capture through EXI's own readers.
//!
//! The catalog is read through EXI's catalog discovery. Every reader call then
//! runs the venue's own request builder, decoder and history acquisition
//! against loopback origins; a relay forwards each exact path and query to the
//! venue's production origin and retains the venue's answer before EXI reads
//! it. The suite later serves the same bytes back to the same readers.

use exi_capture::capture_format::{self, encode_message, file_digest, CatalogResponse, Completion};
use exi_capture::rest_format::{
    self, FundingPage, KlinePage, Origins, Output, Reader, RestCall, RestExchange, RestManifest,
    REST_SCHEMA,
};
use exi_contract::v1;
use exi_gateway::catalog::{CatalogObservation, CatalogObserver};
use exi_gateway::{
    capture_rest_share_from_settings, CatalogDiscovery, CatalogRegistry, ExiConfig, RestAuthority,
    RestShare, SafetyReservations,
};
use exi_venues::clock::{epoch_ms_now, receive_timestamp_now};
use exi_venues::venue::historical::source_timestamp_ms;
use exi_venues::venue::history_acquisition::{PublicHistoryCall as C, PublicHistoryReply};
use exi_venues::venue_registry;
use serde_json::Value;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

type Fallible<T> = Result<T, Box<dyn Error>>;

const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Binance's spot catalog alone is about 17 MiB.
const MAX_CATALOG_BYTES: usize = 32 * 1024 * 1024;
const MAX_TOTAL_BYTES: u64 = 128 * 1024 * 1024;
const CATALOG_TIMEOUT: Duration = Duration::from_secs(120);
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
const MINUTE_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;
/// Intervals whose open span a capture reads; five minutes is Coinbase spot's
/// one live candle interval.
const OPEN_SPAN_INTERVALS: [&str; 2] = ["5m", "1h"];

struct Arguments {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    instrument: String,
    output: PathBuf,
    revision: String,
    egress_ip: IpAddr,
    /// The reader labels this capture asks; every reader when absent.
    readers: Option<Vec<String>>,
}

impl Arguments {
    fn read() -> Fallible<Self> {
        let mut fields = BTreeMap::new();
        let mut args = std::env::args().skip(1);
        while let Some(key) = args.next() {
            let value = args.next().ok_or("each capture option requires a value")?;
            if fields.insert(key, value).is_some() {
                return Err("duplicate capture option".into());
            }
        }
        let mut take = |name: &str| fields.remove(name).ok_or_else(|| format!("missing {name}"));
        let venue = exi_contract::parse_venue_name(&take("--venue")?).ok_or("unknown venue")?;
        let market = exi_contract::parse_market_name(&take("--market")?).ok_or("unknown market")?;
        let instrument = take("--instrument")?;
        let output: PathBuf = take("--output")?.into();
        let revision = take("--revision")?;
        let egress_ip: IpAddr = take("--egress-ip")?.parse()?;
        let readers = fields
            .remove("--readers")
            .map(|labels| {
                labels
                    .split(',')
                    .map(|label| {
                        rest_format::READERS
                            .contains(&label)
                            .then(|| label.to_owned())
                            .ok_or_else(|| format!("unknown reader {label}"))
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        if !fields.is_empty()
            || instrument.is_empty()
            || egress_ip.is_unspecified()
            || revision.len() != 40
            || !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("invalid capture identity".into());
        }
        if output.exists() {
            return Err("capture output already exists".into());
        }
        Ok(Self {
            venue,
            market,
            instrument,
            output,
            revision,
            egress_ip,
            readers,
        })
    }
}

/// Files written so far and the hashed-byte bound.
struct Store {
    directory: PathBuf,
    used: u64,
    next: u32,
}

impl Store {
    fn write(&mut self, prefix: &str, body: &[u8]) -> io::Result<String> {
        self.used = self
            .used
            .checked_add(body.len() as u64)
            .filter(|used| *used <= MAX_TOTAL_BYTES)
            .ok_or_else(|| io::Error::other("capture reached its hashed-byte bound"))?;
        let file = format!("{prefix}/{:04}.body", self.next);
        self.next += 1;
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.directory.join(&file))?;
        output.write_all(body)?;
        output.sync_all()?;
        Ok(file)
    }
}

struct CatalogSink {
    store: Arc<Mutex<Store>>,
    records: Mutex<Vec<CatalogResponse>>,
}

impl CatalogObserver for CatalogSink {
    fn max_response_bytes(&self) -> io::Result<usize> {
        Ok(MAX_CATALOG_BYTES)
    }

    fn observe(&self, response: CatalogObservation<'_>) -> io::Result<()> {
        let file = self
            .store
            .lock()
            .map_err(|_| io::Error::other("capture store poisoned"))?
            .write("catalogs", response.body)?;
        let mut records = self
            .records
            .lock()
            .map_err(|_| io::Error::other("catalog records poisoned"))?;
        let index = u32::try_from(records.len()).map_err(io::Error::other)?;
        records.push(CatalogResponse {
            index,
            file,
            requested_url: response.requested_url.to_string(),
            effective_url: response.effective_url.to_string(),
            status: response.status,
            observed_at: encode_message(response.observed_at),
        });
        Ok(())
    }
}

/// The relay: loopback origins that forward to the venue and retain answers.
struct Relay {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    store: Arc<Mutex<Store>>,
    exchanges: Arc<Mutex<Vec<RestExchange>>>,
    failure: Arc<Mutex<Option<String>>>,
}

fn framing(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "content-length" | "transfer-encoding" | "connection" | "keep-alive"
    )
}

async fn forward(
    target: &str,
    named: Option<&str>,
    request_head: &str,
    origin: &'static str,
    upstream: &url::Url,
    client: &reqwest::Client,
    relay: &Relay,
) -> Fallible<(u16, Vec<[String; 2]>, Vec<u8>)> {
    // A candle or funding reader names the production URL it built; the
    // history readers ask the configured origin.
    let url = match named {
        Some(named) => {
            let url = url::Url::parse(named)?;
            let local = format!(
                "{}{}",
                url.path(),
                url.query()
                    .map(|query| format!("?{query}"))
                    .unwrap_or_default()
            );
            if url.scheme() != "https" || local != target {
                return Err("the named production URL does not match the request".into());
            }
            url
        }
        None => {
            let mut base = upstream.as_str().trim_end_matches('/').to_owned();
            base.push_str(target);
            url::Url::parse(&base)?
        }
    };
    let selecting_headers =
        rest_format::answer_selecting_headers(relay.venue, relay.market, request_head);
    let mut request = client.get(url.clone());
    for line in request_head.lines().skip(1) {
        let Some((name, value)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("host")
            || name.eq_ignore_ascii_case(rest_format::UPSTREAM_HEADER)
            || framing(name)
        {
            continue;
        }
        request = request.header(name, value.trim());
    }
    let response = request.send().await?;
    let status = response.status().as_u16();
    let effective = response.url().clone();
    let headers: Vec<[String; 2]> = response
        .headers()
        .iter()
        .map(|(name, value)| {
            [
                name.as_str().to_owned(),
                String::from_utf8_lossy(value.as_bytes()).into_owned(),
            ]
        })
        .collect();
    if headers.iter().any(|[name, value]| {
        name.eq_ignore_ascii_case("content-encoding") && !value.eq_ignore_ascii_case("identity")
    }) {
        return Err("the venue encoded its answer; exact bytes cannot be relayed".into());
    }
    let mut response = response;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len() + chunk.len() > MAX_BODY_BYTES {
            return Err("a venue answer exceeded the 16 MiB bound".into());
        }
        body.extend_from_slice(&chunk);
    }
    let observed = receive_timestamp_now()?;
    let file = relay
        .store
        .lock()
        .map_err(|_| "capture store poisoned")?
        .write("responses", &body)?;
    let mut exchanges = relay
        .exchanges
        .lock()
        .map_err(|_| "exchange log poisoned")?;
    let index = u32::try_from(exchanges.len())?;
    exchanges.push(RestExchange {
        index,
        file,
        origin: origin.to_owned(),
        target: target.to_owned(),
        selecting_headers,
        upstream_url: url.to_string(),
        effective_url: effective.to_string(),
        status,
        headers: headers.clone(),
        observed_at: encode_message(&observed),
    });
    Ok((status, headers, body))
}

async fn relay_connection(
    mut stream: tokio::net::TcpStream,
    origin: &'static str,
    upstream: url::Url,
    client: reqwest::Client,
    relay: Arc<Relay>,
) -> io::Result<()> {
    let mut head = Vec::new();
    let mut buffer = [0_u8; 4096];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let count = stream.read(&mut buffer).await?;
        if count == 0 || head.len() > 65_536 {
            return Ok(());
        }
        head.extend_from_slice(&buffer[..count]);
    }
    let text = String::from_utf8_lossy(&head).into_owned();
    let mut line = text.lines().next().unwrap_or_default().split_whitespace();
    let method = line.next().unwrap_or_default().to_owned();
    let target = line.next().unwrap_or_default().to_owned();
    let named = text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case(rest_format::UPSTREAM_HEADER)
            .then(|| value.trim().to_owned())
    });
    let (status, headers, body) = if method != "GET" || !target.starts_with('/') {
        if let Ok(mut failure) = relay.failure.lock() {
            failure.get_or_insert_with(|| format!("a reader sent {method} {target}"));
        }
        (405, Vec::new(), Vec::new())
    } else {
        match forward(
            &target,
            named.as_deref(),
            &text,
            origin,
            &upstream,
            &client,
            &relay,
        )
        .await
        {
            Ok(answer) => answer,
            Err(error) => {
                if let Ok(mut failure) = relay.failure.lock() {
                    failure.get_or_insert_with(|| format!("relay {target}: {error}"));
                }
                (502, Vec::new(), Vec::new())
            }
        }
    };
    let mut response = format!("HTTP/1.1 {status} Relay\r\n");
    for [name, value] in headers.iter().filter(|[name, _]| !framing(name)) {
        response.push_str(&format!("{name}: {value}\r\n"));
    }
    response.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    stream.write_all(response.as_bytes()).await?;
    stream.write_all(&body).await?;
    stream.shutdown().await
}

async fn relay_origin(
    origin: &'static str,
    upstream: url::Url,
    relay: Arc<Relay>,
) -> Fallible<(url::Url, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let url = url::Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let upstream = upstream.clone();
            let client = client.clone();
            let relay = Arc::clone(&relay);
            tokio::spawn(async move {
                let _ = relay_connection(stream, origin, upstream, client, relay).await;
            });
        }
    });
    Ok((url, task))
}

// ------------------------------------------------------------------ plan

fn ts(ms: i64) -> Option<v1::Timestamp> {
    Some(source_timestamp_ms(ms))
}

fn floor(value: i64, unit: i64) -> i64 {
    value.div_euclid(unit) * unit
}

fn instrument_scope(instrument: &v1::InstrumentIdentity) -> Option<v1::HistoricalStatisticsScope> {
    Some(v1::HistoricalStatisticsScope {
        scope: Some(v1::historical_statistics_scope::Scope::Instrument(
            instrument.clone(),
        )),
    })
}

fn currency_scope(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    currency: &str,
) -> Option<v1::HistoricalStatisticsScope> {
    Some(v1::HistoricalStatisticsScope {
        scope: Some(v1::historical_statistics_scope::Scope::Currency(
            v1::CurrencyStatisticsIdentity {
                venue: venue as i32,
                market_type: market as i32,
                currency: currency.to_owned(),
            },
        )),
    })
}

fn index(venue: v1::ExiVenue, symbol: &str, quote: &str) -> Option<v1::IndexIdentity> {
    Some(v1::IndexIdentity {
        venue: venue as i32,
        market_type: v1::MarketType::Futures as i32,
        native_index_symbol: symbol.to_owned(),
        quote_asset: quote.to_owned(),
    })
}

const ORDINARY: i32 = v1::DemandClass::Ordinary as i32;

/// Raw catalog fields the plan needs and EXI's identity does not carry.
fn raw_field(
    catalogs: &[Vec<u8>],
    list: &str,
    key: &str,
    native: &str,
    field: &str,
) -> Option<String> {
    catalogs.iter().find_map(|body| {
        let json: Value = serde_json::from_slice(body).ok()?;
        json.pointer(list)?
            .as_array()?
            .iter()
            .find(|row| row[key].as_str() == Some(native))
            .and_then(|row| row[field].as_str().map(str::to_owned))
    })
}

struct Plan<'a> {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    instrument: &'a v1::InstrumentIdentity,
    native: &'a str,
    quote: String,
    base: String,
    now_ms: i64,
}

impl Plan<'_> {
    fn candles(&self, cap: u32) -> KlinePage {
        let end = floor(self.now_ms, MINUTE_MS) - 5 * MINUTE_MS;
        KlinePage {
            interval: "1m".to_owned(),
            cursor_ms: end - 60 * MINUTE_MS,
            end_inclusive_ms: end - 1,
            page_end_exclusive_ms: end,
            page_size: 60,
            wire_page_size: 60.min(cap),
        }
    }

    /// The one-candle page of the span open at this plan's time.
    fn open_span(&self, interval: &str) -> Option<Reader> {
        let interval = rest_format::interval(self.venue, self.market, interval, false).ok()?;
        let request = exi_venues::venue::historical::KlinePageRequest::open_span(
            self.instrument,
            self.market,
            interval,
            self.now_ms,
        )
        .ok()?;
        Some(Reader::OpenSpanKlines(
            self.instrument.clone(),
            KlinePage {
                interval: interval.canonical.to_owned(),
                cursor_ms: request.cursor_ms,
                end_inclusive_ms: request.end_inclusive_ms,
                page_end_exclusive_ms: request.page_end_exclusive_ms,
                page_size: request.page_size,
                wire_page_size: request.wire_page_size,
            },
        ))
    }

    fn funding(&self) -> FundingPage {
        let end = floor(self.now_ms, HOUR_MS);
        FundingPage {
            start_ms: end - 3 * DAY_MS,
            end_exclusive_ms: end,
            observed_at_ms: self.now_ms,
            page_size: 100,
        }
    }

    fn minute_window(&self) -> (i64, i64) {
        let end = floor(self.now_ms, MINUTE_MS) - 5 * MINUTE_MS;
        (end - MINUTE_MS, end)
    }

    fn trades(&self, kind: v1::HistoricalTradeKind, (start, end): (i64, i64), size: u32) -> Reader {
        Reader::History(C::GetHistoricalTrades(v1::HistoricalTradeRequest {
            instrument: Some(self.instrument.clone()),
            start_time: ts(start),
            end_time_exclusive: ts(end),
            page_size: size,
            continuation: None,
            demand_class: ORDINARY,
            credential_account: None,
            kind: kind as i32,
            native_start_id: None,
        }))
    }

    /// A recent list: the last seconds before the capture.
    fn recent_trades(&self, size: u32) -> Reader {
        self.trades(
            v1::HistoricalTradeKind::Individual,
            (self.now_ms - 2_000, self.now_ms),
            size,
        )
    }

    fn index_klines(&self, index: Option<v1::IndexIdentity>) -> Reader {
        let (start, end) = (
            self.candles(60).cursor_ms,
            self.candles(60).page_end_exclusive_ms,
        );
        Reader::History(C::GetHistoricalIndexPriceKlines(
            v1::HistoricalIndexPriceKlineRequest {
                index,
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 60,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
                interval: "1m".to_owned(),
            },
        ))
    }

    fn rate_klines(&self) -> Reader {
        let page = self.candles(60);
        Reader::History(C::GetHistoricalRateKlines(v1::HistoricalRateKlineRequest {
            instrument: Some(self.instrument.clone()),
            start_time: ts(page.cursor_ms),
            end_time_exclusive: ts(page.page_end_exclusive_ms),
            page_size: 60,
            continuation: None,
            demand_class: ORDINARY,
            credential_account: None,
            interval: "1m".to_owned(),
            kind: v1::HistoricalRateKind::PremiumIndex as i32,
        }))
    }

    /// Statistics over whole periods that ended before the capture.
    fn statistics_window(&self, interval: &str, count: i64) -> (i64, i64) {
        let unit = if interval == "1d" { DAY_MS } else { HOUR_MS };
        let end = floor(self.now_ms, unit) - if interval == "1d" { 0 } else { unit };
        (end - count * unit, end)
    }

    fn open_interest(
        &self,
        scope: Option<v1::HistoricalStatisticsScope>,
        interval: &str,
    ) -> Reader {
        let (start, end) = self.statistics_window(interval, 24);
        Reader::History(C::GetHistoricalOpenInterest(
            v1::HistoricalOpenInterestRequest {
                scope,
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 24,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
                interval: interval.to_owned(),
            },
        ))
    }

    fn long_short(
        &self,
        scope: Option<v1::HistoricalStatisticsScope>,
        interval: &str,
        kind: v1::HistoricalRatioKind,
    ) -> Reader {
        let (start, end) = self.statistics_window(interval, 24);
        Reader::History(C::GetHistoricalLongShortRatios(
            v1::HistoricalLongShortRatioRequest {
                scope,
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 24,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
                interval: interval.to_owned(),
                kind: kind as i32,
            },
        ))
    }

    fn top_trader(&self, interval: &str, kind: v1::HistoricalRatioKind) -> Reader {
        let (start, end) = self.statistics_window(interval, 24);
        Reader::History(C::GetHistoricalTopTraderRatios(
            v1::HistoricalTopTraderRatioRequest {
                scope: instrument_scope(self.instrument),
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 24,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
                interval: interval.to_owned(),
                kind: kind as i32,
            },
        ))
    }

    fn taker(&self, interval: &str) -> Reader {
        let (start, end) = self.statistics_window(interval, 24);
        Reader::History(C::GetHistoricalTakerVolumes(
            v1::HistoricalTakerVolumeRequest {
                scope: instrument_scope(self.instrument),
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 24,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
                interval: interval.to_owned(),
            },
        ))
    }

    /// Every reader this venue and market implement, with admitted parameters.
    fn calls(&self, catalogs: &[Vec<u8>]) -> Vec<Reader> {
        use v1::ExiVenue as V;
        use v1::HistoricalRatioKind as Ratio;
        use v1::HistoricalTradeKind as Kind;
        let futures = self.market == v1::MarketType::Futures;
        let instrument = self.instrument.clone();
        let mut calls = Vec::new();
        let cap = venue_registry::declaration(self.venue)
            .market(self.market)
            .and_then(|market| market.kline_page_cap)
            .unwrap_or(u32::MAX);
        // The open spans come first, so the plan's time is still inside them.
        calls.extend(
            OPEN_SPAN_INTERVALS
                .iter()
                .filter_map(|interval| self.open_span(interval)),
        );
        calls.push(Reader::Klines(instrument.clone(), self.candles(cap)));
        let adapter = venue_registry::venue(self.venue).expect("declared venue");
        if futures {
            if let Some(mark) = adapter.mark_price_history(v1::MarketType::Futures) {
                calls.push(Reader::MarkPriceKlines(
                    instrument.clone(),
                    self.candles(mark.page_cap()),
                ));
            }
            if adapter.funding_history(v1::MarketType::Futures).is_some() {
                calls.push(Reader::FundingRates(instrument.clone(), self.funding()));
            }
        }
        let minute = self.minute_window();
        match (self.venue, futures) {
            (V::Binance, false) => {
                calls.push(self.recent_trades(1000));
                calls.push(self.trades(Kind::Aggregate, minute, 1000));
            }
            (V::Binance, true) => {
                calls.push(self.recent_trades(1000));
                calls.push(self.trades(Kind::Aggregate, minute, 1000));
                calls.push(self.index_klines(index(self.venue, self.native, &self.quote)));
                calls.push(Reader::History(C::GetHistoricalContinuousKlines(
                    v1::HistoricalContinuousKlineRequest {
                        contract_group: Some(v1::ContractGroupIdentity {
                            venue: self.venue as i32,
                            market_type: v1::MarketType::Futures as i32,
                            native_pair: self.native.to_owned(),
                            contract_period: v1::ContractPeriod::Perpetual as i32,
                            settlement_asset: self.quote.clone(),
                        }),
                        start_time: ts(self.candles(60).cursor_ms),
                        end_time_exclusive: ts(self.candles(60).page_end_exclusive_ms),
                        page_size: 60,
                        continuation: None,
                        demand_class: ORDINARY,
                        credential_account: None,
                        interval: "1m".to_owned(),
                    },
                )));
                calls.push(self.rate_klines());
                calls.push(self.open_interest(instrument_scope(self.instrument), "1h"));
                calls.push(self.long_short(
                    instrument_scope(self.instrument),
                    "1h",
                    Ratio::Accounts,
                ));
                calls.push(self.taker("1h"));
            }
            (V::Bybit, false) => calls.push(self.recent_trades(60)),
            (V::Bybit, true) => {
                calls.push(self.recent_trades(1000));
                calls.push(self.index_klines(index(self.venue, self.native, &self.quote)));
                calls.push(self.rate_klines());
                calls.push(self.open_interest(instrument_scope(self.instrument), "1h"));
                calls.push(self.long_short(
                    instrument_scope(self.instrument),
                    "1h",
                    Ratio::Accounts,
                ));
            }
            (V::Okx, false) => {
                calls.push(self.trades(Kind::Individual, minute, 100));
                calls.push(self.long_short(
                    currency_scope(self.venue, self.market, &self.base),
                    "1d",
                    Ratio::MarginLoans,
                ));
            }
            (V::Okx, true) => {
                calls.push(self.trades(Kind::Individual, minute, 100));
                calls.push(self.index_klines(index(
                    self.venue,
                    &format!("{}-{}", self.base, self.quote),
                    &self.quote,
                )));
                calls.push(self.open_interest(instrument_scope(self.instrument), "1d"));
                calls.push(
                    self.open_interest(currency_scope(self.venue, self.market, &self.base), "1d"),
                );
                calls.push(self.long_short(
                    instrument_scope(self.instrument),
                    "1d",
                    Ratio::Accounts,
                ));
                calls.push(self.long_short(
                    currency_scope(self.venue, self.market, &self.base),
                    "1d",
                    Ratio::Accounts,
                ));
                calls.push(self.top_trader("1d", Ratio::Accounts));
                calls.push(self.top_trader("1d", Ratio::Positions));
                calls.push(self.taker("1d"));
            }
            (V::Mexc, false) => {
                calls.push(self.recent_trades(1000));
                calls.push(self.trades(Kind::Aggregate, minute, 1000));
            }
            (V::Mexc, true) => {
                calls.push(self.recent_trades(100));
                calls.push(self.index_klines(index(self.venue, self.native, &self.quote)));
                calls.push(Reader::History(C::GetRecentDepthCommits(
                    v1::RecentDepthCommitRequest {
                        instrument: Some(instrument.clone()),
                        count: 20,
                        demand_class: ORDINARY,
                    },
                )));
            }
            (V::Kraken, false) => {
                calls.push(self.trades(Kind::Individual, minute, 1000));
                calls.push(Reader::History(C::GetHistoricalBbo(
                    v1::HistoricalBboRequest {
                        instrument: Some(instrument.clone()),
                        start_time: ts(self.now_ms - 10_000),
                        end_time_exclusive: ts(self.now_ms),
                        page_size: 1000,
                        continuation: None,
                        demand_class: ORDINARY,
                        credential_account: None,
                    },
                )));
            }
            (V::Kraken, true) => {
                calls.push(self.trades(Kind::Individual, minute, 1000));
                calls.push(Reader::History(C::GetHistoricalMarkPrices(
                    v1::HistoricalMarkPriceRequest {
                        instrument: Some(instrument.clone()),
                        start_time: ts(minute.0),
                        end_time_exclusive: ts(minute.1),
                        page_size: 1000,
                        continuation: None,
                        demand_class: ORDINARY,
                        credential_account: None,
                    },
                )));
                calls.push(self.index_klines(index(self.venue, self.native, &self.quote)));
            }
            (V::Kucoin, false) => calls.push(self.recent_trades(100)),
            (V::Kucoin, true) => {
                calls.push(self.recent_trades(100));
                let symbol = raw_field(catalogs, "/data", "symbol", self.native, "indexSymbol");
                if let Some(symbol) = symbol {
                    let identity = index(self.venue, &symbol, &self.quote);
                    calls.push(Reader::History(C::GetHistoricalIndexPrices(
                        v1::HistoricalIndexPriceRequest {
                            index: identity.clone(),
                            start_time: ts(minute.0),
                            end_time_exclusive: ts(minute.1),
                            page_size: 100,
                            continuation: None,
                            demand_class: ORDINARY,
                            credential_account: None,
                        },
                    )));
                    calls.push(self.index_klines(identity));
                }
                calls.push(self.rate_klines());
                calls.push(self.open_interest(instrument_scope(self.instrument), "1d"));
            }
            (V::Coinbase, false) => calls.push(self.trades(Kind::Individual, minute, 1000)),
            (V::Coinbase, true) => {
                calls.push(self.trades(Kind::Individual, minute, 1000));
                let symbol = raw_field(
                    catalogs,
                    "/result",
                    "instrument_name",
                    self.native,
                    "price_index",
                );
                if let Some(symbol) = symbol {
                    calls.push(Reader::History(C::GetRecentIndexPrices(
                        v1::RecentIndexPriceRequest {
                            index: index(self.venue, &symbol, &self.quote),
                            demand_class: ORDINARY,
                        },
                    )));
                }
            }
            (V::Gateio, false) => calls.push(self.trades(Kind::Individual, minute, 1000)),
            (V::Gateio, true) => {
                calls.push(self.trades(Kind::Individual, minute, 1000));
                calls.push(self.index_klines(index(
                    self.venue,
                    &format!("index_{}", self.native),
                    &self.quote,
                )));
                calls.push(self.open_interest(instrument_scope(self.instrument), "1h"));
                calls.push(self.long_short(
                    instrument_scope(self.instrument),
                    "1h",
                    Ratio::Accounts,
                ));
                calls.push(self.top_trader("1h", Ratio::Accounts));
                calls.push(self.top_trader("1h", Ratio::Positions));
                calls.push(self.taker("1h"));
                let end = floor(self.now_ms, HOUR_MS);
                calls.push(Reader::History(C::GetHistoricalLiquidations(
                    v1::HistoricalLiquidationRequest {
                        instrument: Some(instrument.clone()),
                        start_time: ts(end - HOUR_MS),
                        end_time_exclusive: ts(end),
                        page_size: 1000,
                        continuation: None,
                        demand_class: ORDINARY,
                        credential_account: None,
                        kind: v1::HistoricalLiquidationKind::Order as i32,
                    },
                )));
            }
            _ => {}
        }
        // Every other reader kind is asked once with ordinary parameters, so
        // the capture records what EXI answers where it has no reader.
        let planned: std::collections::BTreeSet<&str> = calls.iter().map(Reader::label).collect();
        for label in rest_format::READERS {
            if !planned.contains(label) {
                calls.push(self.default_call(label));
            }
        }
        calls
    }

    fn default_call(&self, label: &str) -> Reader {
        use v1::HistoricalRatioKind as Ratio;
        let instrument = self.instrument.clone();
        let (start, end) = self.minute_window();
        let identity = index(self.venue, self.native, &self.quote);
        match label {
            "mark_price_klines" => Reader::MarkPriceKlines(instrument, self.candles(60)),
            "funding_rates" => Reader::FundingRates(instrument, self.funding()),
            "bbo" => Reader::History(C::GetHistoricalBbo(v1::HistoricalBboRequest {
                instrument: Some(instrument),
                start_time: ts(start),
                end_time_exclusive: ts(end),
                page_size: 100,
                continuation: None,
                demand_class: ORDINARY,
                credential_account: None,
            })),
            "mark_prices" => {
                Reader::History(C::GetHistoricalMarkPrices(v1::HistoricalMarkPriceRequest {
                    instrument: Some(instrument),
                    start_time: ts(start),
                    end_time_exclusive: ts(end),
                    page_size: 100,
                    continuation: None,
                    demand_class: ORDINARY,
                    credential_account: None,
                }))
            }
            "index_prices" => Reader::History(C::GetHistoricalIndexPrices(
                v1::HistoricalIndexPriceRequest {
                    index: identity,
                    start_time: ts(start),
                    end_time_exclusive: ts(end),
                    page_size: 100,
                    continuation: None,
                    demand_class: ORDINARY,
                    credential_account: None,
                },
            )),
            "index_price_klines" => self.index_klines(identity),
            "open_interest" => self.open_interest(instrument_scope(self.instrument), "1h"),
            "long_short_ratios" => {
                self.long_short(instrument_scope(self.instrument), "1h", Ratio::Accounts)
            }
            "top_trader_ratios" => self.top_trader("1h", Ratio::Accounts),
            "taker_volumes" => self.taker("1h"),
            "liquidations" => Reader::History(C::GetHistoricalLiquidations(
                v1::HistoricalLiquidationRequest {
                    instrument: Some(instrument),
                    start_time: ts(start),
                    end_time_exclusive: ts(end),
                    page_size: 100,
                    continuation: None,
                    demand_class: ORDINARY,
                    credential_account: None,
                    kind: v1::HistoricalLiquidationKind::Order as i32,
                },
            )),
            "continuous_klines" => Reader::History(C::GetHistoricalContinuousKlines(
                v1::HistoricalContinuousKlineRequest {
                    contract_group: Some(v1::ContractGroupIdentity {
                        venue: self.venue as i32,
                        market_type: v1::MarketType::Futures as i32,
                        native_pair: self.native.to_owned(),
                        contract_period: v1::ContractPeriod::Perpetual as i32,
                        settlement_asset: self.quote.clone(),
                    }),
                    start_time: ts(start),
                    end_time_exclusive: ts(end),
                    page_size: 60,
                    continuation: None,
                    demand_class: ORDINARY,
                    credential_account: None,
                    interval: "1m".to_owned(),
                },
            )),
            "rate_klines" => self.rate_klines(),
            "recent_depth_commits" => {
                Reader::History(C::GetRecentDepthCommits(v1::RecentDepthCommitRequest {
                    instrument: Some(instrument),
                    count: 20,
                    demand_class: ORDINARY,
                }))
            }
            "recent_index_prices" => {
                Reader::History(C::GetRecentIndexPrices(v1::RecentIndexPriceRequest {
                    index: identity,
                    demand_class: ORDINARY,
                }))
            }
            _ => self.trades(v1::HistoricalTradeKind::Individual, (start, end), 100),
        }
    }
}

fn refused_as_outside_retention(output: &Output) -> bool {
    let id = v1::HistoricalPageProblemId::OutsideVenueRetention as u32;
    let Output::History(PublicHistoryReply::GetHistoricalTrades(result)) = output else {
        return false;
    };
    matches!(&result.outcome, Some(v1::historical_trade_result::Outcome::Problem(problem)) if problem.error_id == id)
}

/// A recent list asked again over its last second, once.
fn narrowed(reader: &Reader, now_ms: i64) -> Option<Reader> {
    let Reader::History(C::GetHistoricalTrades(request)) = reader else {
        return None;
    };
    let mut request = request.clone();
    request.start_time = ts(now_ms - 1_000);
    request.end_time_exclusive = ts(now_ms);
    Some(Reader::History(C::GetHistoricalTrades(request)))
}

// ------------------------------------------------------------------- run

async fn observe(
    args: &Arguments,
    share: RestShare,
    manifest: &mut RestManifest,
    store: Arc<Mutex<Store>>,
) -> Fallible<()> {
    let mut config = ExiConfig::public()?;
    config.bind_local_defaults()?;
    config.venues.retain(|config| config.venue == args.venue);
    let production = config
        .venues
        .first()
        .ok_or("venue has no public configuration")?
        .endpoints();
    let adapter = venue_registry::venue(args.venue).ok_or("venue has no adapter")?;
    let registry = Arc::new(CatalogRegistry::new(&config)?);
    let authority = RestAuthority::with_share(
        &config.venues,
        args.egress_ip,
        &[],
        share,
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )?;
    let sink = Arc::new(CatalogSink {
        store: Arc::clone(&store),
        records: Mutex::new(Vec::new()),
    });
    let discovery =
        CatalogDiscovery::new(&config, registry, authority.clone())?.with_observer(sink.clone());
    let scope = v1::CatalogScope {
        venue: args.venue as i32,
        market_type: args.market as i32,
    };
    let published = tokio::time::timeout(CATALOG_TIMEOUT, discovery.refresh(&scope)).await??;
    manifest.catalogs = std::mem::take(
        &mut *sink
            .records
            .lock()
            .map_err(|_| "catalog records poisoned")?,
    );
    let mut matching = published.instruments.iter().filter(|record| {
        record
            .provenance
            .as_ref()
            .is_some_and(|source| source.native_symbol == args.instrument)
    });
    let record = matching
        .next()
        .ok_or("requested native instrument is not admitted by the captured catalog")?;
    if matching.next().is_some() {
        return Err("native instrument has ambiguous catalog identity".into());
    }
    let instrument = record
        .instrument
        .clone()
        .ok_or("catalog record has no identity")?;
    // The suite rebuilds the catalog from these bodies, so the plan uses the
    // same reading, which also loads the venue's own catalog state.
    let directory = store
        .lock()
        .map_err(|_| "capture store poisoned")?
        .directory
        .clone();
    let mut bodies = Vec::new();
    let mut observed = None;
    for response in &manifest.catalogs {
        if (200..300).contains(&response.status) {
            bodies.push(std::fs::read(directory.join(&response.file))?);
            observed = Some(capture_format::decode_message::<v1::Timestamp>(
                &response.observed_at,
            )?);
        }
    }
    let slices: Vec<&[u8]> = bodies.iter().map(Vec::as_slice).collect();
    let snapshot = adapter
        .decode_catalog(
            args.market,
            &slices,
            observed.ok_or("no successful catalog body")?,
        )
        .map_err(|error| error.to_string())?;
    let (base, quote) = (record.base_asset.clone(), record.quote_asset.clone());
    let now_ms = epoch_ms_now()?;
    let plan = Plan {
        venue: args.venue,
        market: args.market,
        instrument: &instrument,
        native: &args.instrument,
        quote,
        base,
        now_ms,
    };
    let relay = Arc::new(Relay {
        venue: args.venue,
        market: args.market,
        store: Arc::clone(&store),
        exchanges: Arc::new(Mutex::new(Vec::new())),
        failure: Arc::new(Mutex::new(None)),
    });
    let (spot, spot_task) =
        relay_origin("spot", production.spot_rest.clone(), Arc::clone(&relay)).await?;
    let (futures, futures_task) = relay_origin(
        "futures",
        production.futures_rest.clone(),
        Arc::clone(&relay),
    )
    .await?;
    let origins = Origins {
        spot,
        futures,
        production: production.clone(),
    };
    let suite_authority =
        rest_format::public_authority(args.venue, exi_gateway::WallClock::System)?;
    let client = reqwest::Client::builder().no_proxy().build()?;
    let mut queue: Vec<Reader> = plan.calls(&bodies);
    if let Some(readers) = &args.readers {
        queue.retain(|reader| readers.iter().any(|label| label == reader.label()));
    }
    queue.reverse();
    let mut retried = false;
    while let Some(reader) = queue.pop() {
        relay
            .exchanges
            .lock()
            .map_err(|_| "exchange log poisoned")?
            .clear();
        let output = tokio::time::timeout(
            CALL_TIMEOUT,
            rest_format::drive(
                args.venue,
                args.market,
                &reader,
                &origins,
                &snapshot,
                &client,
                &suite_authority,
            ),
        )
        .await??;
        if let Some(failure) = relay
            .failure
            .lock()
            .map_err(|_| "relay failure poisoned")?
            .take()
        {
            return Err(failure.into());
        }
        let exchanges = std::mem::take(
            &mut *relay
                .exchanges
                .lock()
                .map_err(|_| "exchange log poisoned")?,
        );
        let (request, kline_page, funding_page) = reader.record();
        let index = u32::try_from(manifest.calls.len())?;
        println!(
            "call {index} {}: {} exchanges",
            reader.label(),
            exchanges.len()
        );
        if !retried && !exchanges.is_empty() && refused_as_outside_retention(&output) {
            if let Some(next) = narrowed(&reader, epoch_ms_now()?) {
                retried = true;
                queue.push(next);
            }
        }
        manifest.calls.push(RestCall {
            index,
            reader: reader.label().to_owned(),
            request,
            kline_page,
            funding_page,
            exchanges,
        });
    }
    spot_task.abort();
    futures_task.abort();
    let _ = authority;
    Ok(())
}

#[tokio::main]
async fn main() -> Fallible<()> {
    let args = Arguments::read()?;
    // The capture spends the share EXI's own divisor settings give it, and
    // refuses to start without the divisor: the absent default is the whole
    // per-IP limit.
    let share =
        capture_rest_share_from_settings(std::env::var_os).map_err(|error| error.to_string())?;
    std::fs::create_dir_all(args.output.join("catalogs"))?;
    std::fs::create_dir_all(args.output.join("responses"))?;
    let store = Arc::new(Mutex::new(Store {
        directory: args.output.clone(),
        used: 0,
        next: 0,
    }));
    let mut manifest = RestManifest {
        rest_schema: REST_SCHEMA.to_owned(),
        source_revision: args.revision.clone(),
        venue: exi_contract::venue_label(args.venue).to_owned(),
        market: exi_contract::market_label(args.market).to_owned(),
        native_instrument: args.instrument.clone(),
        egress_ip: args.egress_ip.to_string(),
        completion: Completion::Failed,
        failure: None,
        stale: None,
        limits: vec![
            "Each request was built by the recorded revision's venue reader and sent to a loopback relay, which forwarded the exact path and query to the venue's production REST origin and retained the answer before EXI read it.".to_owned(),
            "The relay forwarded the reader's end-to-end request headers and recorded only the venue-declared headers that select the answer; the public routes take no key.".to_owned(),
            "Candle, mark-price and funding readers built their requests on the production origins and named that URL to the relay. History operations asked the configured origin; one whose origin a venue chooses by host name, such as Binance COIN-M statistics, is outside this capture.".to_owned(),
            "Windows, intervals and page sizes are this capture's plan; nothing claims the venue published every record.".to_owned(),
            "A reader that compares a window or its rows with the wall clock read it while it made its call, before its first request or after an answer; the manifest keeps each answer's observation time, and a replay states the first one as that reader's clock.".to_owned(),
        ],
        files: BTreeMap::new(),
        catalogs: Vec::new(),
        calls: Vec::new(),
    };
    if let Some(readers) = &args.readers {
        manifest.limits.push(format!(
            "This capture asked only these readers: {}.",
            readers.join(", ")
        ));
    }
    let result = observe(&args, share, &mut manifest, Arc::clone(&store)).await;
    match &result {
        Ok(()) => manifest.completion = Completion::Completed,
        Err(error) => manifest.failure = Some(error.to_string()),
    }
    for response in &manifest.catalogs {
        manifest.files.insert(
            response.file.clone(),
            file_digest(&args.output.join(&response.file))?,
        );
    }
    for call in &manifest.calls {
        for exchange in &call.exchanges {
            manifest.files.insert(
                exchange.file.clone(),
                file_digest(&args.output.join(&exchange.file))?,
            );
        }
    }
    std::fs::write(
        args.output.join("manifest.toml"),
        toml::to_string(&manifest)?,
    )?;
    result
}
