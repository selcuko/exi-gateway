//! Retained public REST history: the manifest, the reader calls it answers,
//! and the one way acquisition and the suite both drive EXI's venue readers.
//!
//! Every upstream read goes to a loopback origin. During acquisition that
//! origin relays to the venue and retains its exact answer; during judgment it
//! serves the retained answer. The reader code under judgment is the same in
//! both: the venue's own request builder, decoder and history acquisition.

use crate::capture_format::{decode_message, CatalogResponse, Completion, FileDigest};
use base64::{engine::general_purpose::STANDARD, Engine};
use exi_contract::v1;
use exi_venues::venue::historical::{FundingRatePageRequest, HistoricalInterval, KlinePageRequest};
use exi_venues::venue::history_acquisition::{
    HistoryAcquisition, HistorySources, PublicHistoryCall, PublicHistoryReply,
};
use exi_venues::venue::language::CallScope;
use exi_venues::{RestAuthority, VenueEndpoints};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::error::Error;

pub const REST_SCHEMA: &str = "exi-public-rest/1";

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestManifest {
    pub rest_schema: String,
    /// The revision whose readers made every retained request.
    pub source_revision: String,
    pub venue: String,
    pub market: String,
    pub native_instrument: String,
    pub egress_ip: String,
    pub completion: Completion,
    pub failure: Option<String>,
    /// Why this completed capture no longer describes a request EXI makes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<String>,
    /// What this acquisition cannot establish.
    pub limits: Vec<String>,
    pub files: BTreeMap<String, FileDigest>,
    pub catalogs: Vec<CatalogResponse>,
    pub calls: Vec<RestCall>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestCall {
    pub index: u32,
    /// One of [`READERS`].
    pub reader: String,
    /// Base64 protobuf: the instrument for the candle and funding readers,
    /// the contract request for the history operations.
    pub request: String,
    pub kline_page: Option<KlinePage>,
    pub funding_page: Option<FundingPage>,
    pub exchanges: Vec<RestExchange>,
}

/// The page a candle reader is asked for, exactly as EXI's service builds it.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct KlinePage {
    pub interval: String,
    pub cursor_ms: i64,
    pub end_inclusive_ms: i64,
    pub page_end_exclusive_ms: i64,
    pub page_size: u32,
    pub wire_page_size: u32,
}

/// The funding window, with the wall time the reader was given for its
/// retention checks, so a later run asks the reader the same question.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FundingPage {
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    pub observed_at_ms: i64,
    pub page_size: u32,
}

/// One upstream read, in the order the reader made it.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RestExchange {
    pub index: u32,
    pub file: String,
    /// `spot` or `futures`: the configured REST origin the reader used.
    pub origin: String,
    /// Path and query exactly as the reader requested them.
    pub target: String,
    /// Only request headers the venue declares as selecting its answer.
    /// `None` means the venue declares no selector, or this is a legacy record.
    /// An empty list records that declared selectors were absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selecting_headers: Option<Vec<[String; 2]>>,
    pub upstream_url: String,
    pub effective_url: String,
    pub status: u16,
    /// Response headers in received order, without transfer framing.
    pub headers: Vec<[String; 2]>,
    pub observed_at: String,
}

pub const READERS: [&str; 18] = [
    "klines",
    "open_span_klines",
    "mark_price_klines",
    "funding_rates",
    "trades",
    "bbo",
    "mark_prices",
    "index_prices",
    "index_price_klines",
    "open_interest",
    "long_short_ratios",
    "top_trader_ratios",
    "taker_volumes",
    "liquidations",
    "continuous_klines",
    "rate_klines",
    "recent_depth_commits",
    "recent_index_prices",
];

pub fn encode(message: &impl Message) -> String {
    STANDARD.encode(message.encode_to_vec())
}

/// One reader call, rebuilt from its record.
#[derive(Debug, Clone)]
pub enum Reader {
    Klines(v1::InstrumentIdentity, KlinePage),
    /// The one-candle page of the span still open, read for its forming candle.
    OpenSpanKlines(v1::InstrumentIdentity, KlinePage),
    MarkPriceKlines(v1::InstrumentIdentity, KlinePage),
    FundingRates(v1::InstrumentIdentity, FundingPage),
    History(PublicHistoryCall),
}

macro_rules! history_calls {
    ($($label:literal => $variant:ident($message:ty)),* $(,)?) => {
        fn history_call(label: &str, encoded: &str) -> Result<PublicHistoryCall, Box<dyn Error>> {
            Ok(match label {
                $($label => PublicHistoryCall::$variant(decode_message::<$message>(encoded)?),)*
                other => return Err(format!("unknown REST reader {other}").into()),
            })
        }

        pub fn history_label(call: &PublicHistoryCall) -> (&'static str, String) {
            match call {
                $(PublicHistoryCall::$variant(request) => ($label, encode(request)),)*
            }
        }
    };
}

history_calls! {
    "trades" => GetHistoricalTrades(v1::HistoricalTradeRequest),
    "bbo" => GetHistoricalBbo(v1::HistoricalBboRequest),
    "mark_prices" => GetHistoricalMarkPrices(v1::HistoricalMarkPriceRequest),
    "index_prices" => GetHistoricalIndexPrices(v1::HistoricalIndexPriceRequest),
    "index_price_klines" => GetHistoricalIndexPriceKlines(v1::HistoricalIndexPriceKlineRequest),
    "open_interest" => GetHistoricalOpenInterest(v1::HistoricalOpenInterestRequest),
    "long_short_ratios" => GetHistoricalLongShortRatios(v1::HistoricalLongShortRatioRequest),
    "top_trader_ratios" => GetHistoricalTopTraderRatios(v1::HistoricalTopTraderRatioRequest),
    "taker_volumes" => GetHistoricalTakerVolumes(v1::HistoricalTakerVolumeRequest),
    "liquidations" => GetHistoricalLiquidations(v1::HistoricalLiquidationRequest),
    "continuous_klines" => GetHistoricalContinuousKlines(v1::HistoricalContinuousKlineRequest),
    "rate_klines" => GetHistoricalRateKlines(v1::HistoricalRateKlineRequest),
    "recent_depth_commits" => GetRecentDepthCommits(v1::RecentDepthCommitRequest),
    "recent_index_prices" => GetRecentIndexPrices(v1::RecentIndexPriceRequest),
}

impl Reader {
    pub fn from_record(call: &RestCall) -> Result<Self, Box<dyn Error>> {
        let page = || {
            call.kline_page
                .clone()
                .ok_or_else(|| format!("call {} has no candle page", call.index))
        };
        Ok(match call.reader.as_str() {
            "klines" => Self::Klines(decode_message(&call.request)?, page()?),
            "open_span_klines" => Self::OpenSpanKlines(decode_message(&call.request)?, page()?),
            "mark_price_klines" => Self::MarkPriceKlines(decode_message(&call.request)?, page()?),
            "funding_rates" => Self::FundingRates(
                decode_message(&call.request)?,
                call.funding_page
                    .clone()
                    .ok_or_else(|| format!("call {} has no funding window", call.index))?,
            ),
            label => {
                if call.kline_page.is_some() || call.funding_page.is_some() {
                    return Err(format!("history call {} carries a page record", call.index).into());
                }
                Self::History(history_call(label, &call.request)?)
            }
        })
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Klines(..) => "klines",
            Self::OpenSpanKlines(..) => "open_span_klines",
            Self::MarkPriceKlines(..) => "mark_price_klines",
            Self::FundingRates(..) => "funding_rates",
            Self::History(call) => history_label(call).0,
        }
    }

    /// The record fields that identify this call.
    pub fn record(&self) -> (String, Option<KlinePage>, Option<FundingPage>) {
        match self {
            Self::Klines(instrument, page)
            | Self::OpenSpanKlines(instrument, page)
            | Self::MarkPriceKlines(instrument, page) => {
                (encode(instrument), Some(page.clone()), None)
            }
            Self::FundingRates(instrument, page) => (encode(instrument), None, Some(page.clone())),
            Self::History(call) => (history_label(call).1, None, None),
        }
    }
}

/// What a reader answered. An open-span read answers as a candle page of at
/// most its one forming candle.
#[derive(Debug, Clone)]
pub enum Output {
    Klines(Result<(Vec<v1::HistoricalKline>, bool), String>),
    MarkPriceKlines(Result<Vec<v1::HistoricalMarkPriceKline>, String>),
    FundingRates(Result<FundingOutput, String>),
    History(PublicHistoryReply),
}

#[derive(Debug, Clone)]
pub struct FundingOutput {
    pub rates: Vec<v1::HistoricalFundingRate>,
    /// The unread part of the window: start, end and boundary identities.
    pub remaining: Option<(i64, i64, Vec<v1::HistoricalFundingRateIdentity>)>,
}

/// The request header that carries the production URL a candle or funding
/// reader built, so the relay fetches it and the replay can check its host.
pub const UPSTREAM_HEADER: &str = "x-exi-suite-upstream";

/// Retain only the venue-declared headers whose values select its answer.
/// Authentication headers, signatures, timestamps, nonces and keys are not
/// answer selectors and are never retained.
pub fn answer_selecting_headers(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    request_head: &str,
) -> Option<Vec<[String; 2]>> {
    let selectors = exi_venues::venue_registry::venue(venue)
        .expect("contract venue has an adapter")
        .rest_answer_selecting_headers(market);
    if selectors.is_empty() {
        return None;
    }
    let headers: Vec<(&str, &str)> = request_head
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .collect();
    let mut selected: Vec<[String; 2]> = selectors
        .iter()
        .flat_map(|name| {
            headers
                .iter()
                .filter(move |&(actual, _)| actual.trim().eq_ignore_ascii_case(name))
                .map(move |(_, value)| [name.to_ascii_lowercase(), value.trim().to_owned()])
        })
        .collect();
    selected.sort();
    Some(selected)
}

/// The two configured REST origins, both loopback, and the venue's production
/// endpoints that candle and funding readers build their requests on.
#[derive(Debug, Clone)]
pub struct Origins {
    pub spot: url::Url,
    pub futures: url::Url,
    pub production: VenueEndpoints,
}

impl Origins {
    pub fn endpoints(&self) -> VenueEndpoints {
        let unused = |port: &url::Url| {
            let mut ws = port.clone();
            ws.set_scheme("ws").expect("http origin converts to ws");
            ws
        };
        VenueEndpoints {
            spot_rest: self.spot.clone(),
            futures_rest: self.futures.clone(),
            spot_public_ws: unused(&self.spot),
            futures_public_ws: unused(&self.futures),
            spot_business_ws: unused(&self.spot),
            futures_business_ws: unused(&self.futures),
            spot_private_ws: unused(&self.spot),
            futures_private_ws: unused(&self.futures),
        }
    }

    fn market(&self, market: v1::MarketType) -> url::Url {
        if market == v1::MarketType::Spot {
            self.spot.clone()
        } else {
            self.futures.clone()
        }
    }
}

/// The interval EXI's service gives a candle reader for this token.
pub fn interval(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    token: &str,
    mark: bool,
) -> Result<HistoricalInterval, String> {
    let adapter = exi_venues::venue_registry::venue(venue).ok_or("venue has no adapter")?;
    if mark {
        let reader = adapter
            .mark_price_history(market)
            .ok_or("venue has no mark-price candle reader")?;
        if let Some(interval) = reader.interval(token) {
            return interval.map_err(|error| error.to_string());
        }
    }
    let metadata = exi_venues::kline_interval::canonical_chart_kline_interval(token)
        .ok_or("interval is not canonical")?;
    let calendar_week_anchor = match metadata.boundary {
        exi_venues::kline_interval::KlineIntervalBoundary::Calendar { unit: "week", .. } => Some(
            adapter
                .calendar_week_anchor(market)
                .ok_or("venue serves no calendar week")?,
        ),
        _ => None,
    };
    let wire = exi_contract::historical_kline_interval_token(venue, market, token)
        .ok_or("venue serves no such interval")?;
    Ok(HistoricalInterval {
        canonical: metadata.token,
        boundary: metadata.boundary,
        calendar_week_anchor,
        wire,
    })
}

/// Send a request built on a production origin to its loopback counterpart,
/// carrying the production URL. EXI's service sends the same request directly.
async fn get(
    client: &reqwest::Client,
    url: &url::Url,
    via: &url::Url,
    headers: reqwest::header::HeaderMap,
    max_bytes: Option<usize>,
) -> Result<Vec<u8>, String> {
    let mut target = via.clone();
    target.set_path(url.path());
    target.set_query(url.query());
    let response = client
        .get(target)
        .headers(headers)
        .header(UPSTREAM_HEADER, url.as_str())
        .send()
        .await
        .map_err(|error| format!("loopback transport failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("historical HTTP status {}", status.as_u16()));
    }
    match max_bytes {
        Some(max_bytes) => exi_venues::venue::bounded_body(response, max_bytes)
            .await
            .map_err(|error| error.to_string()),
        None => response
            .bytes()
            .await
            .map(|body| body.to_vec())
            .map_err(|error| format!("loopback body failed: {error}")),
    }
}

/// Ask the venue's own reader, through the given origins.
pub async fn drive(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    reader: &Reader,
    origins: &Origins,
    catalog: &v1::CatalogSnapshot,
    client: &reqwest::Client,
    authority: &RestAuthority,
) -> Result<Output, Box<dyn Error>> {
    let adapter = exi_venues::venue_registry::venue(venue).ok_or("venue has no adapter")?;
    Ok(match reader {
        Reader::Klines(instrument, page) | Reader::OpenSpanKlines(instrument, page) => {
            let attempt = async {
                let request = KlinePageRequest {
                    instrument,
                    market,
                    interval: interval(venue, market, &page.interval, false)?,
                    cursor_ms: page.cursor_ms,
                    end_inclusive_ms: page.end_inclusive_ms,
                    page_end_exclusive_ms: page.page_end_exclusive_ms,
                    page_size: page.page_size,
                    wire_page_size: page.wire_page_size,
                };
                let mut url = if market == v1::MarketType::Spot {
                    origins.production.spot_rest.clone()
                } else {
                    origins.production.futures_rest.clone()
                };
                adapter
                    .kline_request(&mut url, &request)
                    .map_err(|error| error.to_string())?;
                let body = get(
                    client,
                    &url,
                    &origins.market(market),
                    adapter.rest_headers(market),
                    None,
                )
                .await?;
                if matches!(reader, Reader::OpenSpanKlines(..)) {
                    return adapter
                        .decode_open_span_kline(&body, &request)
                        .map(|candle| (candle.into_iter().map(page_row).collect(), false))
                        .map_err(|error| error.to_string());
                }
                adapter
                    .decode_klines(&body, &request)
                    .map_err(|error| error.to_string())
            };
            Output::Klines(attempt.await)
        }
        Reader::MarkPriceKlines(instrument, page) => {
            let attempt = async {
                let mark = adapter
                    .mark_price_history(market)
                    .ok_or("venue has no mark-price candle reader")?;
                let request = KlinePageRequest {
                    instrument,
                    market,
                    interval: interval(venue, market, &page.interval, true)?,
                    cursor_ms: page.cursor_ms,
                    end_inclusive_ms: page.end_inclusive_ms,
                    page_end_exclusive_ms: page.page_end_exclusive_ms,
                    page_size: page.page_size,
                    wire_page_size: page.wire_page_size,
                };
                let mut url = origins.production.futures_rest.clone();
                mark.mark_price_kline_request(&mut url, &request)
                    .map_err(|error| error.to_string())?;
                let body = get(
                    client,
                    &url,
                    &origins.futures,
                    adapter.rest_headers(market),
                    None,
                )
                .await?;
                mark.decode_mark_price_klines(&body, &request)
                    .map_err(|error| error.to_string())
            };
            Output::MarkPriceKlines(attempt.await)
        }
        Reader::FundingRates(instrument, page) => {
            let attempt = async {
                let funding = adapter
                    .funding_history(market)
                    .ok_or("venue has no funding history reader")?;
                let request = FundingRatePageRequest {
                    instrument,
                    start_ms: page.start_ms,
                    end_exclusive_ms: page.end_exclusive_ms,
                    observed_at_ms: page.observed_at_ms,
                    page_size: page.page_size,
                    boundary_rows: &[],
                };
                let mut url = origins.production.futures_rest.clone();
                funding
                    .funding_rate_request(&mut url, &request)
                    .map_err(|error| error.to_string())?;
                // The loop of EXI's funding service
                // (`exi-gateway/src/historical.rs` `funding_rate_page`). That service
                // sends to its configured origin at the wall clock; this pass
                // must send the production request to loopback at the retained
                // time, so it repeats the loop here.
                let mut previous = None;
                let body = loop {
                    let body = get(
                        client,
                        &url,
                        &origins.futures,
                        adapter.rest_headers(market),
                        None,
                    )
                    .await?;
                    let Some((next, boundary)) = funding
                        .funding_rate_next_request(&url, &body, &request)
                        .map_err(|error| error.to_string())?
                    else {
                        break body;
                    };
                    if previous.is_some_and(|held| boundary >= held) {
                        return Err("numbered funding history did not move older".to_owned());
                    }
                    previous = Some(boundary);
                    url = next;
                };
                let page = funding
                    .decode_funding_rates(&body, &request)
                    .map_err(|error| error.to_string())?;
                Ok(FundingOutput {
                    rates: page.rates,
                    remaining: page
                        .remaining
                        .map(|rest| (rest.start_ms, rest.end_exclusive_ms, rest.boundary_rows)),
                })
            };
            Output::FundingRates(attempt.await)
        }
        Reader::History(call) => {
            let endpoints = origins.endpoints();
            let mut acquisition = HistoryAcquisition::new(
                client,
                authority,
                CallScope::new("exi-suite", None),
                venue,
                market,
                HistorySources {
                    endpoints: &endpoints,
                    credential: None,
                    catalog: Some(catalog.clone()),
                },
            );
            let base_url = acquisition.url(market, "/");
            // The steps of EXI's history service (`exi-gateway/src/historical.rs`
            // `history`), which needs a whole configured service; this crate
            // depends only on the venue crate, so it repeats them here.
            let reply = if let Some(deadline) = acquisition.deadline() {
                match tokio::time::timeout_at(
                    deadline,
                    adapter.history(call, &base_url, &mut acquisition),
                )
                .await
                {
                    Ok(Ok(reply)) => reply,
                    Ok(Err(problem)) => call.refusal(problem),
                    Err(_) => {
                        call.refusal(exi_venues::venue::history_acquisition::history_problem(
                            v1::HistoricalPageProblemId::AcquisitionBoundExceeded,
                            "historical query deadline exceeded",
                        ))
                    }
                }
            } else {
                match adapter.history(call, &base_url, &mut acquisition).await {
                    Ok(reply) => reply,
                    Err(problem) => call.refusal(problem),
                }
            };
            Output::History(match call.check_reply(&reply) {
                Ok(()) => reply,
                Err(problem) => call.refusal(problem),
            })
        }
    })
}

/// The forming candle as a page row, so every candle judgment reads it. Only
/// the contract judgment tells it from a closed row.
fn page_row(candle: v1::KlinePayload) -> v1::HistoricalKline {
    v1::HistoricalKline {
        open_time: candle.open_time.clone(),
        close_time: candle.close_time.clone(),
        value: Some(candle),
    }
}

/// A public REST authority with the venue's ordinary limits and no key, on
/// the given wall clock.
pub fn public_authority(
    venue: v1::ExiVenue,
    wall: exi_venues::clock::WallClock,
) -> Result<RestAuthority, Box<dyn Error>> {
    let adapter = exi_venues::venue_registry::venue(venue).ok_or("venue has no adapter")?;
    let config = exi_venues::VenueConfig {
        venue,
        http: exi_venues::VenueHttpSettings {
            spot_receive_window_ms: 5_000,
            futures_receive_window_ms: 5_000,
            timeout_ms: 10_000,
            pool_max_idle_per_host: 4,
            pool_idle_timeout_ms: 90_000,
            connect_timeout_ms: 5_000,
            tcp_keepalive_ms: 30_000,
        },
        settings: adapter.settings(&BTreeMap::new(), None)?,
        credentials: None,
        account: None,
        endpoints_override: None,
    };
    Ok(RestAuthority::new(
        &[config],
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        exi_venues::SafetyReservations::default(),
        wall,
    )?)
}
