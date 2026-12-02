//! The decode tier's REST history pass.
//!
//! Each retained REST capture, in the corpora root's `rest` directory, binds
//! reader calls to the exact venue answers EXI's own readers received. The pass
//! serves those bytes from loopback origins, asks the venue's reader the same
//! question, and judges the answer against the bytes, the request, the
//! retained catalog, the venue's documented answer envelope and the contract.
//! Nothing is compared with a stored output of EXI: the retained requests only
//! select the answer to serve, and a call that asks for something the capture
//! does not hold is not judged. An answer that cannot be judged is printed as
//! not judged, with its reason.

use crate::capture_format::FileDigest;
use crate::decimal::{rewrite, Decimal};
use crate::evidence::Fallible;
use crate::replay::{collect_tokens, FrameTokens};
use crate::rest_format::{self, Output, Reader, RestCall, RestExchange, RestManifest};
use crate::rest_replay::{discover, nanos, read, serve_call, RestCapture, Served, Server};
use exi_contract::{market_label, v1, venue_label, ValidateContract};
use exi_venues::venue::history_acquisition::{PublicHistoryCall, PublicHistoryReply};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// A day either side of a window: a time read in the wrong unit falls outside.
const MARGIN_NS: i128 = 86_400_000_000_000;
const PRINTED_PER_RULE: usize = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RestRule {
    Provenance,
    Catalog,
    RequestSymbol,
    Outcome,
    Scope,
    Bound,
    Value,
    Time,
    Identity,
    Order,
    Magnitude,
    Book,
    Contract,
}

impl RestRule {
    pub const ALL: [RestRule; 13] = [
        RestRule::Provenance,
        RestRule::Catalog,
        RestRule::RequestSymbol,
        RestRule::Outcome,
        RestRule::Scope,
        RestRule::Bound,
        RestRule::Value,
        RestRule::Time,
        RestRule::Identity,
        RestRule::Order,
        RestRule::Magnitude,
        RestRule::Book,
        RestRule::Contract,
    ];

    pub fn label(self) -> &'static str {
        match self {
            RestRule::Provenance => "provenance",
            RestRule::Catalog => "catalog",
            RestRule::RequestSymbol => "request-symbol",
            RestRule::Outcome => "outcome",
            RestRule::Scope => "scope",
            RestRule::Bound => "bound",
            RestRule::Value => "value",
            RestRule::Time => "time",
            RestRule::Identity => "identity",
            RestRule::Order => "order",
            RestRule::Magnitude => "magnitude",
            RestRule::Book => "book",
            RestRule::Contract => "contract",
        }
    }
}

#[derive(Default, Clone)]
pub struct Verdict {
    pub findings: Vec<(RestRule, String)>,
    pub unjudged: BTreeMap<String, usize>,
    pub judged: BTreeMap<RestRule, usize>,
}

impl Verdict {
    fn finding(&mut self, rule: RestRule, text: String) {
        self.findings.push((rule, text));
    }

    fn unjudged(&mut self, reason: impl Into<String>) {
        *self.unjudged.entry(reason.into()).or_default() += 1;
    }

    fn judged(&mut self, rule: RestRule) {
        *self.judged.entry(rule).or_default() += 1;
    }

    pub fn count(&self, rule: RestRule) -> usize {
        self.findings
            .iter()
            .filter(|(found, _)| *found == rule)
            .count()
    }

    fn absorb(&mut self, other: Verdict) {
        self.findings.extend(other.findings);
        for (reason, count) in other.unjudged {
            *self.unjudged.entry(reason).or_default() += count;
        }
        for (rule, count) in other.judged {
            *self.judged.entry(rule).or_default() += count;
        }
    }
}

// ------------------------------------------------------------------ evidence

/// Provenance: the manifest hashes exactly the files its records name, and
/// each retained file has the size and SHA-256 the manifest records. Returns
/// the files that hold and the problems.
fn integrity(manifest: &RestManifest, bodies: &BTreeMap<String, Vec<u8>>) -> (usize, Vec<String>) {
    let named: BTreeSet<&String> = manifest
        .catalogs
        .iter()
        .map(|response| &response.file)
        .chain(
            manifest
                .calls
                .iter()
                .flat_map(|call| call.exchanges.iter().map(|exchange| &exchange.file)),
        )
        .collect();
    let mut problems = Vec::new();
    for file in named
        .iter()
        .filter(|file| !manifest.files.contains_key(**file))
    {
        problems.push(format!("the manifest records {file} without a hash"));
    }
    let mut held = 0;
    for (file, digest) in &manifest.files {
        if !named.contains(file) {
            problems.push(format!("the manifest hashes {file}, which no record names"));
        }
        let body = &bodies[file];
        let actual = FileDigest {
            bytes: body.len() as u64,
            sha256: format!("{:x}", Sha256::digest(body)),
        };
        if actual == *digest {
            held += 1;
        } else {
            problems.push(format!(
                "{file} has {} bytes and SHA-256 {}; the manifest records {} and {}",
                actual.bytes, actual.sha256, digest.bytes, digest.sha256
            ));
        }
    }
    (held, problems)
}

// ----------------------------------------------------------- what is said

#[derive(Clone, Copy, PartialEq, Eq)]
enum TimeRole {
    Record,
    Other,
}

/// Walks every fact one reader answer reports, mutably so controls can plant
/// a defect in the real answer and the same walk then judges it.
trait Visit {
    fn value(&mut self, _field: &'static str, _value: &mut v1::ExactDecimal) {}
    fn time(&mut self, _field: &'static str, _value: &mut v1::Timestamp, _role: TimeRole) {}
    fn id(&mut self, _field: &'static str, _value: &mut String) {}
    fn candle(
        &mut self,
        _open: &mut Option<v1::ExactDecimal>,
        _high: &mut Option<v1::ExactDecimal>,
        _low: &mut Option<v1::ExactDecimal>,
        _close: &mut Option<v1::ExactDecimal>,
    ) {
    }
    fn bbo(&mut self, _bid: &mut Option<v1::ExactDecimal>, _ask: &mut Option<v1::ExactDecimal>) {}
    /// A candle's open and close.
    fn span(&mut self, _open: &Option<v1::Timestamp>, _close: &Option<v1::Timestamp>) {}
    /// A ratio with the proportions it may be derived from.
    fn ratio(
        &mut self,
        _ratio: &Option<v1::ExactDecimal>,
        _long: &Option<v1::ExactDecimal>,
        _short: &Option<v1::ExactDecimal>,
    ) {
    }
}

fn value(visit: &mut dyn Visit, field: &'static str, slot: &mut Option<v1::ExactDecimal>) {
    if let Some(value) = slot {
        visit.value(field, value);
    }
}

fn quantity(visit: &mut dyn Visit, field: &'static str, slot: &mut Option<v1::HistoricalQuantity>) {
    if let Some(quantity) = slot {
        value(visit, field, &mut quantity.value);
    }
}

fn time(
    visit: &mut dyn Visit,
    field: &'static str,
    slot: &mut Option<v1::Timestamp>,
    role: TimeRole,
) {
    if let Some(time) = slot {
        visit.time(field, time, role);
    }
}

fn id(visit: &mut dyn Visit, field: &'static str, slot: &mut String) {
    if !slot.is_empty() {
        visit.id(field, slot);
    }
}

fn optional_id(visit: &mut dyn Visit, field: &'static str, slot: &mut Option<String>) {
    if let Some(slot) = slot {
        id(visit, field, slot);
    }
}

fn identity(visit: &mut dyn Visit, slot: &mut Option<v1::HistoricalRecordIdentity>) {
    if let Some(identity) = slot {
        id(visit, "identity.native_id", &mut identity.native_id);
        time(
            visit,
            "identity.source_time",
            &mut identity.source_time,
            TimeRole::Record,
        );
        optional_id(
            visit,
            "identity.native_sequence",
            &mut identity.native_sequence,
        );
    }
}

fn price_candle(visit: &mut dyn Visit, candle: &mut v1::HistoricalPriceCandle) {
    time(
        visit,
        "candle.open_time",
        &mut candle.open_time,
        TimeRole::Record,
    );
    time(
        visit,
        "candle.close_time",
        &mut candle.close_time,
        TimeRole::Other,
    );
    value(visit, "candle.open", &mut candle.open);
    value(visit, "candle.high", &mut candle.high);
    value(visit, "candle.low", &mut candle.low);
    value(visit, "candle.close", &mut candle.close);
    visit.span(&candle.open_time, &candle.close_time);
    visit.candle(
        &mut candle.open,
        &mut candle.high,
        &mut candle.low,
        &mut candle.close,
    );
}

fn depth_level(visit: &mut dyn Visit, level: &mut v1::HistoricalDepthLevel) {
    value(visit, "depth.price", &mut level.price);
    quantity(visit, "depth.quantity", &mut level.quantity);
}

/// The page's records and refused rows, or the problem it answered with.
fn walk_history(reply: &mut PublicHistoryReply, visit: &mut dyn Visit) {
    use PublicHistoryReply as R;
    match reply {
        R::GetHistoricalTrades(result) => {
            if let Some(v1::historical_trade_result::Outcome::Page(page)) = &mut result.outcome {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "trade.price", &mut record.price);
                    quantity(visit, "trade.quantity", &mut record.quantity);
                    quantity(visit, "trade.quote_quantity", &mut record.quote_quantity);
                    optional_id(visit, "trade.first_trade_id", &mut record.first_trade_id);
                    optional_id(visit, "trade.last_trade_id", &mut record.last_trade_id);
                    time(
                        visit,
                        "trade.receive_time",
                        &mut record.receive_time,
                        TimeRole::Other,
                    );
                }
            }
        }
        R::GetHistoricalBbo(result) => {
            if let Some(v1::historical_bbo_result::Outcome::Page(page)) = &mut result.outcome {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "bbo.bid_price", &mut record.bid_price);
                    value(visit, "bbo.ask_price", &mut record.ask_price);
                    quantity(visit, "bbo.bid_quantity", &mut record.bid_quantity);
                    quantity(visit, "bbo.ask_quantity", &mut record.ask_quantity);
                    visit.bbo(&mut record.bid_price, &mut record.ask_price);
                }
            }
        }
        R::GetHistoricalMarkPrices(result) => {
            if let Some(v1::historical_mark_price_result::Outcome::Page(page)) = &mut result.outcome
            {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "mark.price", &mut record.price);
                }
            }
        }
        R::GetHistoricalIndexPrices(result) => {
            if let Some(v1::historical_index_price_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "index.price", &mut record.price);
                }
            }
        }
        R::GetHistoricalIndexPriceKlines(result) => {
            if let Some(v1::historical_index_price_kline_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    price_candle(visit, record);
                }
            }
        }
        R::GetHistoricalOpenInterest(result) => {
            if let Some(v1::historical_open_interest_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    quantity(visit, "interest.open_interest", &mut record.open_interest);
                    for additional in &mut record.additional_values {
                        value(visit, "interest.additional_value", &mut additional.value);
                    }
                }
            }
        }
        R::GetHistoricalLongShortRatios(result) => {
            if let Some(v1::historical_long_short_ratio_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    ratio(visit, record);
                }
            }
        }
        R::GetHistoricalTopTraderRatios(result) => {
            if let Some(v1::historical_top_trader_ratio_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    ratio(visit, record);
                }
            }
        }
        R::GetHistoricalTakerVolumes(result) => {
            if let Some(v1::historical_taker_volume_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    match &mut record.volumes {
                        Some(v1::historical_taker_volume::Volumes::BuySell(volumes)) => {
                            quantity(visit, "taker.buy_volume", &mut volumes.buy_volume);
                            quantity(visit, "taker.sell_volume", &mut volumes.sell_volume);
                        }
                        Some(v1::historical_taker_volume::Volumes::LongShort(volumes)) => {
                            quantity(visit, "taker.long_volume", &mut volumes.long_volume);
                            quantity(visit, "taker.short_volume", &mut volumes.short_volume);
                        }
                        None => {}
                    }
                }
            }
        }
        R::GetHistoricalLiquidations(result) => {
            if let Some(v1::historical_liquidation_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "liquidation.price", &mut record.price);
                    quantity(
                        visit,
                        "liquidation.order_quantity",
                        &mut record.order_quantity,
                    );
                    quantity(
                        visit,
                        "liquidation.executed_quantity",
                        &mut record.executed_quantity,
                    );
                }
            }
        }
        R::GetHistoricalContinuousKlines(result) => {
            if let Some(v1::historical_continuous_kline_result::Outcome::Page(page)) =
                &mut result.outcome
            {
                for record in &mut page.records {
                    if let Some(prices) = &mut record.prices {
                        price_candle(visit, prices);
                    }
                    quantity(visit, "continuous.volume", &mut record.volume);
                    quantity(
                        visit,
                        "continuous.quote_or_base_volume",
                        &mut record.quote_or_base_volume,
                    );
                }
            }
        }
        R::GetHistoricalRateKlines(result) => {
            if let Some(v1::historical_rate_kline_result::Outcome::Page(page)) = &mut result.outcome
            {
                for record in &mut page.records {
                    time(
                        visit,
                        "rate.open_time",
                        &mut record.open_time,
                        TimeRole::Record,
                    );
                    time(
                        visit,
                        "rate.close_time",
                        &mut record.close_time,
                        TimeRole::Other,
                    );
                    visit.span(&record.open_time, &record.close_time);
                    value(visit, "rate.open", &mut record.open);
                    value(visit, "rate.high", &mut record.high);
                    value(visit, "rate.low", &mut record.low);
                    value(visit, "rate.close", &mut record.close);
                    visit.candle(
                        &mut record.open,
                        &mut record.high,
                        &mut record.low,
                        &mut record.close,
                    );
                }
            }
        }
        R::GetRecentDepthCommits(result) => {
            if let Some(v1::recent_depth_commit_result::Outcome::Page(page)) = &mut result.outcome {
                for commit in &mut page.commits {
                    id(visit, "depth.native_version", &mut commit.native_version);
                    let role = if commit.source_time.is_some() {
                        time(
                            visit,
                            "depth.source_time",
                            &mut commit.source_time,
                            TimeRole::Record,
                        );
                        TimeRole::Other
                    } else {
                        TimeRole::Record
                    };
                    time(visit, "depth.receive_time", &mut commit.receive_time, role);
                    for level in commit.bids.iter_mut().chain(commit.asks.iter_mut()) {
                        depth_level(visit, level);
                    }
                }
            }
        }
        R::GetRecentIndexPrices(result) => {
            if let Some(v1::recent_index_price_result::Outcome::Page(page)) = &mut result.outcome {
                for record in &mut page.records {
                    identity(visit, &mut record.identity);
                    value(visit, "index.price", &mut record.price);
                }
            }
        }
    }
}

fn ratio(visit: &mut dyn Visit, record: &mut v1::HistoricalRatio) {
    identity(visit, &mut record.identity);
    visit.ratio(
        &record.ratio,
        &record.long_proportion,
        &record.short_proportion,
    );
    value(visit, "ratio.ratio", &mut record.ratio);
    value(visit, "ratio.long_proportion", &mut record.long_proportion);
    value(
        visit,
        "ratio.short_proportion",
        &mut record.short_proportion,
    );
}

fn walk(output: &mut Output, visit: &mut dyn Visit) {
    match output {
        Output::Klines(Ok((klines, _))) => {
            for kline in klines {
                time(
                    visit,
                    "kline.open_time",
                    &mut kline.open_time,
                    TimeRole::Record,
                );
                time(
                    visit,
                    "kline.close_time",
                    &mut kline.close_time,
                    TimeRole::Other,
                );
                visit.span(&kline.open_time, &kline.close_time);
                if let Some(payload) = &mut kline.value {
                    value(visit, "kline.open", &mut payload.open);
                    value(visit, "kline.high", &mut payload.high);
                    value(visit, "kline.low", &mut payload.low);
                    value(visit, "kline.close", &mut payload.close);
                    value(visit, "kline.volume", &mut payload.volume);
                    value(visit, "kline.quote_volume", &mut payload.quote_volume);
                    time(
                        visit,
                        "kline.value.open_time",
                        &mut payload.open_time,
                        TimeRole::Other,
                    );
                    time(
                        visit,
                        "kline.value.close_time",
                        &mut payload.close_time,
                        TimeRole::Other,
                    );
                    visit.candle(
                        &mut payload.open,
                        &mut payload.high,
                        &mut payload.low,
                        &mut payload.close,
                    );
                }
            }
        }
        Output::MarkPriceKlines(Ok(klines)) => {
            for kline in klines {
                time(
                    visit,
                    "mark_kline.open_time",
                    &mut kline.open_time,
                    TimeRole::Record,
                );
                time(
                    visit,
                    "mark_kline.close_time",
                    &mut kline.close_time,
                    TimeRole::Other,
                );
                visit.span(&kline.open_time, &kline.close_time);
                value(visit, "mark_kline.open", &mut kline.open);
                value(visit, "mark_kline.high", &mut kline.high);
                value(visit, "mark_kline.low", &mut kline.low);
                value(visit, "mark_kline.close", &mut kline.close);
                visit.candle(
                    &mut kline.open,
                    &mut kline.high,
                    &mut kline.low,
                    &mut kline.close,
                );
            }
        }
        Output::FundingRates(Ok(page)) => {
            for rate in &mut page.rates {
                time(
                    visit,
                    "funding.funding_time",
                    &mut rate.funding_time,
                    TimeRole::Record,
                );
                value(visit, "funding.rate", &mut rate.rate);
                value(visit, "funding.mark_price", &mut rate.mark_price);
            }
        }
        Output::History(reply) => walk_history(reply, visit),
        _ => {}
    }
}

/// The problem a reader answered with instead of a page.
fn refusal(output: &Output) -> Option<(Option<u32>, String)> {
    use PublicHistoryReply as R;
    let problem = |problem: &v1::Problem| Some((Some(problem.error_id), problem.detail.clone()));
    match output {
        Output::Klines(Err(error)) | Output::MarkPriceKlines(Err(error)) => {
            Some((None, error.clone()))
        }
        Output::FundingRates(Err(error)) => Some((None, error.clone())),
        Output::History(reply) => match reply {
            R::GetHistoricalTrades(r) => match &r.outcome {
                Some(v1::historical_trade_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalBbo(r) => match &r.outcome {
                Some(v1::historical_bbo_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalMarkPrices(r) => match &r.outcome {
                Some(v1::historical_mark_price_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalIndexPrices(r) => match &r.outcome {
                Some(v1::historical_index_price_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalIndexPriceKlines(r) => match &r.outcome {
                Some(v1::historical_index_price_kline_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalOpenInterest(r) => match &r.outcome {
                Some(v1::historical_open_interest_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalLongShortRatios(r) => match &r.outcome {
                Some(v1::historical_long_short_ratio_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalTopTraderRatios(r) => match &r.outcome {
                Some(v1::historical_top_trader_ratio_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalTakerVolumes(r) => match &r.outcome {
                Some(v1::historical_taker_volume_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalLiquidations(r) => match &r.outcome {
                Some(v1::historical_liquidation_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalContinuousKlines(r) => match &r.outcome {
                Some(v1::historical_continuous_kline_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetHistoricalRateKlines(r) => match &r.outcome {
                Some(v1::historical_rate_kline_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetRecentDepthCommits(r) => match &r.outcome {
                Some(v1::recent_depth_commit_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
            R::GetRecentIndexPrices(r) => match &r.outcome {
                Some(v1::recent_index_price_result::Outcome::Problem(p)) => problem(p),
                _ => None,
            },
        },
        _ => None,
    }
}

/// Applies `$body` to the history page of any operation that has one.
macro_rules! with_page {
    ($reply:expr, |$page:ident| $body:expr) => {{
        use PublicHistoryReply as R;
        match $reply {
            R::GetHistoricalTrades(r) => match &mut r.outcome {
                Some(v1::historical_trade_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalBbo(r) => match &mut r.outcome {
                Some(v1::historical_bbo_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalMarkPrices(r) => match &mut r.outcome {
                Some(v1::historical_mark_price_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalIndexPrices(r) => match &mut r.outcome {
                Some(v1::historical_index_price_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalIndexPriceKlines(r) => match &mut r.outcome {
                Some(v1::historical_index_price_kline_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalOpenInterest(r) => match &mut r.outcome {
                Some(v1::historical_open_interest_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalLongShortRatios(r) => match &mut r.outcome {
                Some(v1::historical_long_short_ratio_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalTopTraderRatios(r) => match &mut r.outcome {
                Some(v1::historical_top_trader_ratio_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalTakerVolumes(r) => match &mut r.outcome {
                Some(v1::historical_taker_volume_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalLiquidations(r) => match &mut r.outcome {
                Some(v1::historical_liquidation_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalContinuousKlines(r) => match &mut r.outcome {
                Some(v1::historical_continuous_kline_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetHistoricalRateKlines(r) => match &mut r.outcome {
                Some(v1::historical_rate_kline_result::Outcome::Page($page)) => Some($body),
                _ => None,
            },
            R::GetRecentIndexPrices(_) | R::GetRecentDepthCommits(_) => None,
        }
    }};
}

/// Records plus refused rows, and the rows that were refused.
fn rows(output: &mut Output) -> Option<(usize, usize)> {
    match output {
        Output::Klines(Ok((klines, _))) => Some((klines.len(), 0)),
        Output::MarkPriceKlines(Ok(klines)) => Some((klines.len(), 0)),
        Output::FundingRates(Ok(page)) => Some((page.rates.len(), 0)),
        Output::History(PublicHistoryReply::GetRecentDepthCommits(result)) => {
            match &result.outcome {
                Some(v1::recent_depth_commit_result::Outcome::Page(page)) => {
                    Some((page.commits.len(), 0))
                }
                _ => None,
            }
        }
        Output::History(PublicHistoryReply::GetRecentIndexPrices(result)) => {
            match &result.outcome {
                Some(v1::recent_index_price_result::Outcome::Page(page)) => {
                    Some((page.records.len(), 0))
                }
                _ => None,
            }
        }
        Output::History(reply) => with_page!(reply, |page| (
            page.records.len() + page.refused_rows.len(),
            page.refused_rows.len()
        )),
        _ => None,
    }
}

/// The scope a history page names, rendered for comparison.
fn page_scope(output: &mut Output) -> Option<String> {
    use PublicHistoryReply as R;
    let Output::History(reply) = output else {
        return None;
    };
    Some(match reply {
        R::GetHistoricalTrades(r) => match &r.outcome {
            Some(v1::historical_trade_result::Outcome::Page(p)) => format!("{:?}", p.instrument),
            _ => return None,
        },
        R::GetHistoricalBbo(r) => match &r.outcome {
            Some(v1::historical_bbo_result::Outcome::Page(p)) => format!("{:?}", p.instrument),
            _ => return None,
        },
        R::GetHistoricalMarkPrices(r) => match &r.outcome {
            Some(v1::historical_mark_price_result::Outcome::Page(p)) => {
                format!("{:?}", p.instrument)
            }
            _ => return None,
        },
        R::GetHistoricalIndexPrices(r) => match &r.outcome {
            Some(v1::historical_index_price_result::Outcome::Page(p)) => format!("{:?}", p.index),
            _ => return None,
        },
        R::GetHistoricalIndexPriceKlines(r) => match &r.outcome {
            Some(v1::historical_index_price_kline_result::Outcome::Page(p)) => {
                format!("{:?}", p.index)
            }
            _ => return None,
        },
        R::GetHistoricalOpenInterest(r) => match &r.outcome {
            Some(v1::historical_open_interest_result::Outcome::Page(p)) => format!("{:?}", p.scope),
            _ => return None,
        },
        R::GetHistoricalLongShortRatios(r) => match &r.outcome {
            Some(v1::historical_long_short_ratio_result::Outcome::Page(p)) => {
                format!("{:?}", p.scope)
            }
            _ => return None,
        },
        R::GetHistoricalTopTraderRatios(r) => match &r.outcome {
            Some(v1::historical_top_trader_ratio_result::Outcome::Page(p)) => {
                format!("{:?}", p.scope)
            }
            _ => return None,
        },
        R::GetHistoricalTakerVolumes(r) => match &r.outcome {
            Some(v1::historical_taker_volume_result::Outcome::Page(p)) => format!("{:?}", p.scope),
            _ => return None,
        },
        R::GetHistoricalLiquidations(r) => match &r.outcome {
            Some(v1::historical_liquidation_result::Outcome::Page(p)) => {
                format!("{:?}", p.instrument)
            }
            _ => return None,
        },
        R::GetHistoricalContinuousKlines(r) => match &r.outcome {
            Some(v1::historical_continuous_kline_result::Outcome::Page(p)) => {
                format!("{:?}", p.contract_group)
            }
            _ => return None,
        },
        R::GetHistoricalRateKlines(r) => match &r.outcome {
            Some(v1::historical_rate_kline_result::Outcome::Page(p)) => {
                format!("{:?}", p.instrument)
            }
            _ => return None,
        },
        R::GetRecentDepthCommits(r) => match &r.outcome {
            Some(v1::recent_depth_commit_result::Outcome::Page(p)) => format!("{:?}", p.instrument),
            _ => return None,
        },
        R::GetRecentIndexPrices(r) => match &r.outcome {
            Some(v1::recent_index_price_result::Outcome::Page(p)) => format!("{:?}", p.index),
            _ => return None,
        },
    })
}

/// The scope the request asked for, rendered the same way.
fn requested_scope(call: &PublicHistoryCall) -> String {
    use PublicHistoryCall as C;
    match call {
        C::GetHistoricalTrades(r) => format!("{:?}", r.instrument),
        C::GetHistoricalBbo(r) => format!("{:?}", r.instrument),
        C::GetHistoricalMarkPrices(r) => format!("{:?}", r.instrument),
        C::GetHistoricalIndexPrices(r) => format!("{:?}", r.index),
        C::GetHistoricalIndexPriceKlines(r) => format!("{:?}", r.index),
        C::GetHistoricalOpenInterest(r) => format!("{:?}", r.scope),
        C::GetHistoricalLongShortRatios(r) => format!("{:?}", r.scope),
        C::GetHistoricalTopTraderRatios(r) => format!("{:?}", r.scope),
        C::GetHistoricalTakerVolumes(r) => format!("{:?}", r.scope),
        C::GetHistoricalLiquidations(r) => format!("{:?}", r.instrument),
        C::GetHistoricalContinuousKlines(r) => format!("{:?}", r.contract_group),
        C::GetHistoricalRateKlines(r) => format!("{:?}", r.instrument),
        C::GetRecentDepthCommits(r) => format!("{:?}", r.instrument),
        C::GetRecentIndexPrices(r) => format!("{:?}", r.index),
    }
}

/// The half-open window and page size a history request states.
fn requested_window(call: &PublicHistoryCall) -> (Option<(i128, i128)>, u32) {
    use PublicHistoryCall as C;
    let window = |start: &Option<v1::Timestamp>, end: &Option<v1::Timestamp>| {
        Some((nanos(start.as_ref()?)?, nanos(end.as_ref()?)?))
    };
    macro_rules! windowed {
        ($r:expr) => {
            (window(&$r.start_time, &$r.end_time_exclusive), $r.page_size)
        };
    }
    match call {
        C::GetHistoricalTrades(r) => windowed!(r),
        C::GetHistoricalBbo(r) => windowed!(r),
        C::GetHistoricalMarkPrices(r) => windowed!(r),
        C::GetHistoricalIndexPrices(r) => windowed!(r),
        C::GetHistoricalIndexPriceKlines(r) => windowed!(r),
        C::GetHistoricalOpenInterest(r) => windowed!(r),
        C::GetHistoricalLongShortRatios(r) => windowed!(r),
        C::GetHistoricalTopTraderRatios(r) => windowed!(r),
        C::GetHistoricalTakerVolumes(r) => windowed!(r),
        C::GetHistoricalLiquidations(r) => windowed!(r),
        C::GetHistoricalContinuousKlines(r) => windowed!(r),
        C::GetHistoricalRateKlines(r) => windowed!(r),
        C::GetRecentDepthCommits(r) => (None, r.count),
        C::GetRecentIndexPrices(_) => (None, u32::MAX),
    }
}

/// The instrument whose catalog factors may convert a contract count.
fn call_instrument(reader: &Reader) -> Option<&v1::InstrumentIdentity> {
    use PublicHistoryCall as C;
    match reader {
        Reader::Klines(instrument, _)
        | Reader::OpenSpanKlines(instrument, _)
        | Reader::MarkPriceKlines(instrument, _)
        | Reader::FundingRates(instrument, _) => Some(instrument),
        Reader::History(call) => match call {
            C::GetHistoricalTrades(r) => r.instrument.as_ref(),
            C::GetHistoricalBbo(r) => r.instrument.as_ref(),
            C::GetHistoricalMarkPrices(r) => r.instrument.as_ref(),
            C::GetHistoricalLiquidations(r) => r.instrument.as_ref(),
            C::GetHistoricalRateKlines(r) => r.instrument.as_ref(),
            C::GetRecentDepthCommits(r) => r.instrument.as_ref(),
            C::GetHistoricalOpenInterest(r) => {
                match r.scope.as_ref().and_then(|s| s.scope.as_ref()) {
                    Some(v1::historical_statistics_scope::Scope::Instrument(instrument)) => {
                        Some(instrument)
                    }
                    _ => None,
                }
            }
            C::GetHistoricalTakerVolumes(r) => {
                match r.scope.as_ref().and_then(|s| s.scope.as_ref()) {
                    Some(v1::historical_statistics_scope::Scope::Instrument(instrument)) => {
                        Some(instrument)
                    }
                    _ => None,
                }
            }
            C::GetHistoricalLongShortRatios(r) => {
                match r.scope.as_ref().and_then(|s| s.scope.as_ref()) {
                    Some(v1::historical_statistics_scope::Scope::Instrument(instrument)) => {
                        Some(instrument)
                    }
                    _ => None,
                }
            }
            C::GetHistoricalTopTraderRatios(r) => {
                match r.scope.as_ref().and_then(|s| s.scope.as_ref()) {
                    Some(v1::historical_statistics_scope::Scope::Instrument(instrument)) => {
                        Some(instrument)
                    }
                    _ => None,
                }
            }
            _ => None,
        },
    }
}

fn validate(output: &Output) -> Result<(), String> {
    let error = |error: exi_contract::ContractValidationError| error.to_string();
    match output {
        Output::Klines(Ok((klines, _))) => klines
            .iter()
            .try_for_each(|kline| kline.validate_contract().map_err(error)),
        Output::MarkPriceKlines(Ok(klines)) => klines
            .iter()
            .try_for_each(|kline| kline.validate_contract().map_err(error)),
        Output::FundingRates(Ok(page)) => page
            .rates
            .iter()
            .try_for_each(|rate| rate.validate_contract().map_err(error)),
        Output::History(reply) => reply.validate_contract().map_err(error),
        _ => Ok(()),
    }
}

// ------------------------------------------------------- venue envelopes

fn number(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

/// Whether a retained answer is the venue's success, by its documented
/// envelope. EXI's reading of the same bytes is never consulted.
fn venue_success(venue: v1::ExiVenue, market: v1::MarketType, status: u16, body: &[u8]) -> bool {
    if !(200..300).contains(&status) {
        return false;
    }
    let Ok(json) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let object_error = |json: &Value| {
        json.as_object()
            .is_some_and(|object| object.contains_key("code") && object.contains_key("msg"))
    };
    match venue {
        // Binance answers errors as {"code": negative, "msg": ...}.
        v1::ExiVenue::Binance => !object_error(&json) || number(&json["code"]) == Some(0),
        v1::ExiVenue::Bybit => number(&json["retCode"]) == Some(0),
        v1::ExiVenue::Okx => json["code"].as_str() == Some("0"),
        v1::ExiVenue::Mexc => match market {
            v1::MarketType::Spot => !object_error(&json),
            _ => json["success"].as_bool() == Some(true) || number(&json["code"]) == Some(0),
        },
        v1::ExiVenue::Kraken => match market {
            v1::MarketType::Spot => json["error"].as_array().is_some_and(Vec::is_empty),
            _ => {
                json.get("error").is_none()
                    && json.get("errors").is_none()
                    && json["result"]
                        .as_str()
                        .is_none_or(|result| result == "success")
            }
        },
        v1::ExiVenue::Kucoin => json["code"].as_str() == Some("200000"),
        v1::ExiVenue::Coinbase => {
            json.get("error").is_none() && json.get("error_response").is_none()
        }
        v1::ExiVenue::Gateio => json.get("label").is_none(),
        _ => false,
    }
}

// ------------------------------------------------------------- judgment

struct Context<'a> {
    capture: &'a RestCapture,
    reader: &'a Reader,
    call: &'a RestCall,
    tokens: &'a FrameTokens,
    converted: &'a BTreeSet<(i128, u32)>,
    /// The window record times must lie in, when the reader enforces one.
    window: Option<(i128, i128)>,
    /// Where every reported time must lie, a day either side.
    span: (i128, i128),
    page_size: Option<u32>,
    /// The median close of the capture's raw candle answer.
    reference: Option<Decimal>,
    /// Magnitudes of stated values, where the venue states a side as a sign.
    unsigned: &'a BTreeSet<(i128, u32)>,
    /// A fixed candle interval the request names.
    duration_ms: Option<i64>,
    /// Why the venue's own answer requires a refusal, when it does.
    required_refusal: Option<String>,
    place: String,
}

struct Facts {
    values: Vec<(&'static str, v1::ExactDecimal)>,
    times: Vec<(&'static str, v1::Timestamp, TimeRole)>,
    ids: Vec<(&'static str, String)>,
    candles: Vec<[Option<v1::ExactDecimal>; 4]>,
    bbos: Vec<(Option<v1::ExactDecimal>, Option<v1::ExactDecimal>)>,
    spans: Vec<(Option<v1::Timestamp>, Option<v1::Timestamp>)>,
    ratios: Vec<[Option<v1::ExactDecimal>; 3]>,
}

impl Visit for Facts {
    fn span(&mut self, open: &Option<v1::Timestamp>, close: &Option<v1::Timestamp>) {
        self.spans.push((open.clone(), close.clone()));
    }
    fn ratio(
        &mut self,
        ratio: &Option<v1::ExactDecimal>,
        long: &Option<v1::ExactDecimal>,
        short: &Option<v1::ExactDecimal>,
    ) {
        self.ratios
            .push([ratio.clone(), long.clone(), short.clone()]);
    }
    fn value(&mut self, field: &'static str, value: &mut v1::ExactDecimal) {
        self.values.push((field, value.clone()));
    }
    fn time(&mut self, field: &'static str, value: &mut v1::Timestamp, role: TimeRole) {
        self.times.push((field, value.clone(), role));
    }
    fn id(&mut self, field: &'static str, value: &mut String) {
        self.ids.push((field, value.clone()));
    }
    fn candle(
        &mut self,
        open: &mut Option<v1::ExactDecimal>,
        high: &mut Option<v1::ExactDecimal>,
        low: &mut Option<v1::ExactDecimal>,
        close: &mut Option<v1::ExactDecimal>,
    ) {
        self.candles
            .push([open.clone(), high.clone(), low.clone(), close.clone()]);
    }
    fn bbo(&mut self, bid: &mut Option<v1::ExactDecimal>, ask: &mut Option<v1::ExactDecimal>) {
        self.bbos.push((bid.clone(), ask.clone()));
    }
}

fn facts(output: &Output) -> Facts {
    let mut copy = output.clone();
    let mut facts = Facts {
        values: Vec::new(),
        times: Vec::new(),
        ids: Vec::new(),
        candles: Vec::new(),
        bbos: Vec::new(),
        spans: Vec::new(),
        ratios: Vec::new(),
    };
    walk(&mut copy, &mut facts);
    facts
}

fn decimal(value: &Option<v1::ExactDecimal>) -> Option<Decimal> {
    value.as_ref().and_then(Decimal::from_contract)
}

fn instant_label(nanos: i128) -> String {
    time::OffsetDateTime::from_unix_timestamp_nanos(nanos)
        .ok()
        .and_then(|instant| {
            instant
                .format(&time::format_description::well_known::Rfc3339)
                .ok()
        })
        .unwrap_or_else(|| format!("{nanos} ns"))
}

/// Judge one reader answer.
fn judge(output: &Output, context: &Context<'_>, verdict: &mut Verdict) {
    let place = &context.place;
    let call = context.call;
    let venue = context.capture.venue;
    let market = context.capture.market;

    // Outcome: the venue's success answer becomes a page; an error, a refusal.
    let refused = refusal(output);
    let successes: Vec<bool> = call
        .exchanges
        .iter()
        .map(|exchange| {
            venue_success(
                venue,
                market,
                exchange.status,
                &context.capture.bodies[&exchange.file],
            )
        })
        .collect();
    // A client error other than a rate refusal says the venue does not serve
    // the request the reader built: a missing route or a parameter it rejects.
    let rejected: Vec<&RestExchange> = call
        .exchanges
        .iter()
        .filter(|exchange| (400..500).contains(&exchange.status) && exchange.status != 429)
        .collect();
    let retention = matches!(&refused, Some((Some(id), _)) if *id == v1::HistoricalPageProblemId::OutsideVenueRetention as u32);
    if !rejected.is_empty() && !retention {
        for exchange in rejected {
            verdict.finding(
                RestRule::Outcome,
                format!(
                    "{place}: the venue answers HTTP {} to the reader's request {}",
                    exchange.status, exchange.target
                ),
            );
        }
    } else if !successes.is_empty() {
        let all = successes.iter().all(|success| *success);
        // A refusal for retention, cursor progress or a page bound depends on
        // how far the venue's own list reaches, which needs a venue reader the
        // suite does not have.
        let bounded = matches!(&refused, Some((Some(id), _)) if [
            v1::HistoricalPageProblemId::OutsideVenueRetention as u32,
            v1::HistoricalPageProblemId::NoCursorProgress as u32,
            v1::HistoricalPageProblemId::AcquisitionBoundExceeded as u32,
        ]
        .contains(id));
        match (&refused, all) {
            (Some(_), true) if context.required_refusal.is_some() => {
                verdict.judged(RestRule::Outcome)
            }
            (None, true) if context.required_refusal.is_some() => verdict.finding(
                RestRule::Outcome,
                format!(
                    "{place}: answers a page although {}",
                    context.required_refusal.as_deref().unwrap_or_default()
                ),
            ),
            (Some((_, detail)), true) if bounded => verdict.unjudged(format!(
                "outcome: EXI refused a venue success as outside its list or bound ({detail})"
            )),
            (None, true) | (Some(_), false) => verdict.judged(RestRule::Outcome),
            (Some((_, detail)), true) => verdict.finding(
                RestRule::Outcome,
                format!("{place}: refuses the venue's success answer: {detail}"),
            ),
            (None, false) => verdict.finding(
                RestRule::Outcome,
                format!("{place}: answers a page from a venue error answer"),
            ),
        }
    }
    if refused.is_some() {
        return;
    }

    let mut copy = output.clone();
    // Scope: the page names what the request asked for.
    if let Reader::History(request) = context.reader {
        if let Some(scope) = page_scope(&mut copy) {
            if scope == requested_scope(request) {
                verdict.judged(RestRule::Scope);
            } else {
                verdict.finding(
                    RestRule::Scope,
                    format!("{place}: the page names {scope}, not the requested scope"),
                );
            }
        }
    }
    // Bound: records and refused rows stay within the requested page size.
    if let (Some((count, refused_rows)), Some(size)) = (rows(&mut copy), context.page_size) {
        if count <= size as usize {
            verdict.judged(RestRule::Bound);
        } else {
            verdict.finding(
                RestRule::Bound,
                format!("{place}: {count} rows exceed the requested page size {size}"),
            );
        }
        if refused_rows > 0 {
            *verdict
                .unjudged
                .entry("values of rows EXI refused".to_owned())
                .or_default() += refused_rows;
        }
    }

    let facts = facts(output);
    // A ratio may be the quotient of the two proportions the same answer states.
    let derived: BTreeSet<(i128, u32)> = facts
        .ratios
        .iter()
        .filter_map(|[_, long, short]| {
            let (long, short) = (decimal(long)?, decimal(short)?);
            let stated = |value: Decimal| context.tokens.decimal_keys.contains(&value.key());
            (stated(long) && stated(short))
                .then(|| quotient(long, short))
                .flatten()
        })
        .map(|value| value.key())
        .collect();
    // Value: stated by the answer, or a stated contract count converted by
    // the retained catalog's factor for the call's instrument.
    for (field, value) in &facts.values {
        let Some(value) = Decimal::from_contract(value) else {
            verdict.finding(
                RestRule::Value,
                format!("{place}: {field} cannot be read exactly"),
            );
            continue;
        };
        let quantity = field.contains("quantity") || field.contains("volume");
        if context.tokens.decimal_keys.contains(&value.key())
            || context.converted.contains(&value.key())
            || (*field == "ratio.ratio" && derived.contains(&value.key()))
            || (quantity && context.unsigned.contains(&value.key()))
        {
            verdict.judged(RestRule::Value);
        } else {
            verdict.finding(
                RestRule::Value,
                format!(
                    "{place}: {field} reports {}, which the venue's answer does not state",
                    value.render()
                ),
            );
        }
    }
    // Time: a venue time is stated by the answer; record times lie in the
    // requested window where the reader owns that window; every time lies
    // within a day of it.
    let mut record_times = Vec::new();
    for (field, timestamp, role) in &facts.times {
        let Some(instant) = nanos(timestamp) else {
            verdict.finding(RestRule::Time, format!("{place}: {field} has no unit"));
            continue;
        };
        if *role == TimeRole::Record {
            record_times.push(instant);
        }
        if matches!(
            timestamp.kind(),
            v1::TimestampKind::Receive | v1::TimestampKind::Producer
        ) {
            continue;
        }
        if instant < context.span.0 || instant > context.span.1 {
            verdict.finding(
                RestRule::Time,
                format!(
                    "{place}: {field} reports {}, outside a day of the request",
                    instant_label(instant)
                ),
            );
            continue;
        }
        if *role == TimeRole::Record {
            if let Some((start, end)) = context.window {
                if instant < start || instant >= end {
                    verdict.finding(
                        RestRule::Time,
                        format!(
                            "{place}: {field} reports {}, outside the requested window",
                            instant_label(instant)
                        ),
                    );
                    continue;
                }
            }
        }
        match timestamp.kind() {
            v1::TimestampKind::SourceEvent | v1::TimestampKind::SourceTransaction => {
                if context.tokens.instants_ns.contains(&instant) {
                    verdict.judged(RestRule::Time);
                } else {
                    verdict.finding(
                        RestRule::Time,
                        format!(
                            "{place}: {field} reports {} as a venue time the answer does not state",
                            instant_label(instant)
                        ),
                    );
                }
            }
            _ => verdict.judged(RestRule::Time),
        }
    }
    // A candle's close lies inside its own interval: its last millisecond,
    // never the next open.
    if let Some(duration) = context.duration_ms {
        for (open, close) in &facts.spans {
            let (Some(open), Some(close)) = (
                open.as_ref().and_then(nanos),
                close.as_ref().and_then(nanos),
            ) else {
                continue;
            };
            if open < close && close < open + ms_ns(duration) {
                verdict.judged(RestRule::Time);
            } else {
                verdict.finding(
                    RestRule::Time,
                    format!(
                        "{place}: a candle opened at {} closes at {}, outside its own interval",
                        instant_label(open),
                        instant_label(close)
                    ),
                );
            }
        }
    }
    // Order: a page and a funding list are oldest first, as the contract
    // states. A candle decoder's order is its service's to fix.
    let paged = matches!(output, Output::History(_) | Output::FundingRates(_));
    if paged && record_times.len() > 1 {
        if record_times.windows(2).all(|pair| pair[0] <= pair[1]) {
            verdict.judged(RestRule::Order);
        } else {
            verdict.finding(
                RestRule::Order,
                format!("{place}: records are not ordered by their times"),
            );
        }
    }
    // Identity: ids and sequences are copied from the answer.
    for (field, value) in &facts.ids {
        if context.tokens.identities.contains(value) {
            verdict.judged(RestRule::Identity);
        } else {
            verdict.finding(
                RestRule::Identity,
                format!("{place}: {field} {value} is not stated by the answer"),
            );
        }
    }
    magnitude(&facts, context, verdict);
    // Book: a candle's extremes bound its open and close; a BBO is not crossed.
    for [open, high, low, close] in &facts.candles {
        let (Some(high), Some(low)) = (decimal(high), decimal(low)) else {
            continue;
        };
        let inside = |value: &Option<v1::ExactDecimal>| {
            decimal(value).is_none_or(|value| {
                value.compare(&low) != Some(Ordering::Less)
                    && value.compare(&high) != Some(Ordering::Greater)
            })
        };
        if low.compare(&high) != Some(Ordering::Greater) && inside(open) && inside(close) {
            verdict.judged(RestRule::Book);
        } else {
            verdict.finding(
                RestRule::Book,
                format!("{place}: a candle's open or close lies outside its low and high"),
            );
        }
    }
    for (bid, ask) in &facts.bbos {
        if let (Some(bid), Some(ask)) = (decimal(bid), decimal(ask)) {
            if bid.compare(&ask) == Some(Ordering::Less) {
                verdict.judged(RestRule::Book);
            } else {
                verdict.finding(
                    RestRule::Book,
                    format!("{place}: a BBO's bid is not below its ask"),
                );
            }
        }
    }
    // Contract: the answer is valid on the wire. The open span's candle
    // travels as a forming candle, never as a closed page row.
    let valid = match (output, context.reader) {
        (Output::Klines(Ok((klines, _))), Reader::OpenSpanKlines(..)) => {
            klines.iter().try_for_each(|kline| match &kline.value {
                Some(candle) if candle.is_final == Some(false) => candle
                    .validate_contract()
                    .map_err(|error| error.to_string()),
                _ => Err("the open span's candle is not a forming candle".to_owned()),
            })
        }
        _ => validate(output),
    };
    match valid {
        Ok(()) => verdict.judged(RestRule::Contract),
        Err(error) => verdict.finding(
            RestRule::Contract,
            format!("{place}: the contract refuses the answer: {error}"),
        ),
    }
}

/// The ruled five-percent per-period funding magnitude bound.
const FUNDING_RATE_BOUND: Decimal = Decimal {
    unscaled: 5,
    scale: 2,
};

/// Fields that state one instrument's price, which agree in magnitude.
/// Depth levels are left out: a book change may sit far from the market.
fn price_field(field: &str) -> bool {
    matches!(
        field,
        "trade.price"
            | "bbo.bid_price"
            | "bbo.ask_price"
            | "mark.price"
            | "index.price"
            | "liquidation.price"
            | "funding.mark_price"
            | "kline.open"
            | "kline.high"
            | "kline.low"
            | "kline.close"
    ) || field.starts_with("candle.")
        || field.starts_with("mark_kline.")
}

/// Magnitude: prices lie within half to twice the median close the venue's
/// own candle answer states in this capture; a funding rate stays within the
/// ruled bound.
fn magnitude(facts: &Facts, context: &Context<'_>, verdict: &mut Verdict) {
    let place = &context.place;
    for (field, value) in &facts.values {
        let Some(value) = Decimal::from_contract(value) else {
            continue;
        };
        if price_field(field) {
            let Some(median) = context.reference else {
                verdict.unjudged(
                    "magnitude: the capture states no raw candle close for a price reference",
                );
                continue;
            };
            let low = value
                .multiply(Decimal::integer(2))
                .and_then(|doubled| doubled.compare(&median));
            let high = median
                .multiply(Decimal::integer(2))
                .and_then(|bound| value.compare(&bound));
            if low.is_none() || high.is_none() {
                verdict
                    .unjudged("magnitude: exact price-band comparison exceeds its numeric bounds");
            } else if low == Some(Ordering::Less) || high == Some(Ordering::Greater) {
                verdict.finding(
                    RestRule::Magnitude,
                    format!(
                        "{place}: {field} reports {}, outside half to twice the venue's median close {}",
                        value.render(),
                        median.render()
                    ),
                );
            } else {
                verdict.judged(RestRule::Magnitude);
            }
        } else if *field == "funding.rate" {
            let absolute = Decimal {
                unscaled: value.unscaled.saturating_abs(),
                scale: value.scale,
            };
            match absolute.compare(&FUNDING_RATE_BOUND) {
                Some(Ordering::Greater) => verdict.finding(
                    RestRule::Magnitude,
                    format!(
                        "{place}: funding.rate reports {}, beyond the ruled five-percent per-period bound",
                        value.render()
                    ),
                ),
                Some(_) => verdict.judged(RestRule::Magnitude),
                None => verdict.unjudged("magnitude: exact funding-band comparison exceeds its numeric bounds"),
            }
        }
    }
}

fn lexeme_decimal(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(text) => Decimal::parse(text),
        Value::Number(number) => Decimal::parse(&number.to_string()),
        _ => None,
    }
}

/// Closing prices a venue's raw candle answer states, read by the column or
/// key its documentation gives, never through EXI.
fn raw_closes(venue: v1::ExiVenue, market: v1::MarketType, body: &[u8]) -> Vec<Decimal> {
    let Ok(json) = serde_json::from_slice::<Value>(body) else {
        return Vec::new();
    };
    let column = |rows: Option<&Value>, index: usize| -> Vec<Decimal> {
        rows.and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| row.as_array().and_then(|row| row.get(index)))
                    .filter_map(lexeme_decimal)
                    .collect()
            })
            .unwrap_or_default()
    };
    let key = |rows: Option<&Value>, name: &str| -> Vec<Decimal> {
        rows.and_then(Value::as_array)
            .map(|rows| {
                rows.iter()
                    .filter_map(|row| lexeme_decimal(&row[name]))
                    .collect()
            })
            .unwrap_or_default()
    };
    let list = |values: Option<&Value>| -> Vec<Decimal> {
        values
            .and_then(Value::as_array)
            .map(|values| values.iter().filter_map(lexeme_decimal).collect())
            .unwrap_or_default()
    };
    let spot = market == v1::MarketType::Spot;
    match venue {
        // [open time, open, high, low, close, ...]
        v1::ExiVenue::Binance => column(Some(&json), 4),
        v1::ExiVenue::Bybit => column(json.pointer("/result/list"), 4),
        v1::ExiVenue::Okx => column(json.get("data"), 4),
        v1::ExiVenue::Mexc if spot => column(Some(&json), 4),
        v1::ExiVenue::Mexc => list(json.pointer("/data/close")),
        // Spot: {"result": {"<pair>": [[time, open, high, low, close, ...]]}}.
        v1::ExiVenue::Kraken if spot => json["result"]
            .as_object()
            .map(|result| {
                result
                    .iter()
                    .filter(|(name, _)| name.as_str() != "last")
                    .flat_map(|(_, rows)| column(Some(rows), 4))
                    .collect()
            })
            .unwrap_or_default(),
        v1::ExiVenue::Kraken => key(json.get("candles"), "close"),
        // Spot: [time, open, close, high, low, ...]; futures: [time, open, high, low, close, ...].
        v1::ExiVenue::Kucoin if spot => column(json.get("data"), 2),
        v1::ExiVenue::Kucoin => column(json.get("data"), 4),
        v1::ExiVenue::Coinbase if spot => key(json.get("candles"), "close"),
        v1::ExiVenue::Coinbase => list(json.pointer("/result/close")),
        // Spot: [time, quote volume, close, high, low, open, base volume, closed].
        v1::ExiVenue::Gateio if spot => column(Some(&json), 2),
        v1::ExiVenue::Gateio => key(Some(&json), "c"),
        _ => Vec::new(),
    }
}

fn median(values: &[Decimal]) -> Option<Decimal> {
    let scale = values.iter().map(|value| value.scale).max()?;
    let mut aligned: Vec<(i128, Decimal)> = values
        .iter()
        .filter(|value| value.unscaled > 0)
        .map(|value| value.aligned(scale).map(|aligned| (aligned, *value)))
        .collect::<Option<_>>()?;
    aligned.sort_unstable_by_key(|(value, _)| *value);
    aligned
        .get(aligned.len().checked_sub(1)? / 2)
        .map(|(_, value)| *value)
}

/// The capture's price reference: its trade-candle answer's median close.
fn reference(capture: &RestCapture) -> Option<Decimal> {
    let call = capture.manifest.calls.iter().find(|call| {
        matches!(call.reader.as_str(), "klines" | "open_span_klines") && !call.exchanges.is_empty()
    })?;
    let closes: Vec<Decimal> = call
        .exchanges
        .iter()
        .filter(|exchange| (200..300).contains(&exchange.status))
        .flat_map(|exchange| {
            raw_closes(
                capture.venue,
                capture.market,
                &capture.bodies[&exchange.file],
            )
        })
        .collect();
    median(&closes)
}

/// `numerator / denominator` at the ruled financial scale, rounded half to
/// even, computed independently of EXI.
fn quotient(numerator: Decimal, denominator: Decimal) -> Option<Decimal> {
    if denominator.unscaled == 0 {
        return None;
    }
    let scale = u32::try_from(exi_syntax::decimal::FINANCIAL_DECIMAL_SCALE).ok()?;
    // numerator / denominator = (n / d) * 10^(denominator.scale - numerator.scale).
    let shift = i64::from(scale) + i64::from(denominator.scale) - i64::from(numerator.scale);
    let (mut top, mut bottom) = (numerator.unscaled, denominator.unscaled);
    if shift >= 0 {
        top = top.checked_mul(10i128.checked_pow(u32::try_from(shift).ok()?)?)?;
    } else {
        bottom = bottom.checked_mul(10i128.checked_pow(u32::try_from(-shift).ok()?)?)?;
    }
    if bottom < 0 {
        top = top.checked_neg()?;
        bottom = bottom.checked_neg()?;
    }
    let mut unscaled = top.div_euclid(bottom);
    let remainder = top.rem_euclid(bottom);
    let twice = remainder.checked_mul(2)?;
    if twice > bottom || (twice == bottom && unscaled % 2 != 0) {
        unscaled = unscaled.checked_add(1)?;
    }
    Some(Decimal { unscaled, scale })
}

/// Gate's futures trade answers state the taker side as the sign of `size`
/// (its v4 API reference), so a reported quantity may be a stated magnitude.
fn signed_sizes(venue: v1::ExiVenue, market: v1::MarketType) -> bool {
    venue == v1::ExiVenue::Gateio && market == v1::MarketType::Futures
}

fn unsigned_keys(tokens: &FrameTokens) -> BTreeSet<(i128, u32)> {
    tokens
        .decimals
        .iter()
        .map(|value| {
            Decimal {
                unscaled: value.unscaled.saturating_abs(),
                scale: value.scale,
            }
            .rounded_financial()
            .key()
        })
        .collect()
}

/// The fixed duration of the candle interval a call names, from the schema.
fn call_duration_ms(reader: &Reader) -> Option<i64> {
    let token = match reader {
        Reader::Klines(_, page)
        | Reader::OpenSpanKlines(_, page)
        | Reader::MarkPriceKlines(_, page) => page.interval.as_str(),
        Reader::History(PublicHistoryCall::GetHistoricalIndexPriceKlines(r)) => r.interval.as_str(),
        Reader::History(PublicHistoryCall::GetHistoricalRateKlines(r)) => r.interval.as_str(),
        Reader::History(PublicHistoryCall::GetHistoricalContinuousKlines(r)) => r.interval.as_str(),
        _ => return None,
    };
    match exi_venues::kline_interval::canonical_chart_kline_interval(token)?.boundary {
        exi_venues::kline_interval::KlineIntervalBoundary::Fixed { duration_ms } => {
            Some(duration_ms)
        }
        _ => None,
    }
}

/// Gate's liquidation answers carry no order id; two orders at one `time`
/// cannot be told apart, and EXI documents refusing such a page.
fn required_refusal(capture: &RestCapture, reader: &Reader, call: &RestCall) -> Option<String> {
    if capture.venue != v1::ExiVenue::Gateio
        || !matches!(
            reader,
            Reader::History(PublicHistoryCall::GetHistoricalLiquidations(_))
        )
    {
        return None;
    }
    let mut seen = BTreeSet::new();
    for exchange in &call.exchanges {
        let rows: Vec<Value> = serde_json::from_slice(&capture.bodies[&exchange.file]).ok()?;
        for row in rows {
            if !seen.insert(row.get("time")?.to_string()) {
                return Some(
                    "the venue states two liquidation orders at one time and no order id"
                        .to_owned(),
                );
            }
        }
    }
    None
}

/// Every value the call's answers state, converted by the instrument's
/// retained catalog factors.
fn conversions(
    capture: &RestCapture,
    reader: &Reader,
    tokens: &FrameTokens,
) -> Fallible<BTreeSet<(i128, u32)>> {
    let mut converted = BTreeSet::new();
    let (Some(facts), Some(instrument)) = (
        crate::facts::for_venue(capture.venue),
        call_instrument(reader),
    ) else {
        return Ok(converted);
    };
    let bodies: Vec<&[u8]> = capture.catalogs.iter().map(Vec::as_slice).collect();
    let symbol = crate::rules::fold_symbol(&instrument.venue_symbol);
    for rule in facts.factors(capture.market, &bodies)? {
        if crate::rules::fold_symbol(&rule.canonical_symbol) != symbol {
            continue;
        }
        let product = rule
            .factors
            .iter()
            .try_fold(Decimal::integer(1), |acc, token| {
                Decimal::parse(token)
                    .filter(|factor| factor.unscaled > 0)
                    .and_then(|factor| acc.multiply(factor))
            });
        let Some(product) = product.filter(|product| product.key() != (1, 0)) else {
            continue;
        };
        for value in &tokens.decimals {
            if let Some(scaled) = value.multiply(product) {
                converted.insert(scaled.rounded_financial().key());
            }
        }
    }
    Ok(converted)
}

fn call_tokens(capture: &RestCapture, call: &RestCall) -> FrameTokens {
    let mut tokens = FrameTokens::default();
    for exchange in &call.exchanges {
        if let Ok(json) = serde_json::from_slice::<Value>(&capture.bodies[&exchange.file]) {
            collect_tokens(&json, &mut tokens);
        }
    }
    tokens
}

fn ms_ns(ms: i64) -> i128 {
    i128::from(ms) * 1_000_000
}

/// The request's window: enforced for history pages and funding lists, and
/// only as a day's span for candle decoders, whose service trims the page.
struct Bounds {
    window: Option<(i128, i128)>,
    span: (i128, i128),
    page_size: Option<u32>,
}

fn windows(reader: &Reader, observed: i128) -> Bounds {
    let around = |window: (i128, i128)| (window.0 - MARGIN_NS, window.1 + MARGIN_NS);
    match reader {
        Reader::Klines(_, page)
        | Reader::OpenSpanKlines(_, page)
        | Reader::MarkPriceKlines(_, page) => Bounds {
            window: None,
            span: around((ms_ns(page.cursor_ms), ms_ns(page.page_end_exclusive_ms))),
            page_size: None,
        },
        Reader::FundingRates(_, page) => {
            let window = (ms_ns(page.start_ms), ms_ns(page.end_exclusive_ms));
            Bounds {
                window: Some(window),
                span: around(window),
                page_size: Some(page.page_size),
            }
        }
        Reader::History(call) => {
            let (window, size) = requested_window(call);
            match window {
                Some(window) => Bounds {
                    window: Some(window),
                    span: around(window),
                    page_size: Some(size),
                },
                None => Bounds {
                    window: None,
                    span: around((observed, observed)),
                    page_size: Some(size),
                },
            }
        }
    }
}

// ---------------------------------------------------------------- controls

/// A defect planted in one real answer, judged by the same rules.
struct Control {
    name: &'static str,
    rule: RestRule,
    apply: fn(&mut Output) -> bool,
}

/// The two controls the pass reports beside [`controls`]: the retained answer
/// whose hash a changed byte no longer holds, and the demanded instrument the
/// catalog drops.
pub(crate) const REPORTED_CONTROLS: &[(RestRule, &str)] = &[
    (
        RestRule::Provenance,
        "a retained answer differs from its hash",
    ),
    (
        RestRule::Catalog,
        "a called instrument is missing from the catalog",
    ),
];

struct FirstValue(fn(&mut v1::ExactDecimal) -> bool, bool);
impl Visit for FirstValue {
    fn value(&mut self, _: &'static str, value: &mut v1::ExactDecimal) {
        if !self.1 {
            self.1 = (self.0)(value);
        }
    }
}

struct FirstSourceTime(bool);
impl Visit for FirstSourceTime {
    fn time(&mut self, _: &'static str, value: &mut v1::Timestamp, _: TimeRole) {
        if !self.0
            && matches!(
                value.kind(),
                v1::TimestampKind::SourceEvent | v1::TimestampKind::SourceTransaction
            )
        {
            if let Some(changed) = value.epoch_value.checked_mul(1000) {
                value.epoch_value = changed;
                self.0 = true;
            }
        }
    }
}

struct FirstId(bool);
impl Visit for FirstId {
    fn id(&mut self, _: &'static str, value: &mut String) {
        if !self.0 {
            *value = "exi-suite-no-such-id".to_owned();
            self.0 = true;
        }
    }
}

struct InvertCandle(bool);
impl Visit for InvertCandle {
    fn candle(
        &mut self,
        _: &mut Option<v1::ExactDecimal>,
        high: &mut Option<v1::ExactDecimal>,
        low: &mut Option<v1::ExactDecimal>,
        _: &mut Option<v1::ExactDecimal>,
    ) {
        if !self.0
            && high.is_some()
            && decimal(high).map(|v| v.key()) != decimal(low).map(|v| v.key())
        {
            std::mem::swap(high, low);
            self.0 = true;
        }
    }
}

fn unstated_digit(output: &mut Output) -> bool {
    let mut visit = FirstValue(
        |value| {
            rewrite(value, |value| {
                Some(Decimal {
                    unscaled: value.unscaled.checked_mul(10)?.checked_add(7)?,
                    scale: value.scale.checked_add(1)?,
                })
            })
        },
        false,
    );
    walk(output, &mut visit);
    visit.1
}

fn time_unit_slip(output: &mut Output) -> bool {
    let mut visit = FirstSourceTime(false);
    walk(output, &mut visit);
    visit.0
}

fn foreign_id(output: &mut Output) -> bool {
    let mut visit = FirstId(false);
    walk(output, &mut visit);
    visit.0
}

fn inverted_candle(output: &mut Output) -> bool {
    let mut visit = InvertCandle(false);
    walk(output, &mut visit);
    visit.0
}

fn refused(output: &mut Output) -> bool {
    if refusal(output).is_some() {
        return false;
    }
    let problem = exi_venues::venue::history_acquisition::history_problem(
        v1::HistoricalPageProblemId::SourceMappingUnavailable,
        "refused by the self-check",
    );
    *output = match output {
        Output::Klines(_) => Output::Klines(Err("refused by the self-check".to_owned())),
        Output::MarkPriceKlines(_) => {
            Output::MarkPriceKlines(Err("refused by the self-check".to_owned()))
        }
        Output::FundingRates(_) => {
            Output::FundingRates(Err("refused by the self-check".to_owned()))
        }
        Output::History(reply) => Output::History(match reply {
            PublicHistoryReply::GetHistoricalTrades(_) => {
                PublicHistoryReply::GetHistoricalTrades(v1::HistoricalTradeResult {
                    outcome: Some(v1::historical_trade_result::Outcome::Problem(problem)),
                })
            }
            PublicHistoryReply::GetHistoricalOpenInterest(_) => {
                PublicHistoryReply::GetHistoricalOpenInterest(v1::HistoricalOpenInterestResult {
                    outcome: Some(v1::historical_open_interest_result::Outcome::Problem(
                        problem,
                    )),
                })
            }
            PublicHistoryReply::GetHistoricalIndexPriceKlines(_) => {
                PublicHistoryReply::GetHistoricalIndexPriceKlines(
                    v1::HistoricalIndexPriceKlineResult {
                        outcome: Some(v1::historical_index_price_kline_result::Outcome::Problem(
                            problem,
                        )),
                    },
                )
            }
            _ => return false,
        }),
    };
    true
}

fn foreign_scope(output: &mut Output) -> bool {
    let Output::History(reply) = output else {
        return false;
    };
    match reply {
        PublicHistoryReply::GetHistoricalTrades(result) => match &mut result.outcome {
            Some(v1::historical_trade_result::Outcome::Page(page)) => match &mut page.instrument {
                Some(instrument) => {
                    instrument.venue_symbol = "NOSUCHSYMBOL".to_owned();
                    true
                }
                None => false,
            },
            _ => false,
        },
        PublicHistoryReply::GetHistoricalOpenInterest(result) => match &mut result.outcome {
            Some(v1::historical_open_interest_result::Outcome::Page(page)) => {
                page.scope = None;
                true
            }
            _ => false,
        },
        PublicHistoryReply::GetHistoricalIndexPriceKlines(result) => match &mut result.outcome {
            Some(v1::historical_index_price_kline_result::Outcome::Page(page)) => {
                match &mut page.index {
                    Some(index) => {
                        index.native_index_symbol.push_str("-NOSUCH");
                        true
                    }
                    None => false,
                }
            }
            _ => false,
        },
        _ => false,
    }
}

fn overfull(output: &mut Output) -> bool {
    let Output::History(reply) = output else {
        return false;
    };
    with_page!(reply, |page| {
        match page.records.first().cloned() {
            Some(first) => {
                // Far past any page size the contract admits.
                page.records.resize(100_001, first);
                true
            }
            None => false,
        }
    })
    .unwrap_or(false)
}

fn reversed(output: &mut Output) -> bool {
    let distinct = |times: Vec<i128>| times.windows(2).any(|pair| pair[0] != pair[1]);
    let facts = facts(output);
    let times: Vec<i128> = facts
        .times
        .iter()
        .filter(|(_, _, role)| *role == TimeRole::Record)
        .filter_map(|(_, time, _)| nanos(time))
        .collect();
    // Only an ordered page with two distinct times can be put out of order.
    if !times.windows(2).all(|pair| pair[0] <= pair[1]) || !distinct(times) {
        return false;
    }
    match output {
        Output::FundingRates(Ok(page)) => page.rates.reverse(),
        Output::History(reply) => {
            if with_page!(reply, |page| page.records.reverse()).is_none() {
                return false;
            }
        }
        _ => return false,
    }
    true
}

fn contract_breach(output: &mut Output) -> bool {
    match output {
        Output::Klines(Ok((klines, _))) => klines.first_mut().is_some_and(|kline| {
            kline.value = None;
            true
        }),
        Output::MarkPriceKlines(Ok(klines)) => klines.first_mut().is_some_and(|kline| {
            kline.open_time = None;
            true
        }),
        Output::FundingRates(Ok(page)) => page.rates.first_mut().is_some_and(|rate| {
            rate.funding_time = None;
            true
        }),
        Output::History(reply) => with_page!(reply, |page| {
            page.observed_at = None;
            true
        })
        .unwrap_or(false),
        _ => false,
    }
}

struct FirstPrice(bool);
impl Visit for FirstPrice {
    fn value(&mut self, field: &'static str, value: &mut v1::ExactDecimal) {
        if !self.0 && price_field(field) {
            self.0 = rewrite(value, |value| value.multiply(Decimal::integer(1000)));
        }
    }
}

fn thousandfold(output: &mut Output) -> bool {
    let mut visit = FirstPrice(false);
    walk(output, &mut visit);
    visit.0
}

/// A swap is visible only where price and quantity differ by more than the band.
fn swapped_trade(output: &mut Output) -> bool {
    let Output::History(PublicHistoryReply::GetHistoricalTrades(result)) = output else {
        return false;
    };
    let Some(v1::historical_trade_result::Outcome::Page(page)) = &mut result.outcome else {
        return false;
    };
    for record in &mut page.records {
        let (Some(price), Some(quantity)) = (
            decimal(&record.price),
            record
                .quantity
                .as_ref()
                .and_then(|quantity| decimal(&quantity.value)),
        ) else {
            continue;
        };
        let apart = quantity
            .multiply(Decimal::integer(2))
            .and_then(|doubled| doubled.compare(&price))
            == Some(Ordering::Less);
        if let (true, Some(slot)) = (apart, record.quantity.as_mut()) {
            std::mem::swap(&mut record.price, &mut slot.value);
            return true;
        }
    }
    false
}

fn currency_funding(output: &mut Output) -> bool {
    let Output::FundingRates(Ok(page)) = output else {
        return false;
    };
    page.rates
        .iter_mut()
        .filter_map(|rate| rate.rate.as_mut())
        .any(|rate| {
            rewrite(rate, |value| {
                (value.unscaled != 0)
                    .then(|| value.multiply(Decimal::integer(100_000)))
                    .flatten()
            })
        })
}

#[allow(dead_code)] // The coverage guard reads the control inventory.
/// The fixed controls' rule labels and names, for the coverage guard.
pub(crate) fn control_inventory() -> Vec<(&'static str, &'static str)> {
    controls()
        .into_iter()
        .map(|control| (control.rule.label(), control.name))
        .collect()
}

fn controls() -> Vec<Control> {
    vec![
        Control {
            name: "a successful venue answer is refused",
            rule: RestRule::Outcome,
            apply: refused,
        },
        Control {
            name: "a page names another scope",
            rule: RestRule::Scope,
            apply: foreign_scope,
        },
        Control {
            name: "a page exceeds its page size",
            rule: RestRule::Bound,
            apply: overfull,
        },
        Control {
            name: "a value with a digit the answer does not state",
            rule: RestRule::Value,
            apply: unstated_digit,
        },
        Control {
            name: "a venue time read in the wrong unit",
            rule: RestRule::Time,
            apply: time_unit_slip,
        },
        Control {
            name: "an id the answer does not state",
            rule: RestRule::Identity,
            apply: foreign_id,
        },
        Control {
            name: "records in reverse order",
            rule: RestRule::Order,
            apply: reversed,
        },
        Control {
            name: "a price a thousand times too large",
            rule: RestRule::Magnitude,
            apply: thousandfold,
        },
        Control {
            name: "a trade's price and quantity swapped",
            rule: RestRule::Magnitude,
            apply: swapped_trade,
        },
        Control {
            name: "a funding rate in currency units",
            rule: RestRule::Magnitude,
            apply: currency_funding,
        },
        Control {
            name: "a candle with its high and low swapped",
            rule: RestRule::Book,
            apply: inverted_candle,
        },
        Control {
            name: "an answer the wire contract refuses",
            rule: RestRule::Contract,
            apply: contract_breach,
        },
    ]
}

// ------------------------------------------------------------------- run

/// Cell outcome per venue, market and reader.
#[derive(Default)]
struct Cell {
    judged_calls: usize,
    /// Refusals the venue's own answer requires, judged as correct.
    judged_refusals: usize,
    claims: usize,
    findings: usize,
    reasons: BTreeSet<String>,
}

fn catalog_verdict(
    capture: &RestCapture,
    catalog: &Result<v1::CatalogSnapshot, String>,
    calls: &[Reader],
    verdict: &mut Verdict,
) {
    match catalog {
        Ok(snapshot) => {
            verdict.judged(RestRule::Catalog);
            for reader in calls {
                if let Some(instrument) = call_instrument(reader) {
                    if snapshot
                        .instruments
                        .iter()
                        .any(|record| record.instrument.as_ref() == Some(instrument))
                    {
                        verdict.judged(RestRule::Catalog);
                    } else {
                        verdict.finding(
                            RestRule::Catalog,
                            format!(
                                "{}: {} is absent from the retained catalog",
                                capture.name(),
                                instrument.venue_symbol
                            ),
                        );
                    }
                }
            }
        }
        Err(error) => verdict.finding(
            RestRule::Catalog,
            format!(
                "{}: the retained catalog does not decode: {error}",
                capture.name()
            ),
        ),
    }
}

enum RequestSymbolInput {
    Instrument(String),
    OutsideScope(&'static str),
    Unjudged(String),
    Finding(String),
}

enum RequestSymbolClaim {
    Matched(RequestSymbolControlSubject),
    OutsideScope(String),
    NotJudged(String),
    Finding(String),
}

#[derive(Default)]
struct RequestSymbolCounts {
    matched: usize,
    outside_scope: usize,
    not_judged: usize,
    findings: usize,
    outside_reasons: BTreeMap<String, usize>,
    not_judged_reasons: BTreeMap<String, usize>,
}

impl RequestSymbolCounts {
    fn absorb(&mut self, other: RequestSymbolCounts) {
        self.matched += other.matched;
        self.outside_scope += other.outside_scope;
        self.not_judged += other.not_judged;
        self.findings += other.findings;
        for (reason, count) in other.outside_reasons {
            *self.outside_reasons.entry(reason).or_default() += count;
        }
        for (reason, count) in other.not_judged_reasons {
            *self.not_judged_reasons.entry(reason).or_default() += count;
        }
    }
}

struct RequestSymbolControlSubject {
    native_symbol: String,
    normalized_symbol: String,
    other_native_symbol: Option<String>,
}

struct RequestSymbolControls {
    subject: RequestSymbolControlSubject,
    normalized_caught: Option<bool>,
    other_instrument_caught: Option<bool>,
    other_market_caught: Option<(v1::MarketType, bool)>,
}

enum RequestMarketError {
    Finding(String),
    Unjudged(String),
}

fn request_market(
    venue: v1::ExiVenue,
    url: &url::Url,
    upstream_url: &url::Url,
) -> Result<Option<v1::MarketType>, RequestMarketError> {
    let path: Vec<&str> = url.path_segments().into_iter().flatten().collect();
    let query = |name: &str| {
        url.query_pairs()
            .find_map(|(found, value)| (found == name).then(|| value.into_owned()))
    };
    let market = match venue {
        v1::ExiVenue::Binance if path.first() == Some(&"fapi") => Some(v1::MarketType::Futures),
        v1::ExiVenue::Binance if path.first() == Some(&"futures") => Some(v1::MarketType::Futures),
        v1::ExiVenue::Binance if path.starts_with(&["api", "v3"]) => Some(v1::MarketType::Spot),
        v1::ExiVenue::Bybit => match query("category").as_deref() {
            Some("spot") => Some(v1::MarketType::Spot),
            Some("linear" | "inverse") => Some(v1::MarketType::Futures),
            Some(other) => {
                return Err(RequestMarketError::Unjudged(format!(
                    "unknown market selector category={other}"
                )));
            }
            None => None,
        },
        v1::ExiVenue::Mexc if path.starts_with(&["api", "v1", "contract"]) => {
            Some(v1::MarketType::Futures)
        }
        v1::ExiVenue::Mexc if path.starts_with(&["api", "v3"]) => Some(v1::MarketType::Spot),
        v1::ExiVenue::Kraken if path.starts_with(&["0", "public"]) => Some(v1::MarketType::Spot),
        v1::ExiVenue::Kraken
            if path.starts_with(&["api", "charts"])
                || path.starts_with(&["api", "history"])
                || path.starts_with(&["derivatives", "api"]) =>
        {
            Some(v1::MarketType::Futures)
        }
        v1::ExiVenue::Kucoin => {
            let mut market = None;
            let mut state = |stated| {
                if market.is_some_and(|current| current != stated) {
                    Err(RequestMarketError::Finding(
                        "conflicting KuCoin market selectors".to_owned(),
                    ))
                } else {
                    market = Some(stated);
                    Ok(())
                }
            };
            match query("tradeType").as_deref() {
                Some("FUTURES") => state(v1::MarketType::Futures)?,
                Some("SPOT") => state(v1::MarketType::Spot)?,
                Some(other) => {
                    return Err(RequestMarketError::Unjudged(format!(
                        "unknown market selector tradeType={other}"
                    )));
                }
                None => {}
            }
            // Unified analytics routes serve futures data from api.kucoin.com too.
            let unified_analytics = path.starts_with(&["api", "ua", "v2", "market"]);
            match upstream_url.host_str() {
                Some("api.kucoin.com") if unified_analytics => {}
                Some("api.kucoin.com") => state(v1::MarketType::Spot)?,
                Some("api-futures.kucoin.com") => {
                    state(v1::MarketType::Futures)?;
                }
                Some(host) => {
                    return Err(RequestMarketError::Unjudged(format!("unknown host {host}")));
                }
                None => {}
            }
            if path.starts_with(&["api", "v1", "kline"])
                || path.starts_with(&["api", "v1", "trade"])
                || path.starts_with(&["api", "v1", "index"])
            {
                state(v1::MarketType::Futures)?;
            }
            if path.starts_with(&["api", "v1", "market"]) {
                state(v1::MarketType::Spot)?;
            }
            if query("symbol")
                .as_deref()
                .is_some_and(|symbol| symbol.ends_with('M'))
            {
                state(v1::MarketType::Futures)?;
            }
            Some(market.ok_or_else(|| {
                RequestMarketError::Unjudged(
                    "KuCoin request does not state a readable market".to_owned(),
                )
            })?)
        }
        v1::ExiVenue::Coinbase if path.starts_with(&["api", "v3", "brokerage"]) => {
            Some(v1::MarketType::Spot)
        }
        v1::ExiVenue::Coinbase if path.starts_with(&["api", "v2", "public"]) => {
            Some(v1::MarketType::Futures)
        }
        v1::ExiVenue::Gateio if path.starts_with(&["api", "v4", "spot"]) => {
            Some(v1::MarketType::Spot)
        }
        v1::ExiVenue::Gateio if path.starts_with(&["api", "v4", "futures"]) => {
            Some(v1::MarketType::Futures)
        }
        _ => None,
    };
    Ok(market)
}

fn call_market(reader: &Reader) -> Option<v1::MarketType> {
    use PublicHistoryCall as C;
    let value = match reader {
        Reader::Klines(instrument, _)
        | Reader::OpenSpanKlines(instrument, _)
        | Reader::MarkPriceKlines(instrument, _)
        | Reader::FundingRates(instrument, _) => instrument.market_type,
        Reader::History(call) => match call {
            C::GetHistoricalTrades(request) => request.instrument.as_ref()?.market_type,
            C::GetHistoricalBbo(request) => request.instrument.as_ref()?.market_type,
            C::GetHistoricalMarkPrices(request) => request.instrument.as_ref()?.market_type,
            C::GetHistoricalIndexPrices(request) => request.index.as_ref()?.market_type,
            C::GetHistoricalIndexPriceKlines(request) => request.index.as_ref()?.market_type,
            C::GetHistoricalOpenInterest(request) => request.scope.as_ref()?.venue_market().ok()?.1,
            C::GetHistoricalLongShortRatios(request) => {
                request.scope.as_ref()?.venue_market().ok()?.1
            }
            C::GetHistoricalTopTraderRatios(request) => {
                request.scope.as_ref()?.venue_market().ok()?.1
            }
            C::GetHistoricalTakerVolumes(request) => request.scope.as_ref()?.venue_market().ok()?.1,
            C::GetHistoricalLiquidations(request) => request.instrument.as_ref()?.market_type,
            C::GetHistoricalContinuousKlines(request) => {
                request.contract_group.as_ref()?.market_type
            }
            C::GetHistoricalRateKlines(request) => request.instrument.as_ref()?.market_type,
            C::GetRecentDepthCommits(request) => request.instrument.as_ref()?.market_type,
            C::GetRecentIndexPrices(request) => request.index.as_ref()?.market_type,
        },
    };
    v1::MarketType::try_from(value).ok()
}

fn known_non_selector(name: &str) -> bool {
    matches!(
        name,
        "after"
            | "bar"
            | "before"
            | "begin"
            | "category"
            | "contractType"
            | "count"
            | "cursor"
            | "end"
            | "endAt"
            | "endTime"
            | "end_timestamp"
            | "from"
            | "granularity"
            | "instType"
            | "interval"
            | "intervalTime"
            | "kind"
            | "klineType"
            | "limit"
            | "maxCount"
            | "offset"
            | "page"
            | "pageSize"
            | "page_num"
            | "page_size"
            | "period"
            | "product_type"
            | "range"
            | "resolution"
            | "reverse"
            | "s"
            | "since"
            | "sort"
            | "sorting"
            | "start"
            | "startAt"
            | "startTime"
            | "start_timestamp"
            | "to"
            | "tradeType"
            | "type"
            | "unit"
    )
}

fn request_symbol_input(venue: v1::ExiVenue, target: &str) -> RequestSymbolInput {
    let full_target = if target.starts_with('/') {
        format!("http://exi-suite{target}")
    } else {
        format!("http://exi-suite/{target}")
    };
    let Ok(url) = url::Url::parse(&full_target) else {
        return RequestSymbolInput::Unjudged(
            "the retained request target is not a URL path".to_owned(),
        );
    };
    let path: Vec<&str> = url.path_segments().into_iter().flatten().collect();
    let selector_names: &[&str] = match venue {
        v1::ExiVenue::Binance => &["symbol", "pair"],
        v1::ExiVenue::Bybit => &["symbol"],
        v1::ExiVenue::Okx => &["instId"],
        v1::ExiVenue::Mexc => &["symbol"],
        v1::ExiVenue::Kraken => &["pair"],
        v1::ExiVenue::Kucoin => &["symbol"],
        v1::ExiVenue::Coinbase => &["instrument_name"],
        v1::ExiVenue::Gateio => &["currency_pair", "contract"],
        _ => &[],
    };
    let is_okx_index = venue == v1::ExiVenue::Okx
        && path
            .iter()
            .any(|segment| *segment == "history-index-candles");
    let is_kucoin_index = venue == v1::ExiVenue::Kucoin
        && path
            .windows(2)
            .any(|segments| segments == ["index", "query"]);
    let mut symbols = BTreeSet::new();
    let mut unknown = BTreeSet::new();
    let mut has_index_selector = is_okx_index || is_kucoin_index;
    let mut has_currency_selector = false;
    for (name, value) in url.query_pairs() {
        if name == "index_name"
            || (is_okx_index && name == "instId")
            || (is_kucoin_index && name == "symbol")
        {
            has_index_selector = true;
            continue;
        }
        if name == "ccy" || name == "currency" {
            has_currency_selector = true;
            continue;
        }
        if !selector_names.contains(&name.as_ref()) {
            if !known_non_selector(&name) {
                unknown.insert(name.into_owned());
            }
            continue;
        }
        if value.is_empty() {
            return RequestSymbolInput::Unjudged(format!("unknown selector {name}"));
        }
        if venue == v1::ExiVenue::Gateio && name == "contract" {
            let prefix = value
                .strip_prefix("mark_")
                .or_else(|| value.strip_prefix("index_"));
            if let Some(symbol) = prefix {
                if !path.starts_with(&["api", "v4", "futures"])
                    || path.last() != Some(&"candlesticks")
                {
                    return RequestSymbolInput::Finding(format!(
                        "selector contract uses {} outside Gate.io futures candlesticks",
                        &value[..value.len() - symbol.len()]
                    ));
                }
                symbols.insert(symbol.to_owned());
            } else {
                symbols.insert(value.into_owned());
            }
        } else {
            symbols.insert(value.into_owned());
        }
    }

    let path_symbol = match venue {
        v1::ExiVenue::Mexc => path
            .iter()
            .position(|segment| *segment == "contract")
            .and_then(|contract| match path.get(contract + 1).copied() {
                Some("kline") => match path.get(contract + 2).copied() {
                    Some("fair_price" | "index_price") => path.get(contract + 3).copied(),
                    Some(symbol) => Some(symbol),
                    None => None,
                },
                Some("deals" | "depth_commits") => path.get(contract + 2).copied(),
                _ => None,
            }),
        v1::ExiVenue::Kraken => {
            if path.windows(2).any(|segments| segments == ["charts", "v1"]) {
                path.iter()
                    .position(|segment| *segment == "charts")
                    .and_then(|charts| path.get(charts + 3).copied())
            } else {
                path.iter()
                    .position(|segment| *segment == "market")
                    .and_then(|market| path.get(market + 1).copied())
            }
        }
        v1::ExiVenue::Coinbase => path
            .iter()
            .position(|segment| *segment == "products")
            .and_then(|products| path.get(products + 1).copied()),
        _ => None,
    };
    if let Some(symbol) = path_symbol.filter(|symbol| !symbol.is_empty()) {
        symbols.insert(symbol.to_owned());
    }
    if let Some(name) = unknown.into_iter().next() {
        return RequestSymbolInput::Unjudged(format!("unknown selector {name}"));
    }
    match symbols.len() {
        0 if has_index_selector => RequestSymbolInput::OutsideScope("index selector"),
        0 if has_currency_selector => RequestSymbolInput::OutsideScope("currency selector"),
        0 => RequestSymbolInput::OutsideScope("no instrument selector"),
        1 => RequestSymbolInput::Instrument(symbols.into_iter().next().unwrap_or_default()),
        _ => RequestSymbolInput::Unjudged("unknown selector multiple".to_owned()),
    }
}

fn request_market_finding(
    call_market: Option<v1::MarketType>,
    stated_market: Option<v1::MarketType>,
) -> Option<String> {
    if stated_market
        .zip(call_market)
        .is_some_and(|(stated, called)| stated != called)
    {
        return Some(format!(
            "request states {} market for a {} call",
            market_label(stated_market.unwrap_or(v1::MarketType::Unspecified)),
            market_label(call_market.unwrap_or(v1::MarketType::Unspecified))
        ));
    }
    None
}

fn request_symbol_finding(expected_native: &str, symbol: &str) -> Option<String> {
    (expected_native != symbol)
        .then(|| format!("names {symbol}; the retained native symbol is {expected_native}"))
}

fn request_symbol_claim(
    capture: &RestCapture,
    reader: &Reader,
    snapshot: &v1::CatalogSnapshot,
    stated_market: Option<v1::MarketType>,
    input: RequestSymbolInput,
) -> RequestSymbolClaim {
    match input {
        RequestSymbolInput::OutsideScope(reason) => {
            RequestSymbolClaim::OutsideScope(reason.to_owned())
        }
        RequestSymbolInput::Unjudged(reason) => RequestSymbolClaim::NotJudged(reason),
        RequestSymbolInput::Finding(reason) => RequestSymbolClaim::Finding(reason),
        RequestSymbolInput::Instrument(symbol) => {
            let call_market = call_market(reader);
            if let Some(finding) = request_market_finding(call_market, stated_market) {
                return RequestSymbolClaim::Finding(finding);
            }
            if stated_market.is_some_and(|market| market != capture.market)
                || call_market.is_some_and(|market| market != capture.market)
            {
                return RequestSymbolClaim::NotJudged(format!(
                    "request states {} market but the capture retains a {} catalog",
                    market_label(stated_market.or(call_market).unwrap_or(capture.market)),
                    market_label(capture.market)
                ));
            }
            let Some(instrument) = call_instrument(reader) else {
                return RequestSymbolClaim::NotJudged("no instrument in the request".to_owned());
            };
            let Some(record) = snapshot
                .instruments
                .iter()
                .find(|record| record.instrument.as_ref() == Some(instrument))
            else {
                return RequestSymbolClaim::NotJudged(
                    "the call's instrument is absent from the retained catalog".to_owned(),
                );
            };
            let Some(provenance) = record.provenance.as_ref() else {
                return RequestSymbolClaim::NotJudged(
                    "the call's catalog record has no symbol provenance".to_owned(),
                );
            };
            if let Some(finding) = request_symbol_finding(&provenance.native_symbol, &symbol) {
                return RequestSymbolClaim::Finding(finding);
            }
            let normalized_symbol = record
                .instrument
                .as_ref()
                .map(|instrument| instrument.venue_symbol.clone())
                .unwrap_or_default();
            let other_native_symbol = snapshot
                .instruments
                .iter()
                .filter(|other| other.instrument != record.instrument)
                .find_map(|other| {
                    other
                        .provenance
                        .as_ref()
                        .map(|provenance| provenance.native_symbol.clone())
                });
            RequestSymbolClaim::Matched(RequestSymbolControlSubject {
                native_symbol: provenance.native_symbol.clone(),
                normalized_symbol,
                other_native_symbol,
            })
        }
    }
}

fn request_symbol_verdict(
    capture: &RestCapture,
    catalog: &Result<v1::CatalogSnapshot, String>,
    readers: &[Reader],
    verdict: &mut Verdict,
) -> (RequestSymbolCounts, Option<RequestSymbolControls>) {
    let mut counts = RequestSymbolCounts::default();
    let mut control_subject = None;
    for (call, reader) in capture.manifest.calls.iter().zip(readers) {
        for exchange in &call.exchanges {
            let place = format!(
                "{}: venue {} call {} request {} ({})",
                capture.name(),
                venue_label(capture.venue),
                call.index,
                exchange.index,
                exchange.target
            );
            let full_target = format!("http://exi-suite{}", exchange.target);
            let upstream_url = url::Url::parse(&exchange.upstream_url)
                .expect("retained REST upstream URL was validated while reading the capture");
            let input = request_symbol_input(capture.venue, &exchange.target);
            let stated_market = match if matches!(&input, RequestSymbolInput::Instrument(_))
                && call_instrument(reader).is_some()
            {
                url::Url::parse(&full_target)
                    .map_err(|_| {
                        RequestMarketError::Unjudged(
                            "the retained request target is not a URL path".to_owned(),
                        )
                    })
                    .and_then(|url| request_market(capture.venue, &url, &upstream_url))
            } else {
                Ok(None)
            } {
                Ok(market) => market,
                Err(RequestMarketError::Finding(reason)) => {
                    counts.findings += 1;
                    verdict.finding(RestRule::RequestSymbol, format!("{place} {reason}"));
                    continue;
                }
                Err(RequestMarketError::Unjudged(reason)) => {
                    counts.not_judged += 1;
                    *counts.not_judged_reasons.entry(reason.clone()).or_default() += 1;
                    verdict.unjudged(format!("{place}: {reason}"));
                    continue;
                }
            };
            let claim = match catalog {
                Ok(snapshot) => {
                    request_symbol_claim(capture, reader, snapshot, stated_market, input)
                }
                Err(error) => match input {
                    RequestSymbolInput::OutsideScope(reason) => {
                        RequestSymbolClaim::OutsideScope(reason.to_owned())
                    }
                    RequestSymbolInput::Unjudged(reason) => RequestSymbolClaim::NotJudged(reason),
                    RequestSymbolInput::Finding(reason) => RequestSymbolClaim::Finding(reason),
                    RequestSymbolInput::Instrument(symbol) => {
                        RequestSymbolClaim::NotJudged(format!(
                            "names {symbol}, but the retained catalog does not decode: {error}"
                        ))
                    }
                },
            };
            match claim {
                RequestSymbolClaim::Matched(subject) => {
                    counts.matched += 1;
                    verdict.judged(RestRule::RequestSymbol);
                    if control_subject.is_none() {
                        let snapshot = catalog.as_ref().expect("matched request has a catalog");
                        let normalized_caught =
                            (subject.normalized_symbol != subject.native_symbol).then(|| {
                                request_symbol_control_caught(
                                    capture,
                                    reader,
                                    snapshot,
                                    capture.market,
                                    &subject.normalized_symbol,
                                )
                            });
                        let other_instrument_caught =
                            subject.other_native_symbol.as_ref().map(|other| {
                                request_symbol_control_caught(
                                    capture,
                                    reader,
                                    snapshot,
                                    capture.market,
                                    other,
                                )
                            });
                        let other_market_caught = other_market(capture.market).map(|other| {
                            (
                                other,
                                request_symbol_control_caught(
                                    capture,
                                    reader,
                                    snapshot,
                                    other,
                                    &subject.native_symbol,
                                ),
                            )
                        });
                        control_subject = Some(RequestSymbolControls {
                            subject,
                            normalized_caught,
                            other_instrument_caught,
                            other_market_caught,
                        });
                    }
                }
                RequestSymbolClaim::OutsideScope(reason) => {
                    counts.outside_scope += 1;
                    *counts.outside_reasons.entry(reason).or_default() += 1;
                }
                RequestSymbolClaim::NotJudged(reason) => {
                    counts.not_judged += 1;
                    *counts.not_judged_reasons.entry(reason.clone()).or_default() += 1;
                    verdict.unjudged(format!("{place}: {reason}"));
                }
                RequestSymbolClaim::Finding(reason) => {
                    counts.findings += 1;
                    verdict.finding(RestRule::RequestSymbol, format!("{place} {reason}"));
                }
            }
        }
    }
    (counts, control_subject)
}

fn request_symbol_control_caught(
    capture: &RestCapture,
    reader: &Reader,
    snapshot: &v1::CatalogSnapshot,
    stated_market: v1::MarketType,
    planted: &str,
) -> bool {
    matches!(
        request_symbol_claim(
            capture,
            reader,
            snapshot,
            Some(stated_market),
            RequestSymbolInput::Instrument(planted.to_owned()),
        ),
        RequestSymbolClaim::Finding(_)
    )
}

fn other_market(market: v1::MarketType) -> Option<v1::MarketType> {
    match market {
        v1::MarketType::Spot => Some(v1::MarketType::Futures),
        v1::MarketType::Futures => Some(v1::MarketType::Spot),
        v1::MarketType::Unspecified => None,
    }
}

async fn run_async(root: &Path) -> Fallible<(bool, Vec<String>)> {
    let directories = discover(root)?;
    let mut lines = Vec::new();
    if directories.is_empty() {
        lines.push(format!(
            "REST history: no retained REST capture under {}",
            root.join("rest").display()
        ));
        return Ok((false, lines));
    }
    let mut failed = false;
    let mut totals: BTreeMap<RestRule, usize> = BTreeMap::new();
    let mut not_judged = 0_usize;
    let mut cells: BTreeMap<(String, String, &'static str), Cell> = BTreeMap::new();
    let mut subjects: Vec<Option<String>> = vec![None; self::controls().len()];
    let mut provenance_control: Option<String> = None;
    let mut catalog_control: Option<String> = None;
    let mut request_symbol_counts = RequestSymbolCounts::default();
    let mut request_symbol_cells = BTreeSet::new();
    let mut request_symbol_subjects = BTreeMap::new();
    let client = reqwest::Client::builder().no_proxy().build()?;
    for directory in directories {
        let capture = match read(&directory) {
            Ok(capture) => capture,
            Err(error) => {
                let name = format!(
                    "rest/{}",
                    directory
                        .file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default()
                );
                lines.push(format!("{name:<28} ERROR {error}"));
                lines.push(format!(
                    "      [request-symbol] not judged: {name} has no decoded request and catalog manifest"
                ));
                failed = true;
                continue;
            }
        };
        let name = capture.name();
        let (held, problems) = integrity(&capture.manifest, &capture.bodies);
        let retained_requests: usize = capture
            .manifest
            .calls
            .iter()
            .map(|call| call.exchanges.len())
            .sum();
        let venue_name = venue_label(capture.venue).to_owned();
        if !problems.is_empty() {
            lines.push(format!(
                "{name:<28} evidence fails its hashes; calls not judged"
            ));
            for problem in problems {
                lines.push(format!("      [provenance] {name}: {problem}"));
            }
            for call in &capture.manifest.calls {
                for exchange in &call.exchanges {
                    lines.push(format!(
                        "      [request-symbol] not judged: {name} venue {venue_name} call {} request {} because retained catalog integrity failed",
                        call.index,
                        exchange.target
                    ));
                    not_judged += 1;
                }
            }
            failed = true;
            continue;
        }
        let venue = capture.venue;
        let market = capture.market;
        let adapter = exi_venues::venue_registry::venue(venue).ok_or("venue has no adapter")?;
        let bodies: Vec<&[u8]> = capture.catalogs.iter().map(Vec::as_slice).collect();
        let catalog = adapter
            .decode_catalog(market, &bodies, capture.catalog_time.clone())
            .map_err(|error| error.to_string());
        let readers: Vec<Reader> = capture
            .manifest
            .calls
            .iter()
            .map(Reader::from_record)
            .collect::<Result<_, _>>()?;
        if catalog.is_ok() && retained_requests > 0 {
            request_symbol_cells.insert((venue as i32, market as i32));
        }
        let mut request_verdict = Verdict::default();
        let (capture_counts, control_subject) =
            request_symbol_verdict(&capture, &catalog, &readers, &mut request_verdict);
        *totals.entry(RestRule::RequestSymbol).or_default() += capture_counts.matched;
        not_judged += capture_counts.not_judged;
        failed |= !request_verdict.findings.is_empty();
        lines.push(format!(
            "{name:<28} [request-symbol] matched {}  outside scope {}  not judged {}  findings {}  requests {retained_requests}",
            capture_counts.matched,
            capture_counts.outside_scope,
            capture_counts.not_judged,
            capture_counts.findings,
        ));
        for (_, finding) in &request_verdict.findings {
            lines.push(format!("      [request-symbol] {finding}"));
        }
        for (reason, count) in &capture_counts.outside_reasons {
            lines.push(format!(
                "      [request-symbol] outside scope ×{count}: {reason}"
            ));
        }
        for (reason, count) in &capture_counts.not_judged_reasons {
            lines.push(format!(
                "      [request-symbol] not judged ×{count}: {reason}"
            ));
        }
        if let Some(subject) = control_subject {
            request_symbol_subjects
                .entry((venue as i32, market as i32))
                .or_insert(subject);
        }
        request_symbol_counts.absorb(capture_counts);
        if let Some(reason) = &capture.manifest.stale {
            for call in &capture.manifest.calls {
                let reader = Reader::from_record(call)?;
                cells
                    .entry((
                        venue_label(capture.venue).to_owned(),
                        market_label(capture.market).to_owned(),
                        reader.label(),
                    ))
                    .or_default()
                    .reasons
                    .insert(format!("stale capture: {reason}"));
                not_judged += 1;
            }
            lines.push(format!("{name:<28} STALE {reason}; calls not replayed"));
            continue;
        }
        if provenance_control.is_none() {
            // Change one byte of a retained answer, in memory.
            if let Some(file) = capture
                .manifest
                .calls
                .iter()
                .flat_map(|call| &call.exchanges)
                .map(|exchange| &exchange.file)
                .find(|file| !capture.bodies[*file].is_empty())
            {
                let mut changed = capture.bodies.clone();
                if let Some(byte) = changed.get_mut(file).and_then(|body| body.last_mut()) {
                    *byte ^= 1;
                }
                provenance_control = Some(if integrity(&capture.manifest, &changed).1.is_empty() {
                    failed = true;
                    format!("MISSED in {name} {file}")
                } else {
                    format!("caught in {name} {file}")
                });
            }
        }
        let mut verdict = Verdict::default();
        verdict.judged.insert(RestRule::Provenance, held);
        catalog_verdict(&capture, &catalog, &readers, &mut verdict);
        if catalog_control.is_none() {
            if let Ok(snapshot) = &catalog {
                if let Some(instrument) = readers.iter().find_map(call_instrument) {
                    let mut changed = snapshot.clone();
                    changed
                        .instruments
                        .retain(|record| record.instrument.as_ref() != Some(instrument));
                    let mut probe = Verdict::default();
                    catalog_verdict(&capture, &Ok(changed), &readers, &mut probe);
                    catalog_control = Some(
                        if probe.count(RestRule::Catalog) > verdict.count(RestRule::Catalog) {
                            format!("caught in {name}")
                        } else {
                            failed = true;
                            format!("MISSED in {name}")
                        },
                    );
                }
            }
        }
        let Ok(snapshot) = catalog else {
            lines.push(format!(
                "{name:<28} catalog does not decode; calls not judged"
            ));
            failed = true;
            continue;
        };
        let price_reference = reference(&capture);
        let server = Server::start(venue, market).await?;
        for (call, reader) in capture.manifest.calls.iter().zip(&readers) {
            let label = reader.label();
            let cell = cells
                .entry((
                    venue_label(venue).to_owned(),
                    market_label(market).to_owned(),
                    label,
                ))
                .or_default();
            let place = format!("{name} call {} ({label})", call.index);
            let (
                output,
                Served {
                    unanswered,
                    unserved,
                    stale,
                },
                observed,
            ) = serve_call(&server, &client, &capture, call, reader, &snapshot).await?;
            let mut call_verdict = Verdict::default();
            // The retained requests only select the answer to serve.
            if !unanswered.is_empty() || !unserved.is_empty() || !stale.is_empty() {
                let mut parts = Vec::new();
                if !unanswered.is_empty() {
                    parts.push(format!(
                        "the capture holds no answer to {}",
                        unanswered.join(", ")
                    ));
                }
                if !unserved.is_empty() {
                    parts.push(format!("EXI did not ask {}", unserved.join(", ")));
                }
                if !stale.is_empty() {
                    failed = true;
                    parts.push(format!(
                        "stale capture selecting headers differ: {}",
                        stale.join(", ")
                    ));
                }
                let reason = parts.join("; ");
                cell.reasons.insert(reason.clone());
                call_verdict.unjudged(format!("{label}: {reason}"));
                verdict.absorb(call_verdict);
                continue;
            }
            if call.exchanges.is_empty() {
                let detail = refusal(&output).map_or_else(
                    || "answered without a venue read".to_owned(),
                    |(_, detail)| detail,
                );
                cell.reasons.insert(format!("no venue read: {detail}"));
                call_verdict.unjudged(format!("{label}: EXI made no venue read: {detail}"));
                if refusal(&output).is_some() {
                    verdict.absorb(call_verdict);
                    continue;
                }
            }
            let Bounds {
                window,
                span,
                page_size,
            } = windows(reader, observed);
            let tokens = call_tokens(&capture, call);
            let converted = conversions(&capture, reader, &tokens)?;
            let unsigned = if signed_sizes(venue, market) {
                unsigned_keys(&tokens)
            } else {
                BTreeSet::new()
            };
            let context = Context {
                capture: &capture,
                reader,
                call,
                tokens: &tokens,
                converted: &converted,
                window,
                span,
                page_size,
                reference: price_reference,
                unsigned: &unsigned,
                duration_ms: call_duration_ms(reader),
                required_refusal: required_refusal(&capture, reader, call),
                place: place.clone(),
            };
            judge(&output, &context, &mut call_verdict);
            if let Some((_, detail)) = refusal(&output) {
                if context.required_refusal.is_some() && call_verdict.count(RestRule::Outcome) == 0
                {
                    cell.judged_refusals += 1;
                    cell.reasons
                        .insert(format!("refused as the answer requires: {detail}"));
                } else {
                    cell.reasons.insert(format!("refused: {detail}"));
                }
            } else {
                cell.judged_calls += 1;
            }
            cell.claims += call_verdict.judged.values().sum::<usize>();
            cell.findings += call_verdict.findings.len();
            // Controls run on the first real answer that has a subject.
            for (index, control) in self::controls().iter().enumerate() {
                if subjects[index].is_some() {
                    continue;
                }
                let mut changed = output.clone();
                if !(control.apply)(&mut changed) {
                    continue;
                }
                let mut probe = Verdict::default();
                judge(&changed, &context, &mut probe);
                let caught = probe.count(control.rule) > call_verdict.count(control.rule);
                subjects[index] = Some(if caught {
                    format!("caught in {place}")
                } else {
                    failed = true;
                    format!("MISSED in {place}")
                });
            }
            verdict.absorb(call_verdict);
        }
        let judged: usize = verdict.judged.values().sum();
        lines.push(format!(
            "{name:<28} calls {:>3}  exchanges {:>3}  claims {:>6}  findings {:>4}",
            capture.manifest.calls.len(),
            capture
                .manifest
                .calls
                .iter()
                .map(|call| call.exchanges.len())
                .sum::<usize>(),
            judged,
            verdict.findings.len()
        ));
        let mut by_rule: BTreeMap<RestRule, Vec<&str>> = BTreeMap::new();
        for (rule, text) in &verdict.findings {
            by_rule.entry(*rule).or_default().push(text);
        }
        for (rule, texts) in by_rule {
            for text in texts.iter().take(PRINTED_PER_RULE) {
                lines.push(format!("      [{}] {text}", rule.label()));
            }
            if texts.len() > PRINTED_PER_RULE {
                lines.push(format!(
                    "      [{}] … {} more",
                    rule.label(),
                    texts.len() - PRINTED_PER_RULE
                ));
            }
        }
        for (reason, count) in &verdict.unjudged {
            lines.push(format!("      not judged ×{count}: {reason}"));
            not_judged += count;
        }
        for (rule, count) in &verdict.judged {
            *totals.entry(*rule).or_default() += count;
        }
        failed |= !verdict.findings.is_empty();
    }

    lines.push(String::new());
    lines.push(format!(
        "REST request-symbol corpus: matched {}  outside scope {}  not judged {}  findings {}",
        request_symbol_counts.matched,
        request_symbol_counts.outside_scope,
        request_symbol_counts.not_judged,
        request_symbol_counts.findings,
    ));
    for (reason, count) in &request_symbol_counts.outside_reasons {
        lines.push(format!("  outside scope {count:>3}: {reason}"));
    }
    for (reason, count) in &request_symbol_counts.not_judged_reasons {
        lines.push(format!("  not judged   {count:>3}: {reason}"));
    }

    lines.push(String::new());
    lines.push("REST claims judged per rule:".to_owned());
    for rule in RestRule::ALL {
        lines.push(format!(
            "  {:<12}{:>10}",
            rule.label(),
            totals.get(&rule).copied().unwrap_or(0)
        ));
    }
    lines.push(format!("  not judged {not_judged:>10}"));

    lines.push(String::new());
    lines.push(
        "REST self-check: each applicable rule must report its defect in retained evidence"
            .to_owned(),
    );
    {
        let mut report = |rule: RestRule, name: &str, status: Option<String>| {
            lines.push(format!(
                "  {:<16} {:<50}{}",
                rule.label(),
                name,
                status.unwrap_or_else(|| "no subject in any capture: not judged".to_owned())
            ));
        };
        for ((rule, name), status) in REPORTED_CONTROLS
            .iter()
            .zip([provenance_control, catalog_control])
        {
            report(*rule, name, status);
        }
        for (control, status) in self::controls().into_iter().zip(subjects) {
            report(control.rule, control.name, status);
        }
    }

    lines.push("  request-symbol controls by venue and market:".to_owned());
    for &(venue_value, market_value) in &request_symbol_cells {
        let venue = v1::ExiVenue::try_from(venue_value)?;
        let market = v1::MarketType::try_from(market_value)?;
        let label = format!("{} {}", venue_label(venue), market_label(market));
        let Some(controls) = request_symbol_subjects.get(&(venue_value, market_value)) else {
            failed = true;
            lines.push(format!(
                "    {label:<18} FAILED: no matched retained instrument request; no control can run"
            ));
            continue;
        };
        let subject = &controls.subject;
        let mut ran = 0_usize;
        if subject.normalized_symbol == subject.native_symbol {
            lines.push(format!(
                "    {label:<18} normalized unavailable: both forms are {}",
                subject.native_symbol
            ));
        } else {
            ran += 1;
            let caught = controls.normalized_caught.unwrap_or(false);
            failed |= !caught;
            lines.push(format!(
                "    {label:<18} normalized {}: {}",
                if caught { "caught" } else { "MISSED" },
                subject.normalized_symbol
            ));
        }
        if let Some(other) = &subject.other_native_symbol {
            ran += 1;
            let caught = controls.other_instrument_caught.unwrap_or(false);
            failed |= !caught;
            lines.push(format!(
                "    {label:<18} other instrument {}: {other}",
                if caught { "caught" } else { "MISSED" }
            ));
        } else {
            lines.push(format!(
                "    {label:<18} other instrument unavailable: the catalog has one instrument"
            ));
        }
        if let Some((other, caught)) = controls
            .other_market_caught
            .filter(|(other, _)| request_symbol_cells.contains(&(venue_value, *other as i32)))
        {
            ran += 1;
            failed |= !caught;
            lines.push(format!(
                "    {label:<18} other market {}: {}",
                if caught { "caught" } else { "MISSED" },
                market_label(other)
            ));
        } else {
            lines.push(format!(
                "    {label:<18} other market unavailable: no retained catalog"
            ));
        }
        if ran == 0 {
            failed = true;
            lines.push(format!(
                "    {label:<18} FAILED: no request-symbol control can run"
            ));
        }
    }

    lines.push(String::new());
    lines.push("REST coverage: every reader by venue and market".to_owned());
    for declaration in exi_venues::venue_registry::declarations() {
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            let (venue, market) = (
                venue_label(declaration.venue).to_owned(),
                market_label(market).to_owned(),
            );
            let mut absent = Vec::new();
            for reader in rest_format::READERS {
                let Some(cell) = cells.get(&(venue.clone(), market.clone(), reader)) else {
                    absent.push(reader);
                    continue;
                };
                let reasons = cell.reasons.iter().cloned().collect::<Vec<_>>().join("; ");
                let status = if cell.judged_calls > 0 {
                    format!(
                        "judged: {} calls, {} claims, {} findings{}",
                        cell.judged_calls,
                        cell.claims,
                        cell.findings,
                        if reasons.is_empty() {
                            String::new()
                        } else {
                            format!("; also {reasons}")
                        }
                    )
                } else if cell.findings > 0 {
                    format!("FINDINGS: {}; {reasons}", cell.findings)
                } else if cell.judged_refusals > 0 {
                    format!("judged: {reasons}")
                } else {
                    format!("not judged: {reasons}")
                };
                lines.push(format!("  {venue:<9}{market:<8}{reader:<22}{status}"));
            }
            if !absent.is_empty() {
                lines.push(format!(
                    "  {venue:<9}{market:<8}no capture: {}",
                    absent.join(" ")
                ));
            }
        }
    }
    Ok((failed, lines))
}

/// Run the REST pass. Returns whether it found anything.
pub fn run(root: &Path) -> Fallible<bool> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let (failed, lines) = runtime.block_on(run_async(root))?;
    for line in lines {
        println!("{line}");
    }
    Ok(failed)
}
