//! The decode tier's rules. Each one judges a decoded event against something
//! EXI did not produce: the capture's bytes, its manifest and clock, the venue's
//! documentation, the contract, or the governance page. No rule compares
//! against a stored output.

use crate::decimal::Decimal;
use crate::evidence::{Corpus, CorpusKind};
use crate::facts::{self, QuantityKind};
use crate::replay::{Pass, PassKind, Replay};
use exi_contract::{public_matrix, v1, ValidateContract};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

/// A day either side of the capture: wide enough for snapshots, candles and
/// the next funding time, narrow enough that a time read in the wrong unit
/// (a factor of a thousand) always falls outside.
const WINDOW_MARGIN_MS: i64 = 86_400_000;

/// The ruled five-percent per-period funding magnitude bound.
const FUNDING_RATE_BOUND: Decimal = Decimal {
    unscaled: 5,
    scale: 2,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rule {
    Provenance,
    Catalog,
    Decode,
    Coverage,
    Family,
    Symbol,
    Value,
    Identity,
    Chain,
    Time,
    Parameters,
    Magnitude,
    Book,
    Contract,
}

impl Rule {
    pub const ALL: [Rule; 14] = [
        Rule::Provenance,
        Rule::Catalog,
        Rule::Decode,
        Rule::Coverage,
        Rule::Family,
        Rule::Symbol,
        Rule::Value,
        Rule::Identity,
        Rule::Chain,
        Rule::Time,
        Rule::Parameters,
        Rule::Magnitude,
        Rule::Book,
        Rule::Contract,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Rule::Provenance => "provenance",
            Rule::Catalog => "catalog",
            Rule::Decode => "decode",
            Rule::Coverage => "coverage",
            Rule::Family => "family",
            Rule::Symbol => "symbol",
            Rule::Value => "value",
            Rule::Identity => "identity",
            Rule::Chain => "chain",
            Rule::Time => "time",
            Rule::Parameters => "parameters",
            Rule::Magnitude => "magnitude",
            Rule::Book => "book",
            Rule::Contract => "contract",
        }
    }
}

pub struct Finding {
    pub rule: Rule,
    pub text: String,
}

#[derive(Default)]
pub struct Judgement {
    pub findings: Vec<Finding>,
    /// Claims that could not be judged, counted by reason.
    pub unjudged: BTreeMap<String, usize>,
    /// How many claims each rule judged.
    pub judged: BTreeMap<Rule, usize>,
    pub events: usize,
    pub family_events: BTreeMap<i32, usize>,
}

impl Judgement {
    fn finding(&mut self, rule: Rule, text: String) {
        self.findings.push(Finding { rule, text });
    }

    fn unjudged(&mut self, reason: impl Into<String>) {
        *self.unjudged.entry(reason.into()).or_default() += 1;
    }

    fn judged(&mut self, rule: Rule) {
        *self.judged.entry(rule).or_default() += 1;
    }

    pub fn count(&self, rule: Rule) -> usize {
        self.findings
            .iter()
            .filter(|finding| finding.rule == rule)
            .count()
    }
}

/// What a scope has stated so far: values carry within one connection epoch,
/// never across one.
#[derive(Default)]
struct Pool {
    decimal_keys: BTreeSet<(i128, u32)>,
    quantities: BTreeMap<(String, QuantityKind), BTreeSet<(i128, u32)>>,
    unjudged_quantities: BTreeSet<(String, QuantityKind)>,
}

#[derive(Default)]
struct TopicCount {
    frames: usize,
    required_frames: usize,
    published: usize,
}

pub fn family_label(family: v1::EventFamily) -> String {
    family
        .as_str_name()
        .trim_start_matches("EVENT_FAMILY_")
        .to_ascii_lowercase()
}

/// Depth snapshots and deltas of one instrument are one sequence chain.
fn chain_group(family: v1::EventFamily) -> String {
    match family {
        v1::EventFamily::DepthSnapshot | v1::EventFamily::DepthDelta => "book".to_owned(),
        other => family_label(other),
    }
}

/// A symbol with separators and case removed, which is all a venue may vary.
pub(crate) fn fold_symbol(symbol: &str) -> String {
    symbol
        .chars()
        .filter(|character| !matches!(character, '_' | '-' | '/'))
        .flat_map(char::to_lowercase)
        .collect()
}

fn payload(event: &v1::NormalizedMarketEvent) -> Option<&v1::normalized_event_payload::Payload> {
    event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
}

fn payload_family(event: &v1::NormalizedMarketEvent) -> Option<v1::EventFamily> {
    use v1::normalized_event_payload::Payload as P;
    Some(match payload(event)? {
        P::Trade(_) => v1::EventFamily::Trade,
        P::Bbo(_) => v1::EventFamily::Bbo,
        P::DepthDelta(_) => v1::EventFamily::DepthDelta,
        P::DepthSnapshot(_) => v1::EventFamily::DepthSnapshot,
        P::MarkPrice(_) => v1::EventFamily::MarkPrice,
        P::IndexPrice(_) => v1::EventFamily::IndexPrice,
        P::FundingRate(_) => v1::EventFamily::FundingRate,
        P::OpenInterest(_) => v1::EventFamily::OpenInterest,
        P::Liquidation(_) => v1::EventFamily::Liquidation,
        P::TakerVolume(_) => v1::EventFamily::TakerVolume,
        P::LongShortRatio(_) => v1::EventFamily::LongShortRatio,
        P::TickerStats(_) => v1::EventFamily::TickerStats,
        P::OiHistory(_) => v1::EventFamily::OiHistory,
        P::TopTraderRatio(_) => v1::EventFamily::TopTraderRatio,
        P::Kline(_) => v1::EventFamily::Kline,
    })
}

fn decimal(value: &Option<v1::ExactDecimal>) -> Option<Decimal> {
    value.as_ref().and_then(Decimal::from_contract)
}

fn push<'a>(
    out: &mut Vec<(&'static str, &'a v1::ExactDecimal)>,
    field: &'static str,
    value: &'a Option<v1::ExactDecimal>,
) {
    if let Some(value) = value {
        out.push((field, value));
    }
}

/// Every exact value an event reports, with its field name.
pub fn reported_values(
    event: &v1::NormalizedMarketEvent,
) -> Vec<(&'static str, &v1::ExactDecimal)> {
    use v1::normalized_event_payload::Payload as P;
    let mut out = Vec::new();
    let out_ref = &mut out;
    match payload(event) {
        Some(P::Trade(trade)) => {
            push(out_ref, "trade.price", &trade.price);
            push(out_ref, "trade.quantity", &trade.quantity);
        }
        Some(P::Bbo(bbo)) => {
            push(out_ref, "bbo.bid_price", &bbo.bid_price);
            push(out_ref, "bbo.bid_quantity", &bbo.bid_quantity);
            push(out_ref, "bbo.ask_price", &bbo.ask_price);
            push(out_ref, "bbo.ask_quantity", &bbo.ask_quantity);
        }
        Some(P::DepthDelta(v1::DepthDeltaPayload {
            bid_levels,
            ask_levels,
        }))
        | Some(P::DepthSnapshot(v1::DepthSnapshotPayload {
            bid_levels,
            ask_levels,
        })) => {
            for level in bid_levels.iter().chain(ask_levels) {
                push(out_ref, "level.price", &level.price);
                push(out_ref, "level.quantity", &level.quantity);
            }
        }
        Some(P::MarkPrice(mark)) => {
            push(out_ref, "mark.mark_price", &mark.mark_price);
            push(out_ref, "mark.index_price", &mark.index_price);
            push(out_ref, "mark.funding_rate", &mark.funding_rate);
        }
        Some(P::IndexPrice(index)) => push(out_ref, "index.index_price", &index.index_price),
        Some(P::FundingRate(rate)) => {
            push(out_ref, "funding.rate", &rate.rate);
            push(out_ref, "funding.predicted_rate", &rate.predicted_rate);
        }
        Some(P::OpenInterest(interest)) => {
            push(out_ref, "interest.open_interest", &interest.open_interest);
            push(
                out_ref,
                "interest.open_interest_quote",
                &interest.open_interest_quote,
            );
            push(
                out_ref,
                "interest.open_interest_usd",
                &interest.open_interest_usd,
            );
        }
        Some(P::Liquidation(liquidation)) => {
            push(out_ref, "liquidation.price", &liquidation.price);
            push(out_ref, "liquidation.quantity", &liquidation.quantity);
        }
        Some(P::TakerVolume(volume)) => {
            push(out_ref, "taker.buy_volume", &volume.buy_volume);
            push(out_ref, "taker.sell_volume", &volume.sell_volume);
        }
        Some(P::LongShortRatio(ratio)) => {
            push(out_ref, "longshort.ratio", &ratio.ratio);
            push(
                out_ref,
                "longshort.long_account_percentage",
                &ratio.long_account_percentage,
            );
            push(
                out_ref,
                "longshort.short_account_percentage",
                &ratio.short_account_percentage,
            );
        }
        Some(P::TickerStats(stats)) => {
            push(out_ref, "stats.last_price", &stats.last_price);
            push(
                out_ref,
                "stats.price_change_percentage",
                &stats.price_change_percentage,
            );
            push(out_ref, "stats.high_24h", &stats.high_24h);
            push(out_ref, "stats.low_24h", &stats.low_24h);
            push(out_ref, "stats.volume_24h", &stats.volume_24h);
            push(out_ref, "stats.quote_volume_24h", &stats.quote_volume_24h);
        }
        Some(P::OiHistory(history)) => {
            push(out_ref, "oihistory.open_interest", &history.open_interest);
            push(
                out_ref,
                "oihistory.open_interest_quote",
                &history.open_interest_quote,
            );
            push(
                out_ref,
                "oihistory.open_interest_usd",
                &history.open_interest_usd,
            );
        }
        Some(P::TopTraderRatio(ratio)) => {
            push(out_ref, "toptrader.ratio", &ratio.ratio);
            push(
                out_ref,
                "toptrader.long_account_percentage",
                &ratio.long_account_percentage,
            );
            push(
                out_ref,
                "toptrader.short_account_percentage",
                &ratio.short_account_percentage,
            );
        }
        Some(P::Kline(kline)) => {
            push(out_ref, "kline.open", &kline.open);
            push(out_ref, "kline.high", &kline.high);
            push(out_ref, "kline.low", &kline.low);
            push(out_ref, "kline.close", &kline.close);
            push(out_ref, "kline.volume", &kline.volume);
            push(out_ref, "kline.quote_volume", &kline.quote_volume);
        }
        None => {}
    }
    out
}

/// The price-kind fields: one instrument's prices, which agree in magnitude.
/// Depth levels are left out: a full book may hold far-away orders.
fn price_fields(field: &str) -> bool {
    matches!(
        field,
        "trade.price"
            | "bbo.bid_price"
            | "bbo.ask_price"
            | "mark.mark_price"
            | "mark.index_price"
            | "index.index_price"
            | "liquidation.price"
            | "stats.last_price"
            | "stats.high_24h"
            | "stats.low_24h"
            | "kline.open"
            | "kline.high"
            | "kline.low"
            | "kline.close"
    )
}

fn rate_fields(field: &str) -> bool {
    matches!(
        field,
        "mark.funding_rate" | "funding.rate" | "funding.predicted_rate"
    )
}

/// Every time an event reports, with its field name.
fn reported_times(event: &v1::NormalizedMarketEvent) -> Vec<(&'static str, &v1::Timestamp)> {
    use v1::normalized_event_payload::Payload as P;
    let mut out: Vec<(&'static str, &v1::Timestamp)> = event
        .source_timestamps
        .iter()
        .map(|timestamp| ("source_timestamps", timestamp))
        .collect();
    match payload(event) {
        Some(P::Kline(kline)) => {
            if let Some(open) = &kline.open_time {
                out.push(("kline.open_time", open));
            }
            if let Some(close) = &kline.close_time {
                out.push(("kline.close_time", close));
            }
        }
        Some(P::MarkPrice(mark)) => {
            if let Some(next) = &mark.next_funding_time {
                out.push(("mark.next_funding_time", next));
            }
        }
        Some(P::FundingRate(rate)) => {
            if let Some(time) = &rate.funding_time {
                out.push(("funding.funding_time", time));
            }
        }
        _ => {}
    }
    out
}

fn nanos(timestamp: &v1::Timestamp) -> Option<i128> {
    let factor: i128 = match timestamp.unit() {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => return None,
    };
    i128::from(timestamp.epoch_value).checked_mul(factor)
}

fn median(values: &[Decimal]) -> Option<Decimal> {
    let scale = values.iter().map(|value| value.scale).max()?;
    let mut aligned: Vec<(i128, Decimal)> = values
        .iter()
        .map(|value| value.aligned(scale).map(|aligned| (aligned, *value)))
        .collect::<Option<_>>()?;
    aligned.sort_unstable_by_key(|(value, _)| *value);
    aligned
        .get(aligned.len().checked_sub(1)? / 2)
        .map(|(_, value)| *value)
}

/// Price references come only from captured trades and raw catalog identities.
/// A decoded event or catalog can never move its own reference.
fn captured_price_medians(replay: &Replay) -> BTreeMap<String, Decimal> {
    let mut prices: BTreeMap<String, Option<Vec<Decimal>>> = BTreeMap::new();
    for view in &replay.views {
        for price in &view.facts.trade_prices {
            let native = fold_symbol(&price.native_symbol);
            let symbol = replay
                .factors
                .iter()
                .find(|factor| fold_symbol(&factor.native_symbol) == native)
                .map_or(native.clone(), |factor| {
                    fold_symbol(&factor.canonical_symbol)
                });
            let values = prices.entry(symbol).or_insert_with(|| Some(Vec::new()));
            match Decimal::parse(&price.lexeme).filter(|value| value.unscaled > 0) {
                Some(value) => {
                    if let Some(values) = values {
                        values.push(value);
                    }
                }
                None => *values = None,
            }
        }
    }
    prices
        .into_iter()
        .filter_map(|(symbol, values)| {
            values.and_then(|values| median(&values).map(|value| (symbol, value)))
        })
        .collect()
}

/// Book rules the venue's own payloads show. They catch the misassignments a
/// value comparison cannot: a swapped side or a swapped candle extreme.
fn book_rules(event: &v1::NormalizedMarketEvent) -> Vec<String> {
    use v1::normalized_event_payload::Payload as P;
    let mut violations = Vec::new();
    match payload(event) {
        Some(P::Bbo(bbo)) => {
            if let (Some(bid), Some(ask)) = (decimal(&bbo.bid_price), decimal(&bbo.ask_price)) {
                if bid.unscaled >= 0
                    && ask.unscaled >= 0
                    && bid.compare(&ask) != Some(Ordering::Less)
                {
                    violations.push("a BBO's best bid is not below its best ask".to_owned());
                }
            }
        }
        Some(P::Kline(kline)) => {
            let low = decimal(&kline.low);
            let high = decimal(&kline.high);
            for (name, value) in [
                ("open", decimal(&kline.open)),
                ("close", decimal(&kline.close)),
            ] {
                if let (Some(low), Some(high), Some(value)) = (low, high, value) {
                    if value.compare(&low) == Some(Ordering::Less)
                        || value.compare(&high) == Some(Ordering::Greater)
                    {
                        violations.push(format!(
                            "a candle's {name} does not lie between its low and its high"
                        ));
                    }
                }
            }
        }
        Some(P::DepthSnapshot(depth)) => {
            let best = |levels: &[v1::DepthLevel], highest: bool| {
                levels
                    .iter()
                    .filter_map(|level| decimal(&level.price))
                    .reduce(|best, price| {
                        let replace = match price.compare(&best) {
                            Some(Ordering::Greater) => highest,
                            Some(Ordering::Less) => !highest,
                            _ => false,
                        };
                        if replace {
                            price
                        } else {
                            best
                        }
                    })
            };
            if let (Some(bid), Some(ask)) = (
                best(&depth.bid_levels, true),
                best(&depth.ask_levels, false),
            ) {
                if bid.compare(&ask) != Some(Ordering::Less) {
                    violations
                        .push("a depth snapshot's best bid is not below its best ask".to_owned());
                }
            }
        }
        _ => {}
    }
    violations
}

/// The event as EXI's market hub would stamp it, so the contract's validation
/// can read it.
fn identified(event: &v1::NormalizedMarketEvent, feed_sequence: u64) -> v1::NormalizedMarketEvent {
    let mut stamped = event.clone();
    stamped.identity = Some(v1::EventIdentity {
        producer: Some(v1::ProducerIdentity {
            instance_id: "exi-suite".to_owned(),
        }),
        feed_sequence,
    });
    stamped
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

/// Judge one pass of one capture.
pub fn judge(corpus: &Corpus, replay: &Replay, pass: &Pass) -> Judgement {
    let mut out = Judgement::default();
    let venue_facts = facts::for_venue(corpus.venue);
    let window = (
        i128::from(corpus.start_ms.saturating_sub(WINDOW_MARGIN_MS)) * 1_000_000,
        i128::from(corpus.end_ms.saturating_add(WINDOW_MARGIN_MS)) * 1_000_000,
    );

    let medians = captured_price_medians(replay);

    let mut pools: BTreeMap<(u64, u64), Pool> = BTreeMap::new();
    let mut chains: BTreeMap<((u64, u64), String, String), u64> = BTreeMap::new();
    let mut history: BTreeMap<((u64, u64), String), BTreeSet<String>> = BTreeMap::new();
    let mut topics: BTreeMap<String, TopicCount> = BTreeMap::new();
    let mut published: BTreeSet<((u64, u64), String)> = BTreeSet::new();
    let mut payload_families: BTreeMap<i32, usize> = BTreeMap::new();
    let mut unavailable_families = BTreeSet::new();
    let mut feed_sequence = 0_u64;

    for decoded in &pass.frames {
        let view = &replay.views[decoded.frame];
        let place = format!("frame {} ({})", decoded.frame, pass.kind.label());
        if let Some(topic) = &view.facts.topic {
            topics.entry(topic.clone()).or_default().frames += 1;
        }
        if let Some(unavailable) = view.input_unavailable {
            unavailable_families.extend(view.facts.families.iter().map(|family| *family as i32));
            out.unjudged(format!(
                "decode, publication and values: {}",
                unavailable.detail()
            ));
            continue;
        }
        let events = match &decoded.result {
            Ok(events) => events,
            Err(error) => {
                out.finding(Rule::Decode, format!("{place} failed to decode: {error}"));
                continue;
            }
        };
        out.judged(Rule::Decode);
        out.events += events.len();
        if view.facts.must_not_publish {
            if !events.is_empty() {
                out.finding(
                    Rule::Coverage,
                    format!("{place} publishes an event for an input the operator ruled skipped"),
                );
            }
            out.judged(Rule::Coverage);
            out.unjudged("economic meaning of skipped trade classification X=NA");
            continue;
        }
        let pool = pools.entry(decoded.scope).or_default();
        pool.decimal_keys
            .extend(view.tokens.decimal_keys.iter().copied());
        derive_quantities(pool, view, replay, &mut out);
        for family in &view.facts.families {
            *payload_families.entry(*family as i32).or_default() += 1;
        }
        if view.facts.history {
            for family in &view.facts.families {
                history
                    .entry((decoded.scope, chain_group(*family)))
                    .or_default()
                    .extend(view.tokens.identities.iter().cloned());
            }
        }
        match &view.facts.topic {
            Some(topic) => {
                let count = topics.entry(topic.clone()).or_default();
                if !view.facts.history && !view.facts.no_publishable_facts {
                    count.required_frames += 1;
                }
                count.published += events.len();
                let scope = (decoded.scope, topic.clone());
                if events.is_empty() {
                    if !view.facts.history
                        && !view.facts.no_publishable_facts
                        && published.contains(&scope)
                    {
                        out.finding(
                            Rule::Coverage,
                            format!(
                                "{place} names {topic} and publishes nothing, after that topic published in this epoch"
                            ),
                        );
                    }
                } else {
                    published.insert(scope);
                }
                out.judged(Rule::Coverage);
            }
            None if view.json => out.unjudged("a frame whose envelope names no topic"),
            None => {}
        }

        for event in events {
            feed_sequence += 1;
            let pool = pools.entry(decoded.scope).or_default();
            judge_event(
                event,
                &EventContext {
                    corpus,
                    replay,
                    view,
                    receive: &decoded.receive,
                    scope: decoded.scope,
                    place: &place,
                    medians: &medians,
                    window,
                    feed_sequence,
                    venue_facts,
                },
                pool,
                &mut chains,
                &history,
                &mut out,
            );
        }
    }

    for (topic, count) in &topics {
        if count.published == 0 && count.required_frames > 0 {
            out.finding(
                Rule::Coverage,
                format!(
                    "topic {topic} is carried by the capture ({} frames) and publishes no event",
                    count.frames
                ),
            );
        }
    }
    if matches!(corpus.kind, CorpusKind::Versioned | CorpusKind::VersionedV2) {
        for feed in &replay.demand {
            let payloads = payload_families.get(&feed.family).copied().unwrap_or(0);
            let events = out.family_events.get(&feed.family).copied().unwrap_or(0);
            if payloads == 0 {
                let reason = if unavailable_families.contains(&feed.family) {
                    "source decoding requires a raw contract catalog the capture did not retain"
                } else {
                    "no source payload in the capture"
                };
                out.unjudged(format!("{}: {reason}", family_label(feed.family())));
            } else if events == 0 {
                out.finding(
                    Rule::Coverage,
                    format!(
                        "{}: {payloads} source payloads publish no event under the recorded demand",
                        family_label(feed.family())
                    ),
                );
            }
        }
    }
    if pass.kind == PassKind::Recorded {
        corpus_rules(corpus, replay, &topics, pass.frames.len(), &mut out);
    }
    out
}

struct EventContext<'a> {
    corpus: &'a Corpus,
    replay: &'a Replay,
    view: &'a crate::replay::FrameView,
    receive: &'a v1::Timestamp,
    scope: (u64, u64),
    place: &'a str,
    medians: &'a BTreeMap<String, Decimal>,
    window: (i128, i128),
    feed_sequence: u64,
    venue_facts: Option<&'static dyn facts::VenueFacts>,
}

fn symbol_of(event: &v1::NormalizedMarketEvent) -> String {
    event
        .feed_key
        .as_ref()
        .and_then(|key| key.instrument.as_ref())
        .map(|instrument| instrument.venue_symbol.clone())
        .unwrap_or_default()
}

fn judge_event(
    event: &v1::NormalizedMarketEvent,
    context: &EventContext<'_>,
    pool: &mut Pool,
    chains: &mut BTreeMap<((u64, u64), String, String), u64>,
    history: &BTreeMap<((u64, u64), String), BTreeSet<String>>,
    out: &mut Judgement,
) {
    let place = context.place;
    let corpus = context.corpus;
    let view = context.view;
    let declared = event
        .feed_key
        .as_ref()
        .map(|key| key.family())
        .unwrap_or(v1::EventFamily::Unspecified);
    let family = family_label(declared);
    *out.family_events.entry(declared as i32).or_default() += 1;
    let symbol = symbol_of(event);

    // Family: declared by the public matrix, and the payload is that family's.
    if !public_matrix::is_supported(corpus.venue, corpus.market, declared) {
        out.finding(
            Rule::Family,
            format!("{place}: family {family} is not declared for this venue and market"),
        );
    }
    if let Some(carried) = payload_family(event) {
        if carried != declared {
            out.finding(
                Rule::Family,
                format!(
                    "{place}: family {family} carries a {} payload",
                    family_label(carried)
                ),
            );
        }
    }
    out.judged(Rule::Family);

    // Symbol: the venue states it, up to separators and case.
    if !symbol.is_empty() {
        let folded = fold_symbol(&symbol);
        let stated = corpus
            .symbols
            .iter()
            .any(|known| fold_symbol(known) == folded)
            || view
                .tokens
                .strings
                .iter()
                .any(|token| fold_symbol(token) == folded);
        if stated {
            out.judged(Rule::Symbol);
        } else {
            out.finding(
                Rule::Symbol,
                format!("{place}: symbol {symbol} is not stated by the frame or the capture"),
            );
        }
    }

    // Identity: ids, sides and sequence bounds are copied from the frame.
    if view.json {
        for (label, value) in [
            ("source_sequence_first", event.source_sequence_first),
            ("source_sequence_last", event.source_sequence_last),
        ] {
            if let Some(value) = value {
                if view.tokens.identities.contains(&value.to_string()) {
                    out.judged(Rule::Identity);
                } else {
                    out.finding(
                        Rule::Identity,
                        format!("{place}: {label} {value} is not stated by the frame"),
                    );
                }
            }
        }
        if let Some(v1::normalized_event_payload::Payload::Trade(trade)) = payload(event) {
            if let Some(id) = trade.trade_id.as_deref().filter(|id| !id.is_empty()) {
                if view.tokens.identities.contains(id) {
                    out.judged(Rule::Identity);
                } else {
                    out.finding(
                        Rule::Identity,
                        format!("{place}: trade id {id} is not stated by the frame"),
                    );
                }
            }
            let stated = &view.facts.trade_sides;
            let reported = trade.side();
            if !stated.is_empty() && reported != v1::MarketSide::Unspecified {
                if stated.contains(&reported) {
                    out.judged(Rule::Identity);
                } else {
                    out.finding(
                        Rule::Identity,
                        format!(
                            "{place}: trade side {reported:?} is not one the frame states ({stated:?})"
                        ),
                    );
                }
            }
        }
    }

    // Chain: a predecessor is the frame's own statement, or the sequence the
    // same feed's previous event ended at in this epoch, or one a history frame
    // of this epoch stated. Older than the feed's first event, it is not judged.
    let group = chain_group(declared);
    let chain_key = (context.scope, symbol.clone(), group.clone());
    if let Some(previous) = event.source_sequence_previous {
        if !view.json {
            out.unjudged("a predecessor reported by a frame that is not JSON");
        } else if view.tokens.identities.contains(&previous.to_string())
            || chains.get(&chain_key) == Some(&previous)
            || history
                .get(&(context.scope, group.clone()))
                .is_some_and(|stated| stated.contains(&previous.to_string()))
        {
            out.judged(Rule::Chain);
        } else if let Some(last) = chains.get(&chain_key) {
            out.finding(
                Rule::Chain,
                format!(
                    "{place}: {family} reports predecessor {previous}, but the feed's previous event in this epoch ended at {last}"
                ),
            );
        } else {
            out.unjudged("a predecessor older than its feed's first event in the epoch");
        }
    }
    if let Some(last) = event.source_sequence_last {
        chains.insert(chain_key, last);
    }

    // Values: each is stated in this epoch, or is a contract count the venue
    // documents, converted by the factor a retained catalog states.
    if view.json {
        for (field, value) in reported_values(event) {
            if context
                .venue_facts
                .is_some_and(|facts| facts.unestablished_value(corpus.market, field))
            {
                out.unjudged(format!(
                    "{family} {field}: native units or wire conversion have no independent witness"
                ));
                continue;
            }
            let Some(value) = Decimal::from_contract(value) else {
                out.finding(
                    Rule::Value,
                    format!("{place}: {family} {field} cannot be read exactly"),
                );
                continue;
            };
            let scaled = context
                .venue_facts
                .and_then(|facts| facts.scaled_quantity(corpus.market, field));
            match scaled {
                Some(kind) => {
                    let key = (symbol.clone(), kind);
                    match pool.quantities.get(&key) {
                        Some(values) if !pool.unjudged_quantities.contains(&key) => {
                            if values.contains(&value.key()) {
                                out.judged(Rule::Value);
                            } else {
                                out.finding(
                                    Rule::Value,
                                    format!(
                                        "{place}: {family} {field} reports {}, which no stated contract count converts to",
                                        value.render()
                                    ),
                                );
                            }
                        }
                        _ => out.unjudged(format!(
                            "{family} {field}: a contract count with no catalog factor to convert it"
                        )),
                    }
                }
                None => {
                    if pool.decimal_keys.contains(&value.key()) {
                        out.judged(Rule::Value);
                    } else {
                        out.finding(
                            Rule::Value,
                            format!(
                                "{place}: {family} {field} reports {}, which the capture does not state",
                                value.render()
                            ),
                        );
                    }
                }
            }
        }
    } else {
        out.unjudged("values of a frame that is not JSON");
    }

    // Time: EXI copies the receive time it was given; a venue time is one the
    // frame states, and every time lies within a day of the capture.
    if event.receive_timestamp.as_ref() == Some(context.receive) {
        out.judged(Rule::Time);
    } else {
        out.finding(
            Rule::Time,
            format!("{place}: {family} carries a receive time the frame was not given"),
        );
    }
    for (field, timestamp) in reported_times(event) {
        let Some(instant) = nanos(timestamp) else {
            out.finding(Rule::Time, format!("{place}: {family} {field} has no unit"));
            continue;
        };
        if instant < context.window.0 || instant > context.window.1 {
            out.finding(
                Rule::Time,
                format!(
                    "{place}: {family} {field} reports {}, outside a day of the capture window",
                    instant_label(instant)
                ),
            );
            continue;
        }
        match timestamp.kind() {
            v1::TimestampKind::SourceEvent | v1::TimestampKind::SourceTransaction => {
                if !view.json {
                    out.unjudged("a venue time reported by a frame that is not JSON");
                } else if view.tokens.instants_ns.contains(&instant) {
                    out.judged(Rule::Time);
                } else {
                    out.finding(
                        Rule::Time,
                        format!(
                            "{place}: {family} {field} reports {} as a venue time the frame does not state",
                            instant_label(instant)
                        ),
                    );
                }
            }
            _ => out.judged(Rule::Time),
        }
    }

    // Parameters: an event of a demanded feed carries the demanded interval
    // and depth. Only a capture that recorded its demand can be judged.
    match &corpus.recorded_demand {
        Some(_) => {
            let parameters = event
                .feed_key
                .as_ref()
                .and_then(|key| key.parameters.clone());
            let demanded: Vec<_> = context
                .replay
                .demand
                .iter()
                .filter(|feed| {
                    feed.family == declared as i32
                        && feed
                            .instrument
                            .as_ref()
                            .is_some_and(|instrument| instrument.venue_symbol == symbol)
                })
                .collect();
            if demanded.is_empty() {
                out.unjudged("an event of a feed the capture did not demand");
            } else if demanded.iter().any(|feed| feed.parameters == parameters) {
                out.judged(Rule::Parameters);
            } else {
                out.finding(
                    Rule::Parameters,
                    format!(
                        "{place}: {family} for {symbol} carries parameters {parameters:?}, which the recorded demand does not ask for"
                    ),
                );
            }
        }
        None => out.unjudged("parameters of a capture that recorded no demand"),
    }

    // Magnitude: the captured trade-price reference and the ruled funding bound.
    for (field, value) in reported_values(event) {
        let Some(value) = Decimal::from_contract(value) else {
            if price_fields(field) || rate_fields(field) {
                out.unjudged("magnitude: the reported value exceeds its exact numeric bounds");
            }
            continue;
        };
        if price_fields(field) {
            if event.feed_key.as_ref().is_some_and(|feed| {
                feed.instrument.as_ref().is_some_and(|instrument| {
                    instrument.venue == v1::ExiVenue::Kraken as i32
                        && instrument.market_type == v1::MarketType::Futures as i32
                }) && feed.parameters.as_ref().is_some_and(|parameters| {
                    parameters.depth_extent == Some(v1::DepthExtent::NativeFull as i32)
                })
            }) {
                // A full book includes resting orders far from the trade price.
                // Exact source-value and contract checks still judge each level.
                out.unjudged("price magnitude of a Kraken futures native-full book level");
                continue;
            }
            if let Some(median) = context.medians.get(&fold_symbol(&symbol)) {
                let doubled = value.multiply(Decimal::integer(2));
                let median_doubled = median.multiply(Decimal::integer(2));
                let low = doubled.and_then(|doubled| doubled.compare(median));
                let high = median_doubled.and_then(|bound| value.compare(&bound));
                if low.is_none() || high.is_none() {
                    out.unjudged(
                        "magnitude: exact price-band comparison exceeds its numeric bounds",
                    );
                } else if low == Some(Ordering::Less) || high == Some(Ordering::Greater) {
                    out.finding(
                        Rule::Magnitude,
                        format!(
                            "{place}: {family} {field} reports {}, outside half to twice the captured trade-price median {}",
                            value.render(),
                            median.render()
                        ),
                    );
                } else {
                    out.judged(Rule::Magnitude);
                }
            } else {
                out.unjudged(format!(
                    "magnitude: {symbol} has no comparable captured trade-price reference"
                ));
            }
        } else if rate_fields(field) {
            let absolute = value.unscaled.checked_abs().map(|unscaled| Decimal {
                unscaled,
                scale: value.scale,
            });
            let comparison = absolute.and_then(|value| value.compare(&FUNDING_RATE_BOUND));
            if comparison.is_none() {
                out.unjudged("magnitude: exact funding-band comparison exceeds its numeric bounds");
            } else if comparison == Some(Ordering::Greater) {
                out.finding(
                    Rule::Magnitude,
                    format!(
                        "{place}: {family} {field} reports {}, which exceeds the ruled five-percent per-period magnitude bound",
                        value.render()
                    ),
                );
            } else {
                out.judged(Rule::Magnitude);
            }
        }
    }

    // Book laws.
    for violation in book_rules(event) {
        out.finding(Rule::Book, format!("{place}: {violation}"));
    }
    out.judged(Rule::Book);

    // Contract: the event as stamped is valid on the wire.
    match identified(event, context.feed_sequence).validate_contract() {
        Ok(()) => out.judged(Rule::Contract),
        Err(error) => out.finding(
            Rule::Contract,
            format!("{place}: the contract refuses {family}: {error}"),
        ),
    }
}

/// Contract counts the frame states, converted by the catalog's factors.
fn derive_quantities(
    pool: &mut Pool,
    view: &crate::replay::FrameView,
    replay: &Replay,
    out: &mut Judgement,
) {
    for quantity in &view.facts.quantities {
        let matching: Vec<_> = replay
            .factors
            .iter()
            .filter(|rule| rule.native_symbol == quantity.native_symbol)
            .collect();
        let [rule] = matching.as_slice() else {
            out.unjudged(format!(
                "{} {:?}: no single catalog factor for a contract count",
                quantity.native_symbol, quantity.kind
            ));
            continue;
        };
        let key = (rule.canonical_symbol.clone(), quantity.kind);
        let product = rule
            .factors
            .iter()
            .try_fold(None::<Decimal>, |acc, token| {
                let factor = Decimal::parse(token).filter(|factor| factor.unscaled > 0)?;
                Some(Some(match acc {
                    None => factor,
                    Some(acc) => acc.multiply(factor)?,
                }))
            })
            .flatten();
        let value = Decimal::parse(&quantity.lexeme).and_then(|value| value.multiply(product?));
        match value {
            None => {
                pool.unjudged_quantities.insert(key);
                out.unjudged(format!(
                    "{} {:?}: absent or invalid catalog factors",
                    rule.native_symbol, quantity.kind
                ));
            }
            Some(value) => {
                if product.is_some_and(|product| product.key() == (1, 0)) {
                    out.unjudged(format!(
                        "{}: a factor of one cannot witness a missing conversion",
                        rule.native_symbol
                    ));
                }
                pool.quantities
                    .entry(key)
                    .or_default()
                    .insert(value.rounded_financial().key());
            }
        }
    }
}

/// Rules over the capture as a whole: its provenance and its catalog.
fn corpus_rules(
    corpus: &Corpus,
    replay: &Replay,
    topics: &BTreeMap<String, TopicCount>,
    observed_frames: usize,
    out: &mut Judgement,
) {
    match corpus.kind {
        CorpusKind::Versioned => {
            let counted: BTreeMap<String, u64> = topics
                .iter()
                .map(|(topic, count)| (topic.clone(), count.frames as u64))
                .collect();
            if counted == corpus.per_stream {
                out.judged(Rule::Provenance);
            } else {
                out.finding(
                    Rule::Provenance,
                    "the manifest's per-stream counts disagree with the frames' own topics"
                        .to_owned(),
                );
            }
        }
        CorpusKind::VersionedV2 => {
            if observed_frames == corpus.frames.len() {
                out.judged(Rule::Provenance);
            } else {
                out.finding(Rule::Provenance, "recorded frames were omitted".to_owned());
            }
            out.unjudged("provenance: public-session captures do not retain actual target-attempt URLs, raw WS controls/errors or native-topic counts");
        }
        CorpusKind::Legacy => {
            let all_json = replay.views.iter().all(|view| view.json);
            if all_json && !topics.is_empty() {
                for stream in corpus.per_stream.keys() {
                    let market_stream = stream != "<no-stream-field>"
                        && !stream.starts_with("rs.")
                        && !stream.starts_with('/');
                    if market_stream && !topics.contains_key(stream) {
                        out.finding(
                            Rule::Provenance,
                            format!(
                                "the manifest records the stream {stream}, which the capture does not carry"
                            ),
                        );
                    } else {
                        out.judged(Rule::Provenance);
                    }
                }
            }
        }
        CorpusKind::RestSupplement => {}
    }
    catalog_rules(replay.catalog.as_ref(), &replay.demand, out);
}

/// The decoded catalog must contain every instrument the capture demanded.
/// Metadata such as price grids is outside this membership claim.
pub fn catalog_rules(
    catalog: Option<&Result<v1::CatalogSnapshot, String>>,
    demand: &[v1::FeedKey],
    out: &mut Judgement,
) {
    match catalog {
        Some(Ok(catalog)) => {
            out.judged(Rule::Catalog);
            for feed in demand {
                let present = catalog
                    .instruments
                    .iter()
                    .any(|record| record.instrument.as_ref() == feed.instrument.as_ref());
                if present {
                    out.judged(Rule::Catalog);
                } else {
                    out.finding(
                        Rule::Catalog,
                        format!(
                            "the demanded instrument {:?} is absent from the retained catalog",
                            feed.instrument
                                .as_ref()
                                .map(|instrument| instrument.venue_symbol.as_str())
                        ),
                    );
                }
            }
        }
        Some(Err(error)) => out.finding(
            Rule::Catalog,
            format!("the retained catalog does not decode: {error}"),
        ),
        None => out.unjudged("catalog decoding: the capture retained no catalog body"),
    }
}
