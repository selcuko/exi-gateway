//! Same-venue closed candles against an independently retained REST statement.
//! Sources disagreeing is reported separately from EXI disagreeing with a source.

use crate::capture_format::{
    decode_message, file_digest, AgreementManifest, Completion, AGREEMENT_SCHEMA,
};
use crate::decimal::Decimal;
use crate::evidence::{self, Corpus, Fallible};
use crate::replay::{self, Replay};
use exi_contract::{v1, ValidateContract};
use exi_venues::clock::timestamp_scalar;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

const FIELD_NAMES: [&str; 6] = [
    "open",
    "high",
    "low",
    "close",
    "base volume",
    "quote volume",
];

#[derive(Clone)]
struct CandleFact {
    open_ms: i64,
    values: [Decimal; 6],
}

#[derive(Default)]
pub struct AgreementReport {
    pub judged_minutes: usize,
    pub judged_fields: usize,
    pub control_caught: bool,
    pub findings: Vec<String>,
    pub not_judged: Vec<String>,
}

fn relative(directory: &Path, path: &str) -> Fallible<PathBuf> {
    let path = Path::new(path);
    if path.as_os_str().is_empty()
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err("agreement evidence path is not relative".into());
    }
    Ok(directory.join(path))
}

fn exact(value: &Value) -> Option<Decimal> {
    match value {
        Value::String(value) => Decimal::parse(value),
        Value::Number(value) => Decimal::parse(&value.to_string()),
        _ => None,
    }
}

fn integer(value: &Value) -> Option<i64> {
    match value {
        Value::String(value) => value.parse().ok(),
        Value::Number(value) => value.as_i64(),
        _ => None,
    }
}

/// OKX documents these identical WS/REST candle positions. Futures volCcy
/// is base volume; spot vol is base volume. volCcyQuote is quote volume.
fn okx_candle(row: &Value, market: v1::MarketType) -> Option<CandleFact> {
    let row = row.as_array()?;
    if row.len() < 9 || integer(&row[8])? != 1 {
        return None;
    }
    let volume = match market {
        v1::MarketType::Spot => 5,
        v1::MarketType::Futures => 6,
        v1::MarketType::Unspecified => return None,
    };
    Some(CandleFact {
        open_ms: integer(&row[0])?,
        values: [
            exact(&row[1])?,
            exact(&row[2])?,
            exact(&row[3])?,
            exact(&row[4])?,
            exact(&row[volume])?,
            exact(&row[7])?,
        ],
    })
}

fn binance_ws_candle(json: &Value, native: &str) -> Option<CandleFact> {
    let body = json.get("data").unwrap_or(json);
    let row = &body["k"];
    if body["e"].as_str()? != "kline"
        || body["s"].as_str()? != native
        || row["s"].as_str()? != native
        || row["i"].as_str()? != "1m"
        || !row["x"].as_bool()?
    {
        return None;
    }
    let open_ms = integer(&row["t"])?;
    if integer(&row["T"])? != open_ms.checked_add(59_999)? {
        return None;
    }
    Some(CandleFact {
        open_ms,
        values: [
            exact(&row["o"])?,
            exact(&row["h"])?,
            exact(&row["l"])?,
            exact(&row["c"])?,
            exact(&row["v"])?,
            exact(&row["q"])?,
        ],
    })
}

fn bybit_ws_candle(row: &Value) -> Option<CandleFact> {
    if row["interval"].as_str()? != "1" || !row["confirm"].as_bool()? {
        return None;
    }
    let open_ms = integer(&row["start"])?;
    if integer(&row["end"])? != open_ms.checked_add(59_999)? {
        return None;
    }
    Some(CandleFact {
        open_ms,
        values: [
            exact(&row["open"])?,
            exact(&row["high"])?,
            exact(&row["low"])?,
            exact(&row["close"])?,
            exact(&row["volume"])?,
            exact(&row["turnover"])?,
        ],
    })
}

/// Binance spot and linear futures state base volume then quote volume.
fn binance_rest_candle(row: &Value) -> Option<CandleFact> {
    let row = row.as_array()?;
    if row.len() < 8 {
        return None;
    }
    let open_ms = integer(&row[0])?;
    if integer(&row[6])? != open_ms.checked_add(59_999)? {
        return None;
    }
    Some(CandleFact {
        open_ms,
        values: [
            exact(&row[1])?,
            exact(&row[2])?,
            exact(&row[3])?,
            exact(&row[4])?,
            exact(&row[5])?,
            exact(&row[7])?,
        ],
    })
}

/// Bybit spot and linear futures state base volume and quote turnover.
/// Inverse futures swap those units and are outside this reader.
fn bybit_rest_candle(row: &Value) -> Option<CandleFact> {
    let row = row.as_array()?;
    if row.len() < 7 {
        return None;
    }
    Some(CandleFact {
        open_ms: integer(&row[0])?,
        values: [
            exact(&row[1])?,
            exact(&row[2])?,
            exact(&row[3])?,
            exact(&row[4])?,
            exact(&row[5])?,
            exact(&row[6])?,
        ],
    })
}

/// Bind the future's volume units to the retained raw catalog, rather than
/// inferring a linear contract from a symbol suffix or EXI's catalog decoder.
fn linear_catalog_binds(
    directory: &Path,
    manifest: &AgreementManifest,
    corpus: &Corpus,
) -> Fallible<bool> {
    let venue = corpus.venue;
    let mut acquired = Vec::new();
    for record in &manifest.responses {
        if record.kind != "catalog" {
            continue;
        }
        if !(200..300).contains(&record.status) {
            return Ok(false);
        }
        acquired.push(std::fs::read(relative(directory, &record.file)?)?);
    }
    // Reused catalogs are bound by the linked WS manifest and checked by its
    // reader. An unsuccessful acquired catalog is never replaced with them.
    let bodies = if acquired.is_empty() {
        &corpus.catalogs
    } else {
        &acquired
    };
    let mut established = false;
    for body in bodies {
        let json: Value = serde_json::from_slice(body)?;
        let rows = match venue {
            v1::ExiVenue::Binance => json["symbols"].as_array(),
            v1::ExiVenue::Bybit if json["result"]["category"].as_str() == Some("linear") => {
                json["result"]["list"].as_array()
            }
            _ => None,
        };
        let Some(rows) = rows else {
            continue;
        };
        for row in rows {
            if row["symbol"].as_str() != Some(manifest.native_symbol.as_str()) {
                continue;
            }
            let (base, quote, settlement) = match venue {
                v1::ExiVenue::Binance => (
                    row["baseAsset"].as_str(),
                    row["quoteAsset"].as_str(),
                    row["marginAsset"].as_str(),
                ),
                v1::ExiVenue::Bybit => (
                    row["baseCoin"].as_str(),
                    row["quoteCoin"].as_str(),
                    row["settleCoin"].as_str(),
                ),
                _ => unreachable!("only supported linear catalogs provide rows"),
            };
            if base.is_none_or(|base| base.is_empty())
                || !matches!(quote, Some("USDT" | "USDC"))
                || quote != settlement
            {
                return Ok(false);
            }
            established = true;
        }
    }
    Ok(established)
}

fn timestamp_ms(value: &v1::Timestamp) -> Option<i64> {
    match value.unit() {
        v1::TimeUnit::Milliseconds => Some(value.epoch_value),
        v1::TimeUnit::Seconds => value.epoch_value.checked_mul(1000),
        v1::TimeUnit::Microseconds if value.epoch_value % 1000 == 0 => {
            Some(value.epoch_value / 1000)
        }
        v1::TimeUnit::Nanoseconds if value.epoch_value % 1_000_000 == 0 => {
            Some(value.epoch_value / 1_000_000)
        }
        _ => None,
    }
}

fn differences(left: &CandleFact, right: &CandleFact) -> Vec<&'static str> {
    left.values
        .iter()
        .zip(&right.values)
        .zip(FIELD_NAMES)
        .filter_map(|((left, right), field)| (left.key() != right.key()).then_some(field))
        .collect()
}

fn websocket_facts(
    corpus: &Corpus,
    native: &str,
    interval: &str,
) -> Fallible<BTreeMap<i64, CandleFact>> {
    let mut facts = BTreeMap::new();
    let channel = format!("candle{interval}");
    for frame in &corpus.frames {
        let Ok(json) = serde_json::from_slice::<Value>(&frame.payload) else {
            continue;
        };
        match corpus.venue {
            v1::ExiVenue::Okx
                if json.pointer("/arg/instId").and_then(Value::as_str) == Some(native)
                    && json.pointer("/arg/channel").and_then(Value::as_str)
                        == Some(channel.as_str()) =>
            {
                if let Some(rows) = json["data"].as_array() {
                    for row in rows {
                        if let Some(fact) = okx_candle(row, corpus.market) {
                            facts.insert(fact.open_ms, fact);
                        }
                    }
                }
            }
            v1::ExiVenue::Binance => {
                if let Some(fact) = binance_ws_candle(&json, native) {
                    facts.insert(fact.open_ms, fact);
                }
            }
            v1::ExiVenue::Bybit
                if json["topic"].as_str() == Some(format!("kline.1.{native}").as_str()) =>
            {
                if let Some(rows) = json["data"].as_array() {
                    for row in rows {
                        if let Some(fact) = bybit_ws_candle(row) {
                            facts.insert(fact.open_ms, fact);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(facts)
}

fn candidate<'a>(
    corpus: &Corpus,
    replay: &'a Replay,
    native: &str,
    open_ms: i64,
    interval: &str,
) -> Option<&'a v1::NormalizedMarketEvent> {
    let canonical = replay
        .factors
        .iter()
        .find(|factor| {
            crate::rules::fold_symbol(&factor.native_symbol) == crate::rules::fold_symbol(native)
        })
        .map_or_else(
            || crate::rules::fold_symbol(native),
            |factor| crate::rules::fold_symbol(&factor.canonical_symbol),
        );
    for decoded in replay.recorded.frames.iter().rev() {
        let Ok(events) = &decoded.result else {
            continue;
        };
        for event in events.iter().rev() {
            let Some(instrument) = event
                .feed_key
                .as_ref()
                .and_then(|key| key.instrument.as_ref())
            else {
                continue;
            };
            if instrument.venue != corpus.venue as i32
                || instrument.market_type != corpus.market as i32
                || crate::rules::fold_symbol(&instrument.venue_symbol) != canonical
            {
                continue;
            }
            let Some(v1::normalized_event_payload::Payload::Kline(kline)) = event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
            else {
                continue;
            };
            if kline.interval != interval
                || kline.is_final != Some(true)
                || kline.open_time.as_ref().and_then(timestamp_ms) != Some(open_ms)
            {
                continue;
            }
            return Some(event);
        }
    }
    None
}

fn candidate_fact(event: &v1::NormalizedMarketEvent) -> Option<CandleFact> {
    let Some(v1::normalized_event_payload::Payload::Kline(kline)) = event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    else {
        return None;
    };
    let values = [
        &kline.open,
        &kline.high,
        &kline.low,
        &kline.close,
        &kline.volume,
        &kline.quote_volume,
    ];
    let parsed: Vec<_> = values
        .iter()
        .map(|value| value.as_ref().and_then(Decimal::from_contract))
        .collect::<Option<_>>()?;
    Some(CandleFact {
        open_ms: kline.open_time.as_ref().and_then(timestamp_ms)?,
        values: parsed.try_into().ok()?,
    })
}

pub fn judge(root: &Path, directory: &Path) -> Fallible<AgreementReport> {
    let manifest: AgreementManifest =
        toml::from_str(&std::fs::read_to_string(directory.join("manifest.toml"))?)?;
    if manifest.agreement_schema != AGREEMENT_SCHEMA {
        return Err("unsupported agreement schema".into());
    }
    if manifest.source_revision.len() != 40 {
        return Err("agreement capture omits its source revision".into());
    }
    let ws_path = relative(root, &manifest.ws_capture)?;
    if file_digest(&ws_path.join("manifest.toml"))?.sha256 != manifest.ws_manifest_sha256 {
        return Err("paired WS manifest hash differs".into());
    }
    let corpus = evidence::read(&ws_path)?;
    let venue = exi_contract::parse_venue_name(&manifest.venue).ok_or("unknown venue")?;
    let market = exi_contract::parse_market_name(&manifest.market).ok_or("unknown market")?;
    if corpus.venue != venue || corpus.market != market {
        return Err("agreement venue or market differs from its WS evidence".into());
    }
    let mut required = BTreeSet::new();
    for (index, record) in manifest.responses.iter().enumerate() {
        if usize::try_from(record.index)? != index || !required.insert(record.file.clone()) {
            return Err("REST response records are duplicated or unordered".into());
        }
        url::Url::parse(&record.requested_url)?;
        url::Url::parse(&record.effective_url)?;
        decode_message::<v1::Timestamp>(&record.observed_at)?.validate_contract()?;
    }
    if required != manifest.files.keys().cloned().collect() {
        return Err("agreement hashes do not match its evidence files".into());
    }
    for (path, digest) in &manifest.files {
        if file_digest(&relative(directory, path)?)? != *digest {
            return Err("agreement response hash or size differs".into());
        }
    }
    let mut report = AgreementReport::default();
    if manifest.completion != Completion::Completed {
        report
            .not_judged
            .push("REST acquisition did not complete".to_owned());
        return Ok(report);
    }
    if !matches!(
        venue,
        v1::ExiVenue::Okx | v1::ExiVenue::Binance | v1::ExiVenue::Bybit
    ) || manifest.interval != "1m"
    {
        report
            .not_judged
            .push("paired closed-candle reader supports OKX, Binance and Bybit 1m only".to_owned());
        return Ok(report);
    }
    if market == v1::MarketType::Futures
        && matches!(venue, v1::ExiVenue::Binance | v1::ExiVenue::Bybit)
        && !linear_catalog_binds(directory, &manifest, &corpus)?
    {
        report.not_judged.push(
            "raw catalog does not bind this instrument to supported linear volume units".to_owned(),
        );
        return Ok(report);
    }
    let opens: BTreeSet<_> = manifest.confirmed_opens_ms.iter().copied().collect();
    if opens.is_empty()
        || opens.len() != manifest.confirmed_opens_ms.len()
        || opens.iter().any(|open| *open < 0 || open % 60_000 != 0)
    {
        return Err("agreement does not name distinct closed-minute opens".into());
    }
    let ws = websocket_facts(&corpus, &manifest.native_symbol, &manifest.interval)?;
    let replay = replay::replay(&corpus)?;
    let mut rest = BTreeMap::new();
    for record in &manifest.responses {
        if record.kind != "klines" {
            continue;
        }
        let requested = url::Url::parse(&record.requested_url)?;
        let query: BTreeMap<_, _> = requested
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect();
        let category = if market == v1::MarketType::Spot {
            "spot"
        } else {
            "linear"
        };
        let scope_matches = match venue {
            v1::ExiVenue::Okx => {
                query.get("instId") == Some(&manifest.native_symbol)
                    && query.get("bar") == Some(&manifest.interval)
            }
            v1::ExiVenue::Binance => {
                let path = if market == v1::MarketType::Spot {
                    "/api/v3/klines"
                } else {
                    "/fapi/v1/klines"
                };
                requested.path() == path
                    && query.get("symbol") == Some(&manifest.native_symbol)
                    && query.get("interval") == Some(&manifest.interval)
            }
            v1::ExiVenue::Bybit => {
                requested.path() == "/v5/market/kline"
                    && query.get("symbol") == Some(&manifest.native_symbol)
                    && query.get("interval").map(String::as_str) == Some("1")
                    && query.get("category").map(String::as_str) == Some(category)
            }
            _ => false,
        };
        if !scope_matches {
            return Err(
                "REST request does not name the paired native instrument and interval".into(),
            );
        }
        if !(200..300).contains(&record.status) {
            report
                .not_judged
                .push(format!("REST answered HTTP {}", record.status));
            continue;
        }
        let json: Value =
            serde_json::from_slice(&std::fs::read(relative(directory, &record.file)?)?)?;
        let venue_success = match venue {
            v1::ExiVenue::Okx => json["code"].as_str() == Some("0"),
            v1::ExiVenue::Binance => json.is_array(),
            v1::ExiVenue::Bybit => integer(&json["retCode"]) == Some(0),
            _ => false,
        };
        if !venue_success {
            report
                .not_judged
                .push("REST returned a venue error reply".to_owned());
            continue;
        }
        if venue == v1::ExiVenue::Bybit
            && (json["result"]["symbol"].as_str() != Some(manifest.native_symbol.as_str())
                || json["result"]["category"].as_str() != Some(category))
        {
            return Err(
                "REST response does not name the paired native instrument and market".into(),
            );
        }
        let observed = decode_message::<v1::Timestamp>(&record.observed_at)?;
        let observed_ns = timestamp_scalar(&observed);
        let rows = match venue {
            v1::ExiVenue::Okx => json["data"].as_array(),
            v1::ExiVenue::Binance => json.as_array(),
            v1::ExiVenue::Bybit => json["result"]["list"].as_array(),
            _ => None,
        };
        if let Some(rows) = rows {
            for row in rows {
                let fact = match venue {
                    v1::ExiVenue::Okx => okx_candle(row, market),
                    v1::ExiVenue::Binance => binance_rest_candle(row),
                    v1::ExiVenue::Bybit => bybit_rest_candle(row),
                    _ => None,
                };
                if let Some(fact) = fact {
                    // Binance/Bybit REST has no confirmation flag. Admit only
                    // a past minute explicitly confirmed by the retained WS.
                    let closed = venue == v1::ExiVenue::Okx
                        || (ws.contains_key(&fact.open_ms)
                            && fact
                                .open_ms
                                .checked_add(60_000)
                                .is_some_and(|end| i128::from(end) * 1_000_000 <= observed_ns));
                    if opens.contains(&fact.open_ms) && closed {
                        if let Some(previous) = rest.insert(fact.open_ms, fact.clone()) {
                            if !differences(&previous, &fact).is_empty() {
                                return Err(
                                    "REST statements conflict for one requested minute".into()
                                );
                            }
                        }
                    }
                }
            }
        }
    }
    for open_ms in opens {
        let (Some(ws), Some(rest)) = (ws.get(&open_ms), rest.get(&open_ms)) else {
            report.not_judged.push(format!(
                "minute {open_ms}: no pair of confirmed closed source statements"
            ));
            continue;
        };
        let source_differences = differences(ws, rest);
        if !source_differences.is_empty() {
            report.findings.push(format!(
                "minute {open_ms}: raw WS/REST statements differ in {}",
                source_differences.join(", ")
            ));
            continue;
        }
        let Some(event) = candidate(
            &corpus,
            &replay,
            &manifest.native_symbol,
            open_ms,
            &manifest.interval,
        ) else {
            report.findings.push(format!(
                "minute {open_ms}: no exact confirmed EXI candle matches the source key"
            ));
            continue;
        };
        let Some(candidate) = candidate_fact(event) else {
            let kline = event
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref());
            let missing = matches!(kline, Some(v1::normalized_event_payload::Payload::Kline(value))
                if [&value.open,&value.high,&value.low,&value.close,&value.volume,&value.quote_volume].iter().any(|field|field.is_none()));
            if missing {
                report.findings.push(format!(
                    "minute {open_ms}: EXI omits a numeric field the agreeing sources state"
                ));
            } else {
                report.not_judged.push(format!(
                    "minute {open_ms}: EXI value exceeds the exact comparison bounds"
                ));
            }
            continue;
        };
        let output_differences = differences(&candidate, rest);
        if output_differences.is_empty() {
            report.judged_minutes += 1;
            report.judged_fields += FIELD_NAMES.len();
            if !report.control_caught {
                let mut changed = event.clone();
                if crate::selfcheck::plant_unstated_digit(&mut changed) {
                    if let Some(changed) = candidate_fact(&changed) {
                        report.control_caught = !differences(&changed, rest).is_empty();
                    }
                }
            }
        } else {
            report.findings.push(format!(
                "minute {open_ms}: EXI differs from the agreeing raw sources in {}",
                output_differences.join(", ")
            ));
        }
    }
    if report.judged_minutes > 0 && !report.control_caught {
        report.findings.push(format!(
            "agreement failed to report its planted {} defect",
            crate::controls::AGREEMENT.1
        ));
    }
    Ok(report)
}

pub fn run(root: &Path) -> Fallible<bool> {
    let directory = root.join("agreements");
    if !directory.is_dir() {
        println!("agreement: not judged; no paired public REST evidence");
        return Ok(false);
    }
    let mut entries: Vec<_> = std::fs::read_dir(directory)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.path());
    let mut failed = false;
    let mut total = 0;
    for entry in entries {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        match judge(root, &path) {
            Ok(report) => {
                total += report.judged_minutes;
                println!(
                    "agreement {}: {} minutes, {} fields, {} findings, {} not judged",
                    entry.file_name().to_string_lossy(),
                    report.judged_minutes,
                    report.judged_fields,
                    report.findings.len(),
                    report.not_judged.len()
                );
                for finding in &report.findings {
                    println!("  finding: {finding}");
                }
                for reason in &report.not_judged {
                    println!("  not judged: {reason}");
                }
                println!(
                    "  {} control: {}",
                    crate::controls::AGREEMENT.1,
                    if report.control_caught {
                        "caught"
                    } else {
                        "not judged"
                    }
                );
                failed |= !report.findings.is_empty();
            }
            Err(error) => {
                failed = true;
                println!("agreement ERROR {error}");
            }
        }
    }
    if total == 0 {
        println!("agreement: no closed-minute pair judged");
    }
    Ok(failed)
}
