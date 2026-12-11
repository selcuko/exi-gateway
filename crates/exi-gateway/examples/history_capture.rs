//! Retain a bounded public history answer paired with an existing WS capture.

use exi_capture::capture_format::{
    decode_message, encode_message, file_digest, AgreementManifest, CaptureManifest, Completion,
    HistoricalResponseRecord, AGREEMENT_SCHEMA, CAPTURE_SCHEMA, CURRENT_CAPTURE_SCHEMA,
};
use exi_contract::{v1, ValidateContract};
use exi_gateway::catalog::{CatalogObservation, CatalogObserver};
use exi_gateway::{
    capture_rest_share_from_settings, CatalogDiscovery, CatalogRegistry, ExiConfig,
    HistoricalKlineService, HistoricalObservation, HistoricalObservationKind, HistoricalObserver,
    RestAuthority, RestShare, SafetyReservations,
};
use exi_venues::venue_registry;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::IpAddr;
use std::path::{Component, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_RESPONSES: usize = 16;

struct Recorder {
    directory: PathBuf,
    responses: Mutex<Vec<HistoricalResponseRecord>>,
}

impl Recorder {
    fn record(
        &self,
        kind: &str,
        requested: &url::Url,
        effective: &url::Url,
        status: u16,
        observed: &v1::Timestamp,
        body: &[u8],
    ) -> io::Result<()> {
        let mut records = self
            .responses
            .lock()
            .map_err(|_| io::Error::other("capture lock poisoned"))?;
        if records.len() >= MAX_RESPONSES {
            return Err(io::Error::other(
                "public history capture reached its response bound",
            ));
        }
        let index = u32::try_from(records.len()).map_err(io::Error::other)?;
        let file = format!("responses/{index:03}.body");
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.directory.join(&file))?;
        output.write_all(body)?;
        output.sync_all()?;
        records.push(HistoricalResponseRecord {
            index,
            file,
            kind: kind.to_owned(),
            requested_url: requested.to_string(),
            effective_url: effective.to_string(),
            status,
            observed_at: encode_message(observed),
        });
        Ok(())
    }
}

impl HistoricalObserver for Recorder {
    fn max_response_bytes(&self) -> io::Result<usize> {
        Ok(MAX_RESPONSE_BYTES)
    }

    fn observe(&self, response: HistoricalObservation<'_>) -> io::Result<()> {
        let kind = match response.kind {
            HistoricalObservationKind::ExchangeTime => "exchange_time",
            HistoricalObservationKind::Klines => "klines",
            HistoricalObservationKind::MarkPriceKlines => "mark_price_klines",
            HistoricalObservationKind::FundingRates => "funding_rates",
            HistoricalObservationKind::RiskTiers => "risk_tiers",
        };
        self.record(
            kind,
            response.requested_url,
            response.effective_url,
            response.status,
            response.observed_at,
            response.body,
        )
    }
}

impl CatalogObserver for Recorder {
    fn max_response_bytes(&self) -> io::Result<usize> {
        Ok(MAX_RESPONSE_BYTES)
    }

    fn observe(&self, response: CatalogObservation<'_>) -> io::Result<()> {
        self.record(
            "catalog",
            response.requested_url,
            response.effective_url,
            response.status,
            response.observed_at,
            response.body,
        )
    }
}

fn timestamp(value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

async fn capture(share: RestShare) -> Result<bool, Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let mut options = BTreeMap::new();
    while let Some(key) = args.next() {
        let value = args.next().ok_or("each option needs a value")?;
        if options.insert(key, value).is_some() {
            return Err("duplicate option".into());
        }
    }
    let required = |name: &str| options.get(name).ok_or_else(|| format!("missing {name}"));
    if options.len() != 6 {
        return Err("expected --corpora --ws-capture --native --opens --output --egress-ip".into());
    }
    let root = PathBuf::from(required("--corpora")?);
    let ws_capture = required("--ws-capture")?.clone();
    if PathBuf::from(&ws_capture)
        .components()
        .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err("WS capture path must be relative to corpora".into());
    }
    let source = root.join(&ws_capture).join("manifest.toml");
    let source_text = std::fs::read_to_string(&source)?;
    let ws: toml::Value = toml::from_str(&source_text)?;
    let venue_name = ws["venue"]
        .as_str()
        .ok_or("WS manifest has no venue")?
        .to_owned();
    let market_name = ws["market"]
        .as_str()
        .ok_or("WS manifest has no market")?
        .to_owned();
    let venue = exi_contract::parse_venue_name(&venue_name).ok_or("unknown capture venue")?;
    let market = exi_contract::parse_market_name(&market_name).ok_or("unknown capture market")?;
    let native = required("--native")?.clone();
    let opens: Vec<i64> = required("--opens")?
        .split(',')
        .map(str::parse)
        .collect::<Result<_, _>>()?;
    let unique: BTreeSet<_> = opens.iter().copied().collect();
    if opens.is_empty()
        || opens.len() > 3
        || unique.len() != opens.len()
        || opens.iter().any(|open| *open < 0 || open % 60_000 != 0)
    {
        return Err("name one to three distinct confirmed 1m opens".into());
    }
    let first = *unique.first().ok_or("no opens")?;
    let end = unique
        .last()
        .ok_or("no opens")?
        .checked_add(60_000)
        .ok_or("window overflow")?;
    if end - first > 180_000 {
        return Err("history window exceeds three minutes".into());
    }
    let output = PathBuf::from(required("--output")?);
    if output.exists() {
        return Err("capture output already exists".into());
    }
    let revision = Command::new("git").args(["rev-parse", "HEAD"]).output()?;
    if !revision.status.success() {
        return Err("cannot identify capture source".into());
    }
    let revision = String::from_utf8(revision.stdout)?.trim().to_owned();
    if revision.len() != 40 || !revision.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("capture source is not a full Git revision".into());
    }
    if !Command::new("git")
        .args(["diff", "--quiet", "HEAD"])
        .status()?
        .success()
    {
        return Err("commit capture source before running the operation".into());
    }
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::create_dir(&output)?;
    std::fs::create_dir(output.join("responses"))?;
    let recorder = Arc::new(Recorder {
        directory: output.clone(),
        responses: Mutex::new(Vec::new()),
    });
    let mut manifest = AgreementManifest {
        agreement_schema: AGREEMENT_SCHEMA.to_owned(),
        source_revision: revision,
        ws_capture,
        ws_manifest_sha256: file_digest(&source)?.sha256,
        venue: venue_name,
        market: market_name,
        native_symbol: native.clone(),
        interval: "1m".to_owned(),
        confirmed_opens_ms: opens,
        completion: Completion::Failed,
        failure: None,
        files: BTreeMap::new(),
        responses: Vec::new(),
    };
    let config = ExiConfig::public()?;
    let egress: IpAddr = required("--egress-ip")?.parse()?;
    let rest = RestAuthority::with_share(
        &config.venues,
        egress,
        &[],
        share,
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )?;
    let registry = Arc::new(CatalogRegistry::new(&config)?);
    let operation = tokio::time::timeout(Duration::from_secs(90), async {
        let scope = v1::CatalogScope {
            venue: venue as i32,
            market_type: market as i32,
        };
        let snapshot = if ws.get("capture_schema").is_some() {
            let capture: CaptureManifest = toml::from_str(&source_text)?;
            if !matches!(
                capture.capture_schema.as_str(),
                CAPTURE_SCHEMA | CURRENT_CAPTURE_SCHEMA
            ) || capture.completion != Completion::Completed
                || capture.source_revision.len() != 40
                || !capture
                    .source_revision
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
                || capture.catalogs.is_empty()
            {
                return Err::<(), Box<dyn Error>>(
                    "paired WS input has no valid completed retained catalog".into(),
                );
            }
            let directory = source.parent().ok_or("WS manifest has no directory")?;
            let mut files = BTreeSet::new();
            let mut bodies = Vec::new();
            let mut observed_at = None;
            for (index, page) in capture.catalogs.iter().enumerate() {
                if usize::try_from(page.index)? != index
                    || !files.insert(page.file.clone())
                    || !(200..300).contains(&page.status)
                {
                    return Err(
                        "retained catalog pages are unordered, duplicated or unsuccessful".into(),
                    );
                }
                let path = PathBuf::from(&page.file);
                if path.as_os_str().is_empty()
                    || path
                        .components()
                        .any(|part| !matches!(part, Component::Normal(_)))
                {
                    return Err("retained catalog path must be relative to its WS capture".into());
                }
                url::Url::parse(&page.requested_url)?;
                url::Url::parse(&page.effective_url)?;
                let path = directory.join(path);
                if capture.files.get(&page.file) != Some(&file_digest(&path)?) {
                    return Err("retained catalog hash or byte count differs".into());
                }
                let observed = decode_message::<v1::Timestamp>(&page.observed_at)?;
                observed.validate_contract()?;
                if observed.kind() != v1::TimestampKind::Receive {
                    return Err("retained catalog observation is not a receive time".into());
                }
                observed_at = Some(observed);
                bodies.push(std::fs::read(path)?);
            }
            let pages: Vec<_> = bodies.iter().map(Vec::as_slice).collect();
            let snapshot = venue_registry::venue(venue)
                .ok_or("capture venue has no catalog decoder")?
                .decode_catalog(
                    market,
                    &pages,
                    observed_at.ok_or("retained catalog has no observation time")?,
                )?;
            registry.publish(snapshot.clone())?;
            println!(
                "catalog authority: linked WS capture, {} retained raw pages",
                pages.len()
            );
            snapshot
        } else {
            // Legacy inputs recorded no catalog. Their acquisition retains the
            // declared live public catalog; a bad retained input never reaches it.
            CatalogDiscovery::new(&config, registry.clone(), rest.clone())?
                .with_observer(recorder.clone())
                .refresh(&scope)
                .await?
        };
        let matches: Vec<_> = snapshot
            .instruments
            .iter()
            .filter(|record| {
                record
                    .provenance
                    .as_ref()
                    .is_some_and(|provenance| provenance.native_symbol == native)
            })
            .collect();
        if matches.len() != 1 {
            return Err::<(), Box<dyn Error>>(
                "catalog does not uniquely name the requested native instrument".into(),
            );
        }
        let instrument = matches[0]
            .instrument
            .clone()
            .ok_or("catalog has no instrument identity")?;
        let request = v1::HistoricalKlineRequest {
            instrument: Some(instrument),
            interval: "1m".to_owned(),
            start_time: Some(timestamp(first, v1::TimestampKind::SourceEvent)),
            end_time_exclusive: Some(timestamp(end, v1::TimestampKind::SourceEvent)),
            page_size: 3,
            continuation: None,
            demand_class: v1::DemandClass::Ordinary as i32,
        };
        request.validate_contract()?;
        let history = HistoricalKlineService::new(&config, rest)?.with_observer(recorder.clone());
        let result = history
            .get(
                "public-history-capture",
                Some(Instant::now() + Duration::from_secs(30)),
                &request,
            )
            .await;
        match result.outcome {
            Some(v1::historical_kline_result::Outcome::Page(_)) => (),
            Some(v1::historical_kline_result::Outcome::Problem(problem)) => {
                return Err(
                    format!("history refused {}: {}", problem.error_id, problem.detail).into(),
                );
            }
            None => return Err("history returned no outcome".into()),
        }
        if market == v1::MarketType::Futures {
            let adapter = venue_registry::venue(venue).ok_or("capture venue has no adapter")?;
            if adapter.mark_price_history(market).is_some() {
                let request = v1::HistoricalMarkPriceKlineRequest {
                    instrument: request.instrument.clone(),
                    interval: request.interval.clone(),
                    start_time: request.start_time.clone(),
                    end_time_exclusive: request.end_time_exclusive.clone(),
                    page_size: request.page_size,
                    continuation: None,
                    demand_class: request.demand_class,
                };
                let result = history
                    .get_mark_price_klines(
                        "public-history-capture",
                        Some(Instant::now() + Duration::from_secs(30)),
                        &request,
                    )
                    .await;
                match result.outcome {
                    Some(v1::historical_mark_price_kline_result::Outcome::Page(page)) => {
                        println!("mark history: {} closed candles", page.klines.len());
                    }
                    Some(v1::historical_mark_price_kline_result::Outcome::Problem(problem)) => {
                        return Err(format!(
                            "mark history refused {}: {}",
                            problem.error_id, problem.detail
                        )
                        .into());
                    }
                    None => return Err("mark history returned no outcome".into()),
                }
            }
            if adapter.funding_history(market).is_some() {
                let request = v1::HistoricalFundingRateRequest {
                    instrument: request.instrument.clone(),
                    // A minute pair need not contain a settlement. Retain one
                    // bounded day as well, without assuming a funding cadence.
                    start_time: Some(timestamp(
                        first.saturating_sub(86_400_000),
                        v1::TimestampKind::SourceEvent,
                    )),
                    end_time_exclusive: request.end_time_exclusive.clone(),
                    page_size: request.page_size,
                    continuation: None,
                    demand_class: request.demand_class,
                };
                let result = history
                    .get_funding_rates(
                        "public-history-capture",
                        Some(Instant::now() + Duration::from_secs(30)),
                        &request,
                    )
                    .await;
                match result.outcome {
                    Some(v1::historical_funding_rate_result::Outcome::Page(page)) => {
                        println!("funding history: {} settlements", page.rates.len());
                    }
                    Some(v1::historical_funding_rate_result::Outcome::Problem(problem)) => {
                        return Err(format!(
                            "funding history refused {}: {}",
                            problem.error_id, problem.detail
                        )
                        .into());
                    }
                    None => return Err("funding history returned no outcome".into()),
                }
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| "public history capture reached its 90-second bound".to_owned())
    .and_then(|result| result.map_err(|error| error.to_string()));
    if let Err(error) = operation {
        manifest.failure = Some(error.to_string());
    } else {
        manifest.completion = Completion::Completed;
    }
    manifest.responses = std::mem::take(
        &mut *recorder
            .responses
            .lock()
            .map_err(|_| "capture lock poisoned")?,
    );
    for response in &manifest.responses {
        manifest.files.insert(
            response.file.clone(),
            file_digest(&output.join(&response.file))?,
        );
    }
    let text = toml::to_string_pretty(&manifest)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output.join("manifest.toml"))?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    println!(
        "public history capture: {:?}, {} raw responses, {} requested minutes",
        manifest.completion,
        manifest.responses.len(),
        manifest.confirmed_opens_ms.len()
    );
    Ok(manifest.completion != Completion::Completed)
}

#[tokio::main]
async fn main() -> ExitCode {
    // The capture spends the share EXI's own divisor settings give it, and
    // refuses to start without the divisor: the absent default is the whole
    // per-IP limit.
    let share = match capture_rest_share_from_settings(std::env::var_os) {
        Ok(share) => share,
        Err(error) => {
            eprintln!("history capture: {error}");
            return ExitCode::FAILURE;
        }
    };
    match capture(share).await {
        Ok(false) => ExitCode::SUCCESS,
        Ok(true) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("history capture: {error}");
            ExitCode::FAILURE
        }
    }
}
