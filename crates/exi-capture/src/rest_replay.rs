//! Retained REST answers, served back to EXI's readers.
//!
//! Each retained REST capture, in the corpora root's `rest` directory, binds
//! reader calls to the exact venue answers EXI's own readers received. A
//! loopback origin serves those bytes, and the venue's reader is asked the same
//! question at the time the capture recorded. The decode tier's REST pass
//! judges the answers; a consumer's test suite can call this module to replay
//! the same answers.

use crate::capture_format::{decode_message, Completion};
use crate::evidence::Fallible;
use crate::rest_format::{
    self, Origins, Output, Reader, RestCall, RestExchange, RestManifest, REST_SCHEMA,
};
use exi_contract::{v1, ValidateContract};
use exi_venues::clock::WallClock;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// ------------------------------------------------------------------ evidence

/// One retained REST capture, checked against its own provenance.
pub struct RestCapture {
    pub directory: PathBuf,
    pub venue: v1::ExiVenue,
    pub market: v1::MarketType,
    pub manifest: RestManifest,
    pub catalogs: Vec<Vec<u8>>,
    pub catalog_time: v1::Timestamp,
    pub bodies: BTreeMap<String, Vec<u8>>,
}

impl RestCapture {
    pub fn name(&self) -> String {
        format!(
            "rest/{}",
            self.directory
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default()
        )
    }
}

fn relative(directory: &Path, path: &str) -> Fallible<PathBuf> {
    let candidate = Path::new(path);
    if path.is_empty()
        || !candidate
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(format!("invalid relative evidence path {path}").into());
    }
    Ok(directory.join(candidate))
}

pub fn discover(root: &Path) -> Fallible<Vec<PathBuf>> {
    let directory = root.join("rest");
    if !directory.is_dir() {
        return Ok(Vec::new());
    }
    let mut found: Vec<PathBuf> = std::fs::read_dir(directory)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.join("manifest.toml").is_file())
        .collect();
    found.sort();
    Ok(found)
}

pub fn read(directory: &Path) -> Fallible<RestCapture> {
    let manifest: RestManifest =
        toml::from_str(&std::fs::read_to_string(directory.join("manifest.toml"))?)?;
    if manifest.rest_schema != REST_SCHEMA {
        return Err(format!("unsupported REST schema {}", manifest.rest_schema).into());
    }
    if manifest.source_revision.len() != 40
        || !manifest
            .source_revision
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("REST capture omits its full source revision".into());
    }
    if manifest.completion != Completion::Completed {
        return Err(format!(
            "acquisition {:?}: {}",
            manifest.completion,
            manifest.failure.as_deref().unwrap_or("no detail")
        )
        .into());
    }
    let venue = exi_contract::parse_venue_name(&manifest.venue).ok_or("unknown venue")?;
    let market = exi_contract::parse_market_name(&manifest.market).ok_or("unknown market")?;
    let selecting_names = exi_venues::venue_registry::venue(venue)
        .ok_or("venue has no adapter")?
        .rest_answer_selecting_headers(market);
    let mut required = BTreeSet::new();
    for (index, response) in manifest.catalogs.iter().enumerate() {
        if usize::try_from(response.index)? != index || !required.insert(response.file.clone()) {
            return Err("catalog records are duplicated or out of order".into());
        }
        url::Url::parse(&response.requested_url)?;
        decode_message::<v1::Timestamp>(&response.observed_at)?.validate_contract()?;
    }
    let mut exchanges = 0_usize;
    for (index, call) in manifest.calls.iter().enumerate() {
        if usize::try_from(call.index)? != index {
            return Err("call records are out of order".into());
        }
        Reader::from_record(call)?;
        for (position, exchange) in call.exchanges.iter().enumerate() {
            if usize::try_from(exchange.index)? != position
                || !required.insert(exchange.file.clone())
                || !matches!(exchange.origin.as_str(), "spot" | "futures")
                || !exchange.target.starts_with('/')
            {
                return Err(format!("call {index} has an invalid exchange record").into());
            }
            if manifest.stale.is_none()
                && !selecting_names.is_empty()
                && exchange.selecting_headers.is_none()
            {
                return Err(format!(
                    "stale capture: call {index} does not record the venue's documented answer-selecting headers"
                )
                .into());
            }
            if let Some(headers) = &exchange.selecting_headers {
                for [name, _] in headers {
                    if !selecting_names
                        .iter()
                        .any(|selected| name.eq_ignore_ascii_case(selected))
                    {
                        return Err(format!(
                            "call {index} records undeclared selecting header {name}"
                        )
                        .into());
                    }
                }
            }
            url::Url::parse(&exchange.upstream_url)?;
            decode_message::<v1::Timestamp>(&exchange.observed_at)?.validate_contract()?;
            exchanges += 1;
        }
    }
    // The provenance rule checks hashes and sizes (`integrity`).
    let mut bodies = BTreeMap::new();
    for file in required.iter().chain(manifest.files.keys()) {
        let path = relative(directory, file)?;
        let body = std::fs::read(&path).map_err(|error| format!("{file}: {error}"))?;
        bodies.insert(file.clone(), body);
    }
    let mut catalogs = Vec::new();
    let mut catalog_time = None;
    for response in &manifest.catalogs {
        if (200..300).contains(&response.status) {
            catalogs.push(bodies[&response.file].clone());
            catalog_time = Some(decode_message::<v1::Timestamp>(&response.observed_at)?);
        }
    }
    let catalog_time = catalog_time.ok_or("REST capture retained no successful catalog")?;
    if exchanges == 0 && manifest.calls.is_empty() {
        return Err("REST capture records no reader call".into());
    }
    Ok(RestCapture {
        directory: directory.to_owned(),
        venue,
        market,
        manifest,
        catalogs,
        catalog_time,
        bodies,
    })
}

// -------------------------------------------------------------- loopback

#[derive(Default)]
struct Script {
    expected: Vec<(String, RestExchange, Vec<u8>)>,
    served: Vec<bool>,
    unanswered: Vec<String>,
    stale: BTreeMap<usize, String>,
}

/// What one call asked and what it left unasked.
pub struct Served {
    pub unanswered: Vec<String>,
    pub unserved: Vec<String>,
    pub stale: Vec<String>,
}

/// The loopback spot and futures origins that serve one capture's answers.
pub struct Server {
    script: Arc<Mutex<Script>>,
    origins: Origins,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Response headers that describe transfer framing, which the replay redoes.
fn framing(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "content-length" | "transfer-encoding" | "content-encoding" | "connection" | "keep-alive"
    )
}

fn request_target_matches(
    script: &Script,
    index: usize,
    origin: &str,
    target: &str,
    upstream_host: Option<&str>,
) -> bool {
    !script.served[index]
        && script.expected[index].0 == origin
        && script.expected[index].1.target == target
        && upstream_host.is_none_or(|host| {
            url::Url::parse(&script.expected[index].1.upstream_url)
                .ok()
                .and_then(|url| url.host_str().map(str::to_owned))
                .as_deref()
                == Some(host)
        })
}

async fn answer(
    mut stream: TcpStream,
    origin: &'static str,
    venue: v1::ExiVenue,
    market: v1::MarketType,
    script: Arc<Mutex<Script>>,
) -> std::io::Result<()> {
    let mut head = Vec::new();
    let mut buffer = [0_u8; 4096];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        let count = stream.read(&mut buffer).await?;
        if count == 0 || head.len() > 65_536 {
            return Ok(());
        }
        head.extend_from_slice(&buffer[..count]);
    }
    let text = String::from_utf8_lossy(&head);
    let target = text
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_owned();
    let selecting_headers = rest_format::answer_selecting_headers(venue, market, text.as_ref());
    // A candle or funding reader names the production host it would ask.
    let upstream_host = text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case(rest_format::UPSTREAM_HEADER)
            .then(|| url::Url::parse(value.trim()).ok())
            .flatten()
            .and_then(|url| url.host_str().map(str::to_owned))
    });
    let reply = {
        let mut script = script
            .lock()
            .map_err(|_| std::io::Error::other("replay script poisoned"))?;
        let position = (0..script.expected.len()).find(|&index| {
            request_target_matches(&script, index, origin, &target, upstream_host.as_deref())
                && script.expected[index].1.selecting_headers == selecting_headers
        });
        match position {
            Some(index) => {
                script.served[index] = true;
                let (_, exchange, body) = &script.expected[index];
                Some((exchange.status, exchange.headers.clone(), body.clone()))
            }
            None => {
                let host = upstream_host
                    .as_deref()
                    .map(|host| format!(" at {host}"))
                    .unwrap_or_default();
                if let Some(index) = (0..script.expected.len()).find(|&index| {
                    request_target_matches(
                        &script,
                        index,
                        origin,
                        &target,
                        upstream_host.as_deref(),
                    )
                }) {
                    let reason = format!(
                        "{origin} {target}{host}: recorded {:?}, requested {:?}",
                        script.expected[index].1.selecting_headers, selecting_headers
                    );
                    script.stale.insert(index, reason);
                } else {
                    script.unanswered.push(format!("{origin} {target}{host}"));
                }
                None
            }
        }
    };
    let (status, headers, body) = reply.unwrap_or((404, Vec::new(), Vec::new()));
    let mut response = format!("HTTP/1.1 {status} Replay\r\n");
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

async fn listen(
    origin: &'static str,
    venue: v1::ExiVenue,
    market: v1::MarketType,
    script: Arc<Mutex<Script>>,
) -> Fallible<(url::Url, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let url = url::Url::parse(&format!("http://{}/", listener.local_addr()?))?;
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let script = Arc::clone(&script);
            tokio::spawn(async move {
                let _ = answer(stream, origin, venue, market, script).await;
            });
        }
    });
    Ok((url, task))
}

impl Server {
    pub async fn start(venue: v1::ExiVenue, market: v1::MarketType) -> Fallible<Self> {
        let script = Arc::new(Mutex::new(Script::default()));
        let (spot, spot_task) = listen("spot", venue, market, Arc::clone(&script)).await?;
        let (futures, futures_task) = listen("futures", venue, market, Arc::clone(&script)).await?;
        Ok(Self {
            script,
            origins: Origins {
                spot,
                futures,
                production: exi_venues::VenueDefinition::for_venue(venue).production_endpoints(),
            },
            tasks: vec![spot_task, futures_task],
        })
    }

    fn load(&self, capture: &RestCapture, call: &RestCall) -> Fallible<()> {
        let mut script = self.script.lock().map_err(|_| "replay script poisoned")?;
        *script = Script::default();
        for exchange in &call.exchanges {
            script.expected.push((
                exchange.origin.clone(),
                exchange.clone(),
                capture.bodies[&exchange.file].clone(),
            ));
            script.served.push(false);
        }
        Ok(())
    }

    fn finish(&self) -> Fallible<Served> {
        let script = self.script.lock().map_err(|_| "replay script poisoned")?;
        let unserved = script
            .expected
            .iter()
            .zip(&script.served)
            .enumerate()
            .filter(|(index, (_, served))| !**served && !script.stale.contains_key(index))
            .map(|(_, ((origin, exchange, _), _))| {
                let host = url::Url::parse(&exchange.upstream_url)
                    .ok()
                    .and_then(|url| url.host_str().map(|host| format!(" at {host}")))
                    .unwrap_or_default();
                format!("{origin} {}{host}", exchange.target)
            })
            .collect();
        Ok(Served {
            unanswered: script.unanswered.clone(),
            unserved,
            stale: script.stale.values().cloned().collect(),
        })
    }
}

// ------------------------------------------------------------------ call

/// Serve one call's retained answers and ask the venue's reader the call's
/// question. Returns the reader's answer, what it asked and left unasked, and
/// the time the capture recorded, in nanoseconds.
pub async fn serve_call(
    server: &Server,
    client: &reqwest::Client,
    capture: &RestCapture,
    call: &RestCall,
    reader: &Reader,
    catalog: &v1::CatalogSnapshot,
) -> Fallible<(Output, Served, i128)> {
    server.load(capture, call)?;
    let observed = call
        .exchanges
        .first()
        .and_then(|exchange| decode_message::<v1::Timestamp>(&exchange.observed_at).ok())
        .and_then(|time| nanos(&time))
        .unwrap_or_else(|| nanos(&capture.catalog_time).unwrap_or_default());
    // A reader compares a requested window or its rows with its authority's
    // wall clock, so the call is asked at the time the capture recorded.
    let authority = rest_format::public_authority(
        capture.venue,
        WallClock::Stated {
            epoch: std::time::Duration::from_nanos(u64::try_from(observed)?),
            at: tokio::time::Instant::now(),
        },
    )?;
    let output = rest_format::drive(
        capture.venue,
        capture.market,
        reader,
        &server.origins,
        catalog,
        client,
        &authority,
    )
    .await?;
    Ok((output, server.finish()?, observed))
}

pub fn nanos(timestamp: &v1::Timestamp) -> Option<i128> {
    let factor: i128 = match timestamp.unit() {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => return None,
    };
    i128::from(timestamp.epoch_value).checked_mul(factor)
}
