//! Reading retained venue evidence: the frozen frame framing, the two manifest
//! forms, and the provenance a versioned capture records.
//!
//! A legacy capture (`corpora/<venue>/<market>/` with a plain manifest) records
//! what it subscribed to and when. A versioned capture (`capture_schema =
//! "exi-public-capture/1"`) also records the exact demand, every session
//! outcome, each frame's receive time and connection epoch, and the raw catalog
//! bodies, all under SHA-256.

use exi_contract::{v1, ValidateContract};
use serde::de::DeserializeOwned;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::io::{BufRead, BufReader};
use std::path::{Component, Path, PathBuf};

pub type Fallible<T> = Result<T, Box<dyn Error>>;

pub use crate::capture_format::{
    decode_message, file_digest, CaptureManifest, Completion, FrameRecord, SessionOutcome,
    SessionRecord, CAPTURE_SCHEMA,
};

/// One retained capture, read and checked against its own provenance.
pub struct Corpus {
    pub directory: PathBuf,
    pub venue: v1::ExiVenue,
    pub market: v1::MarketType,
    pub symbols: Vec<String>,
    pub start_ms: i64,
    pub end_ms: i64,
    pub frames: Vec<Frame>,
    /// The streams the manifest says it carried, keyed by the venue's topic.
    pub per_stream: BTreeMap<String, u64>,
    /// The exact demand the capture recorded, when it recorded one.
    pub recorded_demand: Option<Vec<v1::FeedKey>>,
    /// Raw catalog response bodies the capture retained.
    pub catalogs: Vec<Vec<u8>>,
    pub catalog_time: Option<v1::Timestamp>,
    pub kind: CorpusKind,
}

impl Corpus {
    /// `venue/market`, the capture's place under the corpora root.
    pub fn name(&self) -> String {
        short_name(&self.directory)
    }
}

pub fn short_name(directory: &Path) -> String {
    let parts: Vec<_> = directory
        .components()
        .rev()
        .take(2)
        .map(|part| part.as_os_str().to_string_lossy().into_owned())
        .collect();
    parts.into_iter().rev().collect::<Vec<_>>().join("/")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorpusKind {
    /// Market-data frames with a plain manifest.
    Legacy,
    /// REST supplement bodies, which the market-data frame decoder does not serve.
    RestSupplement,
    /// A versioned capture with recorded demand, receive times and catalogs.
    Versioned,
    /// Public-session payloads; actual target attempts and raw controls absent.
    VersionedV2,
}

pub struct Frame {
    pub payload: Vec<u8>,
    /// (source session, connection epoch). A legacy capture has one of each.
    pub connection: (u64, u64),
    pub receive: v1::Timestamp,
}

pub fn receive_timestamp_ms(epoch_ms: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

/// Every capture directory under `root`, plus structural findings for a
/// directory that holds only half of a capture.
pub fn discover(root: &Path) -> Fallible<(Vec<PathBuf>, Vec<String>)> {
    let mut found = Vec::new();
    let mut structural = Vec::new();
    let mut venues: Vec<PathBuf> = std::fs::read_dir(root)?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    venues.sort();
    for venue in &venues {
        let mut markets: Vec<PathBuf> = std::fs::read_dir(venue)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| path.is_dir())
            .collect();
        markets.sort();
        for market in markets {
            let frames = market.join("frames.bin").is_file();
            let capture = std::fs::read_to_string(market.join("manifest.toml"))
                .map(|text| text.contains("frame_count"))
                .unwrap_or(false);
            match (capture, frames) {
                (true, true) => found.push(market),
                (true, false) => structural.push(format!(
                    "{} records a capture but holds no frames.bin",
                    market.display()
                )),
                (false, true) => structural.push(format!(
                    "{} holds frames.bin but its manifest records no capture",
                    market.display()
                )),
                (false, false) => {}
            }
        }
    }
    Ok((found, structural))
}

pub fn read_frames(path: &Path) -> Fallible<Vec<Vec<u8>>> {
    let bytes = std::fs::read(path)?;
    if bytes.len() < 4 {
        return Err(format!("{} is shorter than its own frame counter", path.display()).into());
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into()?) as usize;
    let mut offset = 4;
    let mut frames = Vec::with_capacity(count);
    for index in 0..count {
        if bytes.len() < offset + 4 {
            return Err(format!(
                "{} ends before frame {index}'s length prefix",
                path.display()
            )
            .into());
        }
        let len = u32::from_le_bytes(bytes[offset..offset + 4].try_into()?) as usize;
        offset += 4;
        if bytes.len() < offset + len {
            return Err(format!(
                "{} ends inside frame {index}: it declares {len} bytes and {} remain",
                path.display(),
                bytes.len() - offset
            )
            .into());
        }
        frames.push(bytes[offset..offset + len].to_vec());
        offset += len;
    }
    if offset != bytes.len() {
        return Err(format!(
            "{} has {} trailing bytes after the last frame",
            path.display(),
            bytes.len() - offset
        )
        .into());
    }
    Ok(frames)
}

pub fn read(directory: &Path) -> Fallible<Corpus> {
    let text = std::fs::read_to_string(directory.join("manifest.toml"))?;
    let document: toml::Value = text.parse()?;
    if document.get("capture_schema").is_some() {
        return read_versioned(directory, toml::from_str(&text)?);
    }
    if directory.join("frames.jsonl").exists()
        || directory.join("sessions.jsonl").exists()
        || directory.join("catalogs").exists()
    {
        return Err("capture sidecars without a schema identity; legacy reading refused".into());
    }
    read_legacy(directory, &document)
}

// ------------------------------------------------------------------ legacy

fn read_legacy(directory: &Path, doc: &toml::Value) -> Fallible<Corpus> {
    let path = directory.join("manifest.toml");
    let string = |key: &str| -> Fallible<String> {
        doc.get(key)
            .and_then(toml::Value::as_str)
            .map(str::to_owned)
            .ok_or_else(|| format!("{}: manifest has no {key}", path.display()).into())
    };
    let integer = |key: &str| -> Option<i64> { doc.get(key).and_then(toml::Value::as_integer) };
    let venue_name = string("venue")?;
    let market_name = string("market")?;
    let venue = exi_contract::parse_venue_name(&venue_name)
        .ok_or_else(|| format!("manifest names unknown venue {venue_name}"))?;
    let market = match market_name.as_str() {
        "spot" => v1::MarketType::Spot,
        "futures" | "futures-rest" => v1::MarketType::Futures,
        other => return Err(format!("manifest names unknown market {other}").into()),
    };
    let frame_count = integer("frame_count").ok_or("manifest has no frame_count")?;
    let start_ms = integer("start_ms").ok_or("manifest has no start_ms")?;
    let end_ms = match integer("end_ms") {
        Some(end) => end,
        None => start_ms
            .checked_add(
                integer("requested_seconds")
                    .unwrap_or(0)
                    .checked_mul(1000)
                    .ok_or("capture window overflow")?,
            )
            .ok_or("capture window overflow")?,
    };
    let symbols = doc
        .get("symbols")
        .and_then(toml::Value::as_array)
        .map(|values| {
            values
                .iter()
                .filter_map(toml::Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let per_stream = doc
        .get("per_stream")
        .and_then(toml::Value::as_table)
        .map(|table| {
            table
                .iter()
                .filter_map(|(name, value)| {
                    value
                        .as_integer()
                        .and_then(|count| u64::try_from(count).ok())
                        .map(|count| (name.clone(), count))
                })
                .collect()
        })
        .unwrap_or_default();
    let rest = doc
        .get("rest_corpus")
        .and_then(toml::Value::as_bool)
        .unwrap_or(false);
    let payloads = read_frames(&directory.join("frames.bin"))?;
    if i64::try_from(payloads.len())? != frame_count {
        return Err(format!(
            "manifest records {frame_count} frames, the file holds {}",
            payloads.len()
        )
        .into());
    }
    // A legacy capture recorded no per-frame receive time, so every frame is
    // given the capture's start, and no receive-time claim is judged beyond it.
    let frames = payloads
        .into_iter()
        .map(|payload| Frame {
            payload,
            connection: (1, 1),
            receive: receive_timestamp_ms(start_ms),
        })
        .collect();
    Ok(Corpus {
        directory: directory.to_owned(),
        venue,
        market,
        symbols,
        start_ms,
        end_ms,
        frames,
        per_stream,
        recorded_demand: None,
        catalogs: Vec::new(),
        catalog_time: None,
        kind: if rest {
            CorpusKind::RestSupplement
        } else {
            CorpusKind::Legacy
        },
    })
}

// --------------------------------------------------------------- versioned

fn lines<T: DeserializeOwned>(path: &Path) -> Fallible<Vec<T>> {
    BufReader::new(std::fs::File::open(path)?)
        .lines()
        .enumerate()
        .map(|(index, line)| {
            let line = line?;
            serde_json::from_str(&line)
                .map_err(|error| format!("{}:{}: {error}", path.display(), index + 1).into())
        })
        .collect()
}

fn evidence_path(directory: &Path, relative: &str) -> Fallible<PathBuf> {
    if relative.is_empty()
        || !Path::new(relative)
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(format!("invalid relative evidence path {relative}").into());
    }
    Ok(directory.join(relative))
}

/// A versioned capture is judged only when its provenance holds: every hashed
/// file matches, the frame records agree with the bytes, and every session and
/// frame names an epoch its session actually connected.
fn read_versioned(directory: &Path, manifest: CaptureManifest) -> Fallible<Corpus> {
    let session_capture = manifest.capture_schema == crate::capture_format::CURRENT_CAPTURE_SCHEMA;
    if manifest.capture_schema != CAPTURE_SCHEMA && !session_capture {
        return Err(format!("unsupported capture schema {}", manifest.capture_schema).into());
    }
    if manifest.completion != Completion::Completed {
        return Err(format!(
            "acquisition {:?}: {}; retained frames are not judged as a completed window",
            manifest.completion, manifest.stop_detail
        )
        .into());
    }
    if manifest.source_revision.is_empty()
        || manifest.requested_instrument.is_empty()
        || manifest.requested_duration_seconds == 0
    {
        return Err("capture omits acquisition identity or bounds".into());
    }
    let venue = exi_contract::parse_venue_name(&manifest.venue).ok_or("capture venue unknown")?;
    let market =
        exi_contract::parse_market_name(&manifest.market).ok_or("capture market unknown")?;
    let mut required: BTreeSet<String> = ["frames.bin", "frames.jsonl", "sessions.jsonl"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for (index, response) in manifest.catalogs.iter().enumerate() {
        if usize::try_from(response.index)? != index || !required.insert(response.file.clone()) {
            return Err("catalog provenance is duplicated or out of order".into());
        }
        url::Url::parse(&response.requested_url)?;
        url::Url::parse(&response.effective_url)?;
        decode_message::<v1::Timestamp>(&response.observed_at)?.validate_contract()?;
    }
    if required != manifest.files.keys().cloned().collect() {
        return Err("capture hashes do not name exactly its required evidence files".into());
    }
    for (file, digest) in &manifest.files {
        if file_digest(&evidence_path(directory, file)?)? != *digest {
            return Err(format!("capture hash or size mismatch: {file}").into());
        }
    }
    let payloads = read_frames(&directory.join("frames.bin"))?;
    let records: Vec<FrameRecord> = lines(&directory.join("frames.jsonl"))?;
    if payloads.len() != usize::try_from(manifest.frame_count)? || payloads.len() != records.len() {
        return Err("frame bytes, frame records and manifest counts disagree".into());
    }
    let sessions: Vec<SessionRecord> = lines(&directory.join("sessions.jsonl"))?;
    let assignments: BTreeMap<_, _> = manifest
        .sessions
        .iter()
        .map(|session| (session.session_id, session))
        .collect();
    if assignments.len() != manifest.sessions.len() {
        return Err("duplicate session assignment".into());
    }
    let mut connected = BTreeSet::new();
    let mut attempts = BTreeMap::new();
    let mut last_epoch = BTreeMap::new();
    let mut ended = BTreeSet::new();
    for record in &sessions {
        let assignment = assignments
            .get(&record.session_id)
            .ok_or("an outcome names an unrequested session")?;
        if record.route != assignment.route {
            return Err("a session outcome's route disagrees with its assignment".into());
        }
        decode_message::<v1::Timestamp>(&record.observed_at)?.validate_contract()?;
        if ended.contains(&record.session_id) {
            return Err("a session outcome follows its run completion".into());
        }
        match &record.outcome {
            SessionOutcome::ConnectionAttempt { attempt, url } => {
                let previous = attempts.entry(record.session_id).or_insert(0_u64);
                if *attempt != previous.checked_add(1).ok_or("attempt counter overflow")? {
                    return Err("connection attempts are not ordered".into());
                }
                url::Url::parse(url)?;
                *previous = *attempt;
            }
            SessionOutcome::Connected {
                connection_epoch,
                reconnected,
            } => {
                if *connection_epoch == 0
                    || (!session_capture && !attempts.contains_key(&record.session_id))
                {
                    return Err("a connected epoch lacks an actual target attempt".into());
                }
                if let Some(previous) = last_epoch.insert(record.session_id, *connection_epoch) {
                    if !*reconnected || *connection_epoch <= previous {
                        return Err("a recorded reconnect does not advance its epoch".into());
                    }
                } else if *reconnected != (*connection_epoch > 1) {
                    return Err("a first connection has contradictory reconnect provenance".into());
                }
                connected.insert((record.session_id, *connection_epoch));
            }
            SessionOutcome::RunEnded { failure } => {
                if !ended.insert(record.session_id) {
                    return Err("a session completes twice".into());
                }
                if failure.is_some() {
                    return Err("a completed capture contains a failed run".into());
                }
            }
            SessionOutcome::ConnectionEnded { .. } => {}
            SessionOutcome::SubscriptionHealthy { connection_epoch }
            | SessionOutcome::SubscriptionFailure {
                connection_epoch, ..
            }
            | SessionOutcome::PingSent { connection_epoch }
            | SessionOutcome::PongReceived { connection_epoch }
            | SessionOutcome::RateLimitedClose {
                connection_epoch, ..
            } => {
                if !connected.contains(&(record.session_id, *connection_epoch)) {
                    return Err("a control outcome lacks a recorded connected epoch".into());
                }
            }
        }
    }
    if ended != assignments.keys().copied().collect() {
        return Err("a completed capture has an uncompleted session".into());
    }
    let mut session_counts = BTreeMap::new();
    let mut frame_epochs = BTreeMap::new();
    let mut frames = Vec::with_capacity(payloads.len());
    for (index, (payload, record)) in payloads.into_iter().zip(&records).enumerate() {
        let assignment = assignments
            .get(&record.session_id)
            .ok_or("a frame names an unrequested session")?;
        if usize::try_from(record.index)? != index
            || record.route != assignment.route
            || !connected.contains(&(record.session_id, record.connection_epoch))
        {
            return Err(
                format!("frame {index} lacks ordered route and connection provenance").into(),
            );
        }
        let count = session_counts.entry(record.session_id).or_insert(0_u64);
        if record.session_frame_index != *count {
            return Err(format!("frame {index} has a discontinuous session index").into());
        }
        *count = count.checked_add(1).ok_or("session frame count overflow")?;
        if frame_epochs
            .insert(record.session_id, record.connection_epoch)
            .is_some_and(|previous| previous > record.connection_epoch)
        {
            return Err(format!("frame {index} moves its session epoch backwards").into());
        }
        if let Some(detail) = &record.receive_failure {
            return Err(format!("frame {index} records a receive failure: {detail}").into());
        }
        let receive: v1::Timestamp = decode_message(
            record
                .receive_timestamp
                .as_deref()
                .ok_or_else(|| format!("frame {index} has no receive timestamp"))?,
        )?;
        receive.validate_contract()?;
        if receive.kind() != v1::TimestampKind::Receive {
            return Err(format!("frame {index} carries a non-receive timestamp").into());
        }
        frames.push(Frame {
            payload,
            connection: (record.session_id, record.connection_epoch),
            receive,
        });
    }
    let start_ms = manifest
        .start_ms
        .ok_or("a completed capture has no observation start")?;
    let elapsed_ns: u128 = manifest
        .elapsed_ns
        .as_deref()
        .ok_or("a completed capture has no monotonic elapsed duration")?
        .parse()?;
    if elapsed_ns < u128::from(manifest.requested_duration_seconds) * 1_000_000_000 {
        return Err("a completed capture stopped before its monotonic deadline".into());
    }
    let mut catalogs = Vec::new();
    let mut catalog_time = None;
    for response in &manifest.catalogs {
        if (200..300).contains(&response.status) {
            catalogs.push(std::fs::read(evidence_path(directory, &response.file)?)?);
            catalog_time = Some(decode_message::<v1::Timestamp>(&response.observed_at)?);
        }
    }
    if catalogs.is_empty() {
        return Err("a completed capture has no successful raw catalog response".into());
    }
    let mut demand = Vec::with_capacity(manifest.feeds.len());
    for request in &manifest.feeds {
        let feed: v1::FeedKey = decode_message(&request.feed_key)?;
        feed.validate_contract()?;
        if request.family != feed.family().as_str_name() {
            return Err("a feed request's family disagrees with its contract identity".into());
        }
        match (request.session_id, &request.topic, &request.mapping_failure) {
            (Some(id), Some(topic), None) => {
                if !assignments
                    .get(&id)
                    .is_some_and(|session| session.topics.contains(topic))
                {
                    return Err("a feed topic is absent from its assigned session".into());
                }
            }
            (None, None, Some(_)) => {}
            _ => return Err("a feed request has incomplete topic provenance".into()),
        }
        demand.push(feed);
    }
    Ok(Corpus {
        directory: directory.to_owned(),
        venue,
        market,
        symbols: manifest.symbols,
        start_ms,
        end_ms: manifest.end_ms,
        frames,
        per_stream: manifest.per_stream,
        recorded_demand: Some(demand),
        catalogs,
        catalog_time,
        kind: if session_capture {
            CorpusKind::VersionedV2
        } else {
            CorpusKind::Versioned
        },
    })
}
