//! Retain private venue frames and authenticated REST answers without credentials.
//!
//! The capture runs EXI's native private connector and venue execution adapter.
//! Loopback relays forward their exact traffic to the configured production
//! origins. They learn authentication values from outbound traffic and refuse
//! to retain a frame, response, or manifest containing one of those values.

use exi_capture::capture_format::{file_digest, Completion, FileDigest};
use exi_contract::v1;
use exi_gateway::{
    capture_rest_share_from_settings, ExiConfig, RestAuthority, RestShare, SafetyReservations,
};
use exi_venues::clock::epoch_ms_now;
use exi_venues::venue::capture_privacy::{contains_account_identifier, normalized_key};
use exi_venues::venue::execution_seam::{RecordedOrderIdentities, VenueExecution, VenueFuture};
use exi_venues::venue::format_venue_decimal;
use exi_venues::venue::language::{CallScope, ExecutionCall, ExecutionReply, MutationDispatch};
use exi_venues::venue::private_runner::{PrivateSource, PrivateSourceEvent};
use exi_venues::{venue_registry, VenueEndpoints};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_hdr_async, connect_async};
use url::Url;

type Fallible<T> = Result<T, Box<dyn Error + Send + Sync>>;

const PRIVATE_SCHEMA: &str = "exi-private-capture/1";
const REST_PROBE_INTERVAL: Duration = Duration::from_secs(6);
const NO_RUNNING_EXI_CONFIRMATION: &str = "no running EXI serves this account";
const NO_RUNNING_EXI_REASON: &str = "Binance gives every session for an account the same listen key, and the connector deletes it on shutdown";

/// Whether a live capture needs the operator's confirmation that no running
/// EXI serves the account. Only Binance shares one private session per
/// account; Bybit authenticates each private connection by itself, so a Bybit
/// capture leaves a running EXI's private stream alone.
fn needs_no_running_exi(venue: v1::ExiVenue) -> bool {
    venue == v1::ExiVenue::Binance
}

struct Arguments {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    account_uid: String,
    credentials: PathBuf,
    /// The order cycle to capture; absent in a read-only capture, which
    /// therefore has no order call to send.
    order: Option<OrderArguments>,
    seconds: u64,
    output: PathBuf,
    revision: String,
    egress_ip: IpAddr,
    assets: Vec<String>,
    dry_run: bool,
}

/// The post-only limit buy the capture places, edits and cancels.
struct OrderArguments {
    instrument: String,
    quantity: v1::ExactDecimal,
    amended_quantity: v1::ExactDecimal,
    price: v1::ExactDecimal,
    amended_price: v1::ExactDecimal,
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
        let account_uid = take("--account-uid")?;
        let credentials = PathBuf::from(take("--credentials")?);
        let read_only: bool = match take("--read-only") {
            Ok(value) => value
                .parse()
                .map_err(|_| "--read-only must be true or false")?,
            Err(_) => false,
        };
        // A read-only capture takes no order option; one given anyway stays in
        // `fields` and refuses the capture below.
        let order = if read_only {
            None
        } else {
            Some(OrderArguments {
                instrument: take("--instrument")?,
                quantity: exi_contract::parse_exact_decimal_token(take("--quantity")?.as_bytes())?,
                amended_quantity: exi_contract::parse_exact_decimal_token(
                    take("--amended-quantity")?.as_bytes(),
                )?,
                price: exi_contract::parse_exact_decimal_token(take("--price")?.as_bytes())?,
                amended_price: exi_contract::parse_exact_decimal_token(
                    take("--amended-price")?.as_bytes(),
                )?,
            })
        };
        let seconds = take("--seconds")?.parse()?;
        let output = PathBuf::from(take("--output")?);
        let revision = take("--revision")?;
        let egress_ip: IpAddr = take("--egress-ip")?.parse()?;
        let dry_run = fields
            .remove("--dry-run")
            .and_then(|value| value.parse().ok())
            .unwrap_or(true);
        let no_running_exi_confirmation = fields.remove("--no-running-exi-confirmation");
        let assets = fields
            .remove("--assets")
            .unwrap_or_else(|| "USDT".to_owned())
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        if !dry_run
            && needs_no_running_exi(venue)
            && no_running_exi_confirmation.as_deref() != Some(NO_RUNNING_EXI_CONFIRMATION)
        {
            return Err(format!(
                "live private capture requires --no-running-exi-confirmation \"{NO_RUNNING_EXI_CONFIRMATION}\": {NO_RUNNING_EXI_REASON}"
            )
            .into());
        }
        if !fields.is_empty()
            || account_uid.trim().is_empty()
            || seconds == 0
            || order
                .as_ref()
                .is_some_and(|order| order.instrument.trim().is_empty())
            || egress_ip.is_unspecified()
            || assets.is_empty()
            || !matches!(revision.len(), 40 | 64)
            || !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
            || output.exists()
        {
            return Err("invalid private capture identity".into());
        }
        Ok(Self {
            venue,
            market,
            account_uid,
            credentials,
            order,
            seconds,
            output,
            revision,
            egress_ip,
            assets,
            dry_run,
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialFile {
    api_key: String,
    api_secret: String,
    api_passphrase: Option<String>,
    account_uid: Option<String>,
    futures_api_key: Option<String>,
    futures_api_secret: Option<String>,
}

impl CredentialFile {
    fn read(path: &Path) -> Fallible<Self> {
        let unreadable = || format!("{} could not be read as credentials", path.display());
        let bytes = std::fs::read(path).map_err(|_| unreadable())?;
        let value: Self = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
        if value.api_key.trim().is_empty()
            || value.api_secret.is_empty()
            || value
                .api_passphrase
                .as_ref()
                .is_some_and(|secret| secret.is_empty())
            || value
                .futures_api_key
                .as_ref()
                .is_some_and(|secret| secret.trim().is_empty())
            || value
                .futures_api_secret
                .as_ref()
                .is_some_and(|secret| secret.is_empty())
        {
            return Err(unreadable().into());
        }
        Ok(value)
    }

    fn material(&self) -> v1::CredentialMaterial {
        v1::CredentialMaterial {
            api_key: self.api_key.clone(),
            api_secret: self.api_secret.clone(),
            api_passphrase: self.api_passphrase.clone(),
            account_uid: self.account_uid.clone(),
            futures_api_key: self.futures_api_key.clone(),
            futures_api_secret: self.futures_api_secret.clone(),
        }
    }
}

#[derive(Default)]
struct SensitiveValues {
    values: Vec<Vec<u8>>,
    account_uids: Vec<Vec<u8>>,
}

impl SensitiveValues {
    fn remember(&mut self, value: &str) {
        let bytes = value.as_bytes();
        if !bytes.is_empty() && !self.values.iter().any(|known| known == bytes) {
            self.values.push(bytes.to_vec());
        }
    }

    fn remember_account_uid(&mut self, value: &str) {
        let bytes = value.as_bytes();
        if !bytes.is_empty() && !self.account_uids.iter().any(|known| known == bytes) {
            self.account_uids.push(bytes.to_vec());
        }
    }

    fn classify(&self, bytes: &[u8]) -> Option<SensitiveContent> {
        if contains_account_identifier(bytes)
            || json_contains_account_uid(bytes, &self.account_uids)
        {
            return Some(SensitiveContent::AccountIdentifier);
        }
        if contains_session_token(bytes) {
            return Some(SensitiveContent::SessionToken);
        }
        if self.values.iter().any(|secret| {
            secret.len() <= bytes.len()
                && bytes
                    .windows(secret.len())
                    .any(|candidate| candidate == secret)
        }) || contains_named_secret(bytes)
        {
            return Some(SensitiveContent::CredentialMaterial);
        }
        None
    }

    fn contains(&self, bytes: &[u8]) -> bool {
        self.classify(bytes).is_some()
    }
}

#[derive(Clone, Copy)]
enum SensitiveContent {
    AccountIdentifier,
    CredentialMaterial,
    SessionToken,
}

impl SensitiveContent {
    const fn manifest_reason(self) -> &'static str {
        match self {
            Self::AccountIdentifier => "account_identifier",
            Self::CredentialMaterial => "credential_material",
            Self::SessionToken => "session_token",
        }
    }
}

fn sensitive_key(key: &str) -> bool {
    let key = normalized_key(key);
    key.contains("apikey")
        || key.contains("accesskey")
        || key.contains("secret")
        || key.contains("privatekey")
        || key.contains("passphrase")
        || key.contains("signature")
        || key.ends_with("sign")
        || key.contains("listenkey")
        || key.ends_with("token")
        || key == "authorization"
}

fn session_token_key(key: &str) -> bool {
    let key = normalized_key(key);
    key.contains("listenkey") || key.ends_with("token")
}

fn json_has_named_secret(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            (sensitive_key(key) && value.as_str().is_some_and(|value| !value.is_empty()))
                || json_has_named_secret(value)
        }),
        Value::Array(items) => items.iter().any(json_has_named_secret),
        _ => false,
    }
}

fn contains_named_secret(bytes: &[u8]) -> bool {
    if serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|value| json_has_named_secret(&value))
    {
        return true;
    }
    url::form_urlencoded::parse(bytes).any(|(key, value)| sensitive_key(&key) && !value.is_empty())
}

fn json_contains_account_uid(bytes: &[u8], account_uids: &[Vec<u8>]) -> bool {
    fn contains(value: &Value, account_uids: &[Vec<u8>]) -> bool {
        match value {
            Value::String(value) => account_uids
                .iter()
                .any(|account_uid| account_uid.as_slice() == value.as_bytes()),
            Value::Number(value) => {
                let value = value.to_string();
                account_uids
                    .iter()
                    .any(|account_uid| account_uid.as_slice() == value.as_bytes())
            }
            Value::Object(fields) => fields.values().any(|value| contains(value, account_uids)),
            Value::Array(items) => items.iter().any(|value| contains(value, account_uids)),
            _ => false,
        }
    }

    serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|value| contains(&value, account_uids))
}

fn json_has_session_token(value: &Value) -> bool {
    match value {
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            (session_token_key(key) && value.as_str().is_some_and(|value| !value.is_empty()))
                || json_has_session_token(value)
        }),
        Value::Array(items) => items.iter().any(json_has_session_token),
        _ => false,
    }
}

fn contains_session_token(bytes: &[u8]) -> bool {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|value| json_has_session_token(&value))
}

fn remember_json_secrets(value: &Value, sensitive: &mut SensitiveValues) {
    match value {
        Value::Object(fields) => {
            for (key, value) in fields {
                if sensitive_key(key) {
                    if let Some(value) = value.as_str() {
                        sensitive.remember(value);
                    }
                }
                remember_json_secrets(value, sensitive);
            }
            if fields.get("op").and_then(Value::as_str) == Some("auth") {
                if let Some(arguments) = fields.get("args").and_then(Value::as_array) {
                    for value in arguments.iter().filter_map(Value::as_str) {
                        sensitive.remember(value);
                    }
                }
            }
        }
        Value::Array(items) => {
            for value in items {
                remember_json_secrets(value, sensitive);
            }
        }
        _ => {}
    }
}

fn remember_request_secrets(
    target: &str,
    headers: &[(String, String)],
    body: &[u8],
    sensitive: &Arc<Mutex<SensitiveValues>>,
) -> Fallible<()> {
    let mut sensitive = sensitive
        .lock()
        .map_err(|_| "private capture credential filter is unavailable")?;
    if let Ok(url) = Url::parse(&format!("http://capture.invalid{target}")) {
        for (key, value) in url.query_pairs() {
            if sensitive_key(&key) {
                sensitive.remember(&value);
            }
        }
        let segments = url
            .path_segments()
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if segments.len() >= 2 && segments[segments.len() - 2] == "ws" {
            sensitive.remember(segments[segments.len() - 1]);
        }
    }
    for (key, value) in headers {
        if sensitive_key(key) {
            sensitive.remember(value);
            if normalized_key(key) == "authorization" {
                if let Some((_, credential)) = value.split_once(' ') {
                    sensitive.remember(credential.trim());
                }
            }
        }
    }
    if let Ok(value) = serde_json::from_slice::<Value>(body) {
        remember_json_secrets(&value, &mut sensitive);
    }
    for (key, value) in url::form_urlencoded::parse(body) {
        if sensitive_key(&key) {
            sensitive.remember(&value);
        }
    }
    Ok(())
}

fn remember_ws_message(message: &Message, sensitive: &Arc<Mutex<SensitiveValues>>) -> Fallible<()> {
    let bytes = match message {
        Message::Text(value) => value.as_bytes(),
        Message::Binary(value) => value.as_ref(),
        _ => return Ok(()),
    };
    let mut sensitive = sensitive
        .lock()
        .map_err(|_| "private capture credential filter is unavailable")?;
    if let Ok(value) = serde_json::from_slice::<Value>(bytes) {
        remember_json_secrets(&value, &mut sensitive);
    }
    Ok(())
}

fn remember_response_secrets(body: &[u8], sensitive: &Arc<Mutex<SensitiveValues>>) -> Fallible<()> {
    let Some(value) = serde_json::from_slice::<Value>(body).ok() else {
        return Ok(());
    };
    let mut sensitive = sensitive
        .lock()
        .map_err(|_| "private capture credential filter is unavailable")?;
    remember_json_secrets(&value, &mut sensitive);
    Ok(())
}

struct Store {
    directory: PathBuf,
    sensitive: Arc<Mutex<SensitiveValues>>,
    next: BTreeMap<&'static str, u32>,
    files: BTreeMap<String, FileDigest>,
}

enum StoreWrite {
    Retained(String),
    Omitted(SensitiveContent),
}

impl Store {
    fn write(&mut self, group: &'static str, body: &[u8]) -> Fallible<StoreWrite> {
        if let Some(content) = self
            .sensitive
            .lock()
            .map_err(|_| "private capture credential filter is unavailable")?
            .classify(body)
        {
            return Ok(StoreWrite::Omitted(content));
        }
        let index = self.next.entry(group).or_default();
        let file = format!("{group}/{index:04}.body");
        *index = index
            .checked_add(1)
            .ok_or("private capture index exhausted")?;
        std::fs::create_dir_all(self.directory.join(group))?;
        let path = self.directory.join(&file);
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        output.write_all(body)?;
        output.sync_all()?;
        let digest = file_digest(&path).map_err(|error| io::Error::other(error.to_string()))?;
        self.files.insert(file.clone(), digest);
        Ok(StoreWrite::Retained(file))
    }
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
struct PrivateManifest {
    private_schema: String,
    source_revision: String,
    venue: String,
    market: String,
    egress_ip: String,
    /// The capture read the account snapshot and balances only and built no
    /// order call.
    read_only: bool,
    requested_duration_seconds: u64,
    start_ms: i64,
    end_ms: i64,
    completion: Completion,
    stop_detail: String,
    sensitive_refusals: u32,
    files: BTreeMap<String, FileDigest>,
    frames: Vec<PrivateFrameRecord>,
    rest: Vec<PrivateRestRecord>,
    reads: Vec<ReadRecord>,
    sessions: Vec<PrivateSessionRecord>,
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
struct PrivateFrameRecord {
    index: u32,
    file: String,
    source: String,
    wallet: String,
    markets: Vec<String>,
    generation: u64,
    received_at_ms: i64,
    authoritative_fill_file: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(deny_unknown_fields)]
struct PrivateRestRecord {
    index: u32,
    operation: String,
    origin: String,
    method: String,
    path: String,
    outcome: String,
    status: Option<u16>,
    observed_at_ms: Option<i64>,
    file: Option<String>,
    body_omitted_reason: Option<String>,
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
struct ReadRecord {
    operation: String,
    outcome: String,
}

#[derive(Serialize)]
#[serde(deny_unknown_fields)]
struct PrivateSessionRecord {
    source: String,
    generation: Option<u64>,
    event: String,
}

struct RelayState {
    store: Arc<Mutex<Store>>,
    sensitive: Arc<Mutex<SensitiveValues>>,
    records: Mutex<Vec<PrivateRestRecord>>,
    rest_connections: Mutex<Vec<JoinHandle<()>>>,
    operation: Mutex<String>,
    failure: Mutex<Option<&'static str>>,
    throttled: AtomicBool,
    rest_pacing: AsyncMutex<Option<tokio::time::Instant>>,
}

impl RelayState {
    fn fail(&self, detail: &'static str) {
        if let Ok(mut failure) = self.failure.lock() {
            failure.get_or_insert(detail);
        }
    }

    fn operation(&self) -> String {
        self.operation
            .lock()
            .expect("the private REST operation lock cannot be poisoned")
            .clone()
    }

    async fn wait_before_request(&self) {
        let mut pacing = self.rest_pacing.lock().await;
        if let Some(previous) = *pacing {
            tokio::time::sleep_until(previous + REST_PROBE_INTERVAL).await;
        }
        *pacing = Some(tokio::time::Instant::now());
    }

    async fn observe_request(&self) {
        *self.rest_pacing.lock().await = Some(tokio::time::Instant::now());
    }
}

fn account_read_operation(operation: &str) -> bool {
    operation == v1::ExecutionOperation::AccountSnapshot.as_str_name()
        || operation == v1::ExecutionOperation::Balances.as_str_name()
}

fn framing(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "content-length" | "transfer-encoding" | "connection" | "keep-alive" | "host"
    )
}

fn record_rest_exchange(
    relay: &RelayState,
    operation: String,
    origin: &'static str,
    request: &HttpRequest,
    status: Option<u16>,
    file: Option<String>,
    body_omitted_reason: Option<String>,
) {
    if let Ok(mut records) = relay.records.lock() {
        let index = u32::try_from(records.len())
            .expect("a private capture cannot exhaust its REST record identity");
        let path = Url::parse(&format!("http://capture.invalid{}", request.target))
            .expect("the forwarded private REST target was already parsed")
            .path()
            .to_owned();
        let observed_at_ms = match epoch_ms_now() {
            Ok(observed_at_ms) => Some(observed_at_ms),
            Err(_) => {
                relay.fail("private REST observation clock failed");
                None
            }
        };
        records.push(PrivateRestRecord {
            index,
            operation,
            origin: origin.to_owned(),
            method: request.method.clone(),
            path,
            outcome: if status.is_some() {
                "answered".to_owned()
            } else {
                "unanswered".to_owned()
            },
            status,
            observed_at_ms,
            file,
            body_omitted_reason,
        });
    } else {
        relay.fail("private REST record is unavailable");
    }
}

struct HttpRequest {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

async fn read_http_request(stream: &mut TcpStream) -> io::Result<Option<HttpRequest>> {
    let mut request = Vec::new();
    let mut buffer = [0_u8; 8192];
    let header_end = loop {
        if let Some(position) = request.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Ok(None);
        }
        request.extend_from_slice(&buffer[..count]);
    };
    let head = std::str::from_utf8(&request[..header_end]).map_err(io::Error::other)?;
    let mut lines = head.split("\r\n");
    let mut first = lines
        .next()
        .ok_or_else(|| io::Error::other("private REST request has no request line"))?
        .split_whitespace();
    let method = first
        .next()
        .ok_or_else(|| io::Error::other("private REST request has no method"))?
        .to_owned();
    let target = first
        .next()
        .ok_or_else(|| io::Error::other("private REST request has no target"))?
        .to_owned();
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
        .collect::<Vec<_>>();
    let content_length = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .map(|(_, value)| value.parse::<usize>())
        .transpose()
        .map_err(io::Error::other)?
        .unwrap_or_default();
    let body_end = header_end
        .checked_add(content_length)
        .ok_or_else(|| io::Error::other("private REST request size overflow"))?;
    while request.len() < body_end {
        let count = stream.read(&mut buffer).await?;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "private REST request body ended early",
            ));
        }
        request.extend_from_slice(&buffer[..count]);
    }
    Ok(Some(HttpRequest {
        method,
        target,
        headers,
        body: request[header_end..body_end].to_vec(),
    }))
}

fn forwarded_url(upstream: &Url, target: &str) -> Fallible<Url> {
    let requested = Url::parse(&format!("http://capture.invalid{target}"))?;
    let mut forwarded = upstream.clone();
    forwarded.set_path(requested.path());
    forwarded.set_query(requested.query());
    Ok(forwarded)
}

async fn relay_rest_connection(
    mut stream: TcpStream,
    origin: &'static str,
    upstream: Url,
    client: reqwest::Client,
    relay: Arc<RelayState>,
) -> io::Result<()> {
    let Some(mut request) = read_http_request(&mut stream).await? else {
        return Ok(());
    };
    let operation = relay.operation();
    if remember_request_secrets(
        &request.target,
        &request.headers,
        &request.body,
        &relay.sensitive,
    )
    .is_err()
    {
        relay.fail("credential filter failed");
        return Ok(());
    }
    relay.observe_request().await;
    let url = match forwarded_url(&upstream, &request.target) {
        Ok(url) => url,
        Err(_) => {
            relay.fail("private REST relay received an invalid target");
            return Ok(());
        }
    };
    let method = match reqwest::Method::from_bytes(request.method.as_bytes()) {
        Ok(method) => method,
        Err(_) => {
            relay.fail("private REST relay received an invalid method");
            return Ok(());
        }
    };
    let mut forwarded = client
        .request(method, url)
        .body(std::mem::take(&mut request.body));
    for (name, value) in &request.headers {
        if !framing(name) {
            forwarded = forwarded.header(name.as_str(), value.as_str());
        }
    }
    let (mut adapter_read, mut adapter_write) = stream.into_split();
    let upstream = async {
        let response = forwarded
            .send()
            .await
            .map_err(|_| "private REST upstream request failed")?;
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    String::from_utf8_lossy(value.as_bytes()).into_owned(),
                )
            })
            .collect::<Vec<_>>();
        let body = response
            .bytes()
            .await
            .map_err(|_| "private REST upstream answer failed")?
            .to_vec();
        Ok::<_, &'static str>((status, headers, body))
    };
    let mut discarded = Vec::new();
    let adapter_closed = adapter_read.read_to_end(&mut discarded);
    tokio::pin!(upstream);
    tokio::pin!(adapter_closed);
    let (status, headers, body) = tokio::select! {
        result = &mut upstream => match result {
            Ok(answer) => answer,
            Err(detail) => {
                relay.fail(detail);
                record_rest_exchange(
                    &relay,
                    operation,
                    origin,
                    &request,
                    None,
                    None,
                    None,
                );
                let response = b"HTTP/1.1 502 Relay\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                adapter_write.write_all(response).await?;
                return adapter_write.shutdown().await;
            }
        },
        _ = &mut adapter_closed => {
            relay.fail("private REST upstream request was unanswered");
            record_rest_exchange(
                &relay,
                operation,
                origin,
                &request,
                None,
                None,
                None,
            );
            return Ok(());
        }
    };
    if matches!(status, 418 | 429) {
        relay.throttled.store(true, Ordering::Release);
    }
    if remember_response_secrets(&body, &relay.sensitive).is_err() {
        relay.fail("credential filter failed");
        return Ok(());
    }
    let mut answer = format!("HTTP/1.1 {status} Relay\r\n");
    for (name, value) in headers.iter().filter(|(name, _)| !framing(name)) {
        answer.push_str(&format!("{name}: {value}\r\n"));
    }
    answer.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    ));
    let forward_result = async {
        adapter_write.write_all(answer.as_bytes()).await?;
        adapter_write.write_all(&body).await?;
        adapter_write.shutdown().await
    }
    .await;
    let retained = match relay.store.lock() {
        Ok(mut store) => match store.write("responses", &body) {
            Ok(retained) => Some(retained),
            Err(_) => {
                relay.fail("private REST answer could not be retained");
                None
            }
        },
        Err(_) => {
            relay.fail("private capture store is unavailable");
            None
        }
    };
    let (file, body_omitted_reason) = match retained {
        Some(StoreWrite::Retained(file)) => (Some(file), None),
        Some(StoreWrite::Omitted(content)) => {
            match content {
                SensitiveContent::AccountIdentifier if account_read_operation(&operation) => {}
                SensitiveContent::SessionToken => {}
                SensitiveContent::AccountIdentifier => {
                    relay.fail("a private REST answer contained an account identifier");
                }
                SensitiveContent::CredentialMaterial => {
                    relay.fail("a private REST answer contained credential material");
                }
            }
            (None, Some(content.manifest_reason().to_owned()))
        }
        None => (None, None),
    };
    record_rest_exchange(
        &relay,
        operation,
        origin,
        &request,
        Some(status),
        file,
        body_omitted_reason,
    );
    forward_result
}

fn local_endpoint(upstream: &Url, scheme: &str, port: u16) -> Fallible<Url> {
    let mut endpoint = upstream.clone();
    endpoint
        .set_scheme(scheme)
        .map_err(|_| "capture relay scheme is invalid")?;
    endpoint
        .set_host(Some("127.0.0.1"))
        .map_err(|_| "capture relay host is invalid")?;
    endpoint
        .set_port(Some(port))
        .map_err(|_| "capture relay port is invalid")?;
    Ok(endpoint)
}

async fn start_rest_relay(
    origin: &'static str,
    upstream: Url,
    relay: Arc<RelayState>,
) -> Fallible<(Url, JoinHandle<()>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let endpoint = local_endpoint(&upstream, "http", listener.local_addr()?.port())?;
    let client = reqwest::Client::builder().no_proxy().build()?;
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let upstream = upstream.clone();
            let client = client.clone();
            let connection_relay = Arc::clone(&relay);
            let task = tokio::spawn(async move {
                if relay_rest_connection(
                    stream,
                    origin,
                    upstream,
                    client,
                    Arc::clone(&connection_relay),
                )
                .await
                .is_err()
                {
                    connection_relay.fail("private REST relay connection failed");
                }
            });
            relay
                .rest_connections
                .lock()
                .expect("the private REST connection list cannot be poisoned")
                .push(task);
        }
    });
    Ok((endpoint, task))
}

async fn relay_ws_connection(
    stream: TcpStream,
    upstream: Url,
    sensitive: Arc<Mutex<SensitiveValues>>,
) -> Fallible<()> {
    let target = Arc::new(Mutex::new(None::<String>));
    let observed_target = Arc::clone(&target);
    let client = accept_hdr_async(stream, move |request: &Request, response: Response| {
        if let Ok(mut target) = observed_target.lock() {
            *target = Some(request.uri().to_string());
        }
        Ok(response)
    })
    .await?;
    let target = target
        .lock()
        .map_err(|_| "private WebSocket relay target is unavailable")?
        .clone()
        .ok_or("private WebSocket relay received no target")?;
    remember_request_secrets(&target, &[], &[], &sensitive)?;
    let upstream = forwarded_url(&upstream, &target)?;
    let (venue, _) = connect_async(upstream.as_str())
        .await
        .map_err(|_| "private WebSocket upstream connection failed")?;
    let (mut client_write, mut client_read) = client.split();
    let (mut venue_write, mut venue_read) = venue.split();
    let to_venue = async {
        while let Some(message) = client_read.next().await {
            let message = message?;
            remember_ws_message(&message, &sensitive)?;
            venue_write.send(message).await?;
        }
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    };
    let to_client = async {
        while let Some(message) = venue_read.next().await {
            client_write.send(message?).await?;
        }
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    };
    tokio::select! {
        result = to_venue => result?,
        result = to_client => result?,
    }
    Ok(())
}

async fn start_ws_relay(
    upstream: Url,
    sensitive: Arc<Mutex<SensitiveValues>>,
) -> Fallible<(Url, JoinHandle<()>)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let endpoint = local_endpoint(&upstream, "ws", listener.local_addr()?.port())?;
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let upstream = upstream.clone();
            let sensitive = Arc::clone(&sensitive);
            tokio::spawn(async move {
                let _ = relay_ws_connection(stream, upstream, sensitive).await;
            });
        }
    });
    Ok((endpoint, task))
}

async fn relay_endpoints(
    production: &VenueEndpoints,
    relay: Arc<RelayState>,
) -> Fallible<(VenueEndpoints, Vec<JoinHandle<()>>)> {
    let mut tasks = Vec::new();
    let (spot_rest, task) =
        start_rest_relay("spot", production.spot_rest.clone(), Arc::clone(&relay)).await?;
    tasks.push(task);
    let (futures_rest, task) = start_rest_relay(
        "futures",
        production.futures_rest.clone(),
        Arc::clone(&relay),
    )
    .await?;
    tasks.push(task);
    let (spot_private_ws, task) = start_ws_relay(
        production.spot_private_ws.clone(),
        Arc::clone(&relay.sensitive),
    )
    .await?;
    tasks.push(task);
    let futures_private_ws = if production.futures_private_ws == production.spot_private_ws {
        spot_private_ws.clone()
    } else {
        let (endpoint, task) = start_ws_relay(
            production.futures_private_ws.clone(),
            Arc::clone(&relay.sensitive),
        )
        .await?;
        tasks.push(task);
        endpoint
    };
    Ok((
        VenueEndpoints {
            spot_rest,
            futures_rest,
            spot_private_ws,
            futures_private_ws,
            spot_public_ws: production.spot_public_ws.clone(),
            futures_public_ws: production.futures_public_ws.clone(),
            spot_business_ws: production.spot_business_ws.clone(),
            futures_business_ws: production.futures_business_ws.clone(),
        },
        tasks,
    ))
}

struct EmptyRecordedOrders;

impl RecordedOrderIdentities for EmptyRecordedOrders {
    fn client_order_ids<'a>(
        &'a self,
        _scope: &'a v1::ExecutionAccountScope,
        _instrument: &'a v1::InstrumentIdentity,
        _exchange_order_ids: &'a [String],
    ) -> VenueFuture<'a, Result<BTreeMap<String, String>, v1::Problem>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }
}

fn account_scope(
    account: &v1::AccountIdentity,
    market: v1::MarketType,
) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: if market == v1::MarketType::Spot {
            v1::WalletKind::Spot as i32
        } else {
            v1::WalletKind::Futures as i32
        },
    }
}

fn read_context(account: &v1::AccountIdentity) -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        venue_fresh: Some(true),
        whole_account: true,
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account.clone()),
            namespace: "operator".to_owned(),
        })),
    }
}

async fn execute_read(
    execution: &dyn VenueExecution,
    relay: &RelayState,
    account: &v1::AccountIdentity,
    call: ExecutionCall,
) -> ReadRecord {
    let operation = call.operation().as_str_name().to_owned();
    let context = read_context(account);
    if execution.validate(&call).is_err() {
        return ReadRecord {
            operation,
            outcome: "refused_before_venue".to_owned(),
        };
    }
    let mut fill_history = None;
    let recorded_orders = EmptyRecordedOrders;
    relay.wait_before_request().await;
    let result = execution
        .execute(
            CallScope::new("private-capture", None)
                .with_execution_context(context.context.as_deref()),
            account,
            &call,
            None,
            &mut fill_history,
            &recorded_orders,
        )
        .await;
    ReadRecord {
        operation,
        outcome: if result.is_ok() {
            "answered".to_owned()
        } else {
            "refused".to_owned()
        },
    }
}

async fn account_reads(
    execution: Arc<dyn VenueExecution>,
    relay: Arc<RelayState>,
    account: v1::AccountIdentity,
    market: v1::MarketType,
    assets: Vec<String>,
    stop: &watch::Receiver<bool>,
) -> Vec<ReadRecord> {
    let scope = account_scope(&account, market);
    let calls = [
        ExecutionCall::GetAccountSnapshot(v1::GetAccountSnapshotRequest {
            context: Some(read_context(&account)),
            account_scope: Some(scope.clone()),
        }),
        ExecutionCall::GetBalances(v1::GetBalancesRequest {
            context: Some(read_context(&account)),
            account_scope: Some(scope),
            assets,
        }),
    ];
    let mut records = Vec::new();
    for call in calls {
        if relay.throttled.load(Ordering::Acquire) || *stop.borrow() {
            break;
        }
        if let Ok(mut operation) = relay.operation.lock() {
            *operation = call.operation().as_str_name().to_owned();
        }
        records.push(execute_read(execution.as_ref(), &relay, &account, call).await);
        if let Ok(mut operation) = relay.operation.lock() {
            *operation = "private_session".to_owned();
        }
    }
    records
}

#[derive(Clone)]
struct OrderProbeCalls {
    client_order_id: String,
    instrument: String,
    place: ExecutionCall,
    edit: ExecutionCall,
    cancel: ExecutionCall,
}

impl OrderProbeCalls {
    fn calls(&self) -> [&ExecutionCall; 3] {
        [&self.place, &self.edit, &self.cancel]
    }
}

fn order_probe_calls(
    args: &Arguments,
    order: &OrderArguments,
    account: &v1::AccountIdentity,
) -> Fallible<OrderProbeCalls> {
    let client_order_id = format!("exicap{}", epoch_ms_now()?);
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "operator".to_owned(),
    };
    let mutation = v1::MutationIdentity {
        command_id: client_order_id.clone(),
        namespace: Some("operator".to_owned()),
        context: Some(Box::new(context)),
    };
    let scope = account_scope(account, args.market);
    let instrument = v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            args.venue,
            args.market,
            &order.instrument,
        ),
        venue: args.venue as i32,
        market_type: args.market as i32,
        venue_symbol: order.instrument.clone(),
    };
    let selector = v1::OrderSelector {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        order_id: Some(v1::order_selector::OrderId::ClientOrderId(
            client_order_id.clone(),
        )),
    };
    Ok(OrderProbeCalls {
        client_order_id: client_order_id.clone(),
        instrument: order.instrument.clone(),
        place: ExecutionCall::PlaceOrder(v1::PlaceOrderRequest {
            mutation: Some(mutation.clone()),
            account_scope: Some(scope),
            instrument: Some(instrument),
            side: v1::OrderSide::Buy as i32,
            order_type: v1::OrderType::Limit as i32,
            size: Some(v1::OrderSize {
                size: Some(v1::order_size::Size::BaseQuantity(order.quantity.clone())),
            }),
            price: Some(order.price.clone()),
            execution_constraint: Some(v1::OrderExecutionConstraint::PostOnly as i32),
            reduce_only: false,
            position_side: v1::PositionSide::OneWay as i32,
            margin_side_effect: v1::MarginSideEffect::None as i32,
            client_order_id,
            risk_reducing_exit: None,
            margin_mode: v1::MarginMode::Unspecified as i32,
            read_back: false,
        }),
        edit: ExecutionCall::EditOrder(v1::EditOrderRequest {
            mutation: Some(mutation.clone()),
            order: Some(selector.clone()),
            price: Some(order.amended_price.clone()),
            quantity: Some(order.amended_quantity.clone()),
            read_back: false,
        }),
        cancel: ExecutionCall::CancelOrder(v1::CancelOrderRequest {
            mutation: Some(mutation),
            order: Some(selector),
        }),
    })
}

fn order_reply_succeeded(call: &ExecutionCall, reply: &ExecutionReply) -> bool {
    match (call, reply) {
        (ExecutionCall::PlaceOrder(_), ExecutionReply::PlaceOrder(result)) => matches!(
            &result.outcome,
            Some(
                v1::place_order_result::Outcome::Accepted(_)
                    | v1::place_order_result::Outcome::Acknowledged(_)
            )
        ),
        (ExecutionCall::EditOrder(_), ExecutionReply::EditOrder(result)) => matches!(
            &result.outcome,
            Some(
                v1::edit_order_result::Outcome::ObservedOrder(_)
                    | v1::edit_order_result::Outcome::Submitted(_)
            )
        ),
        (ExecutionCall::CancelOrder(_), ExecutionReply::CancelOrder(result)) => matches!(
            &result.outcome,
            Some(
                v1::cancel_order_result::Outcome::Canceled(_)
                    | v1::cancel_order_result::Outcome::Submitted(_)
            )
        ),
        _ => false,
    }
}

struct OrderCallResult {
    record: ReadRecord,
    reply: Option<ExecutionReply>,
}

async fn execute_order_call_after_wait(
    execution: &dyn VenueExecution,
    relay: &RelayState,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
) -> OrderCallResult {
    let operation = call.operation().as_str_name().to_owned();
    if let Ok(mut current) = relay.operation.lock() {
        *current = operation.clone();
    }
    let context = v1::ExecutionContext {
        account: Some(account.clone()),
        namespace: "operator".to_owned(),
    };
    let mut fill_history = None;
    let recorded_orders = EmptyRecordedOrders;
    let mutation = Some(if call.is_risk_reducing_mutation() {
        MutationDispatch::RiskReducing
    } else {
        MutationDispatch::RiskIncreasing
    });
    let result = execution
        .execute(
            CallScope::new("private-capture", None).with_execution_context(Some(&context)),
            account,
            call,
            mutation,
            &mut fill_history,
            &recorded_orders,
        )
        .await;
    if let Ok(mut current) = relay.operation.lock() {
        *current = "private_session".to_owned();
    }
    let outcome = if result
        .as_ref()
        .is_ok_and(|reply| order_reply_succeeded(call, reply))
    {
        "answered".to_owned()
    } else {
        "refused".to_owned()
    };
    OrderCallResult {
        record: ReadRecord { operation, outcome },
        reply: result.ok(),
    }
}

async fn execute_order_call(
    execution: &dyn VenueExecution,
    relay: &RelayState,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
) -> OrderCallResult {
    relay.wait_before_request().await;
    execute_order_call_after_wait(execution, relay, account, call).await
}

async fn execute_place_call(
    execution: &dyn VenueExecution,
    relay: &RelayState,
    account: &v1::AccountIdentity,
    scope: &PrivateProbeScope,
    order_calls: &OrderProbeCalls,
    stop: &watch::Receiver<bool>,
) -> Option<OrderCallResult> {
    relay.wait_before_request().await;
    if *stop.borrow() {
        return None;
    }
    println!(
        "placing order with client id {} on {} {} for instrument {}",
        order_calls.client_order_id,
        exi_contract::venue_label(scope.venue),
        exi_contract::market_label(scope.market),
        order_calls.instrument,
    );
    Some(execute_order_call_after_wait(execution, relay, account, &order_calls.place).await)
}

async fn cancel_order(
    execution: &dyn VenueExecution,
    relay: &RelayState,
    account: &v1::AccountIdentity,
    order_calls: &OrderProbeCalls,
) -> (ReadRecord, bool) {
    let cancel = execute_order_call(execution, relay, account, &order_calls.cancel).await;
    let confirmed = matches!(
        cancel.reply,
        Some(ExecutionReply::CancelOrder(v1::CancelOrderResult {
            outcome: Some(v1::cancel_order_result::Outcome::Canceled(_)),
            ..
        }))
    );
    if confirmed {
        println!(
            "cancel confirmed for client id {}",
            order_calls.client_order_id
        );
    } else {
        eprintln!(
            "an order may still rest on the account; cancel it by client id {}",
            order_calls.client_order_id
        );
    }
    (cancel.record, confirmed)
}

#[derive(Default)]
struct OrderProbeResult {
    records: Vec<ReadRecord>,
    place_attempted: bool,
    cancel_confirmed: bool,
}

struct PrivateProbeScope {
    account: v1::AccountIdentity,
    venue: v1::ExiVenue,
    market: v1::MarketType,
}

async fn private_reads_and_order_probe(
    execution: Arc<dyn VenueExecution>,
    relay: Arc<RelayState>,
    scope: PrivateProbeScope,
    assets: Vec<String>,
    order_calls: Option<OrderProbeCalls>,
    stop: watch::Receiver<bool>,
) -> OrderProbeResult {
    let account = &scope.account;
    let records = account_reads(
        Arc::clone(&execution),
        Arc::clone(&relay),
        account.clone(),
        scope.market,
        assets,
        &stop,
    )
    .await;
    let mut result = OrderProbeResult {
        records,
        ..OrderProbeResult::default()
    };
    // A read-only capture has no order call: it ends with the account reads.
    let Some(order_calls) = order_calls else {
        return result;
    };
    if relay.throttled.load(Ordering::Acquire) || *stop.borrow() {
        return result;
    }
    let Some(place) = execute_place_call(
        execution.as_ref(),
        &relay,
        account,
        &scope,
        &order_calls,
        &stop,
    )
    .await
    else {
        return result;
    };
    result.place_attempted = true;
    result.records.push(place.record);
    if !relay.throttled.load(Ordering::Acquire) && !*stop.borrow() {
        let edit = execute_order_call(execution.as_ref(), &relay, account, &order_calls.edit).await;
        result.records.push(edit.record);
    }
    let (cancel_record, cancel_confirmed) =
        cancel_order(execution.as_ref(), &relay, account, &order_calls).await;
    result.cancel_confirmed = cancel_confirmed;
    result.records.push(cancel_record);
    result
}

fn source_markets(source: PrivateSource) -> Vec<String> {
    source
        .markets
        .iter()
        .map(|market| exi_contract::market_label(*market).to_owned())
        .collect()
}

fn session_record(
    source: PrivateSource,
    generation: Option<u64>,
    event: &str,
) -> PrivateSessionRecord {
    PrivateSessionRecord {
        source: source.label.to_owned(),
        generation,
        event: event.to_owned(),
    }
}

fn retain_frame(
    manifest: &mut PrivateManifest,
    store: &Arc<Mutex<Store>>,
    source: PrivateSource,
    generation: u64,
    payload: &[u8],
    authoritative_fill: Option<&v1::FillRecord>,
    received_at_ms: i64,
) -> Fallible<bool> {
    let mut store = store
        .lock()
        .map_err(|_| "private capture store is unavailable")?;
    let file = match store.write("frames", payload)? {
        StoreWrite::Retained(file) => file,
        StoreWrite::Omitted(_) => {
            manifest.sensitive_refusals = manifest
                .sensitive_refusals
                .checked_add(1)
                .ok_or("private sensitive-refusal count exhausted")?;
            return Ok(false);
        }
    };
    let authoritative_fill_file = authoritative_fill
        .map(prost::Message::encode_to_vec)
        .map(|bytes| store.write("fills", &bytes))
        .transpose()?
        .and_then(|retained| match retained {
            StoreWrite::Retained(file) => Some(file),
            StoreWrite::Omitted(_) => None,
        });
    if authoritative_fill.is_some() && authoritative_fill_file.is_none() {
        manifest.sensitive_refusals = manifest
            .sensitive_refusals
            .checked_add(1)
            .ok_or("private sensitive-refusal count exhausted")?;
    }
    let index = u32::try_from(manifest.frames.len())?;
    manifest.frames.push(PrivateFrameRecord {
        index,
        file,
        source: source.label.to_owned(),
        wallet: source.wallet.as_str_name().to_owned(),
        markets: source_markets(source),
        generation,
        received_at_ms,
        authoritative_fill_file,
    });
    Ok(true)
}

async fn capture(
    args: &Arguments,
    share: RestShare,
    manifest: &mut PrivateManifest,
) -> Fallible<()> {
    let credential_file = CredentialFile::read(&args.credentials)?;
    let sensitive = Arc::new(Mutex::new(SensitiveValues::default()));
    {
        let mut values = sensitive
            .lock()
            .map_err(|_| "private capture credential filter is unavailable")?;
        values.remember(&credential_file.api_key);
        values.remember(&credential_file.api_secret);
        values.remember_account_uid(&args.account_uid);
        for value in [
            credential_file.api_passphrase.as_deref(),
            credential_file.futures_api_key.as_deref(),
            credential_file.futures_api_secret.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            values.remember(value);
        }
        if let Some(account_uid) = credential_file.account_uid.as_deref() {
            values.remember_account_uid(account_uid);
        }
    }
    let store = Arc::new(Mutex::new(Store {
        directory: args.output.clone(),
        sensitive: Arc::clone(&sensitive),
        next: BTreeMap::new(),
        files: BTreeMap::new(),
    }));
    let relay = Arc::new(RelayState {
        store: Arc::clone(&store),
        sensitive,
        records: Mutex::new(Vec::new()),
        rest_connections: Mutex::new(Vec::new()),
        operation: Mutex::new("private_session".to_owned()),
        failure: Mutex::new(None),
        throttled: AtomicBool::new(false),
        rest_pacing: AsyncMutex::new(None),
    });
    let public = ExiConfig::public()?;
    let mut venue_config =
        public.venue_with_material(args.venue, Some(&credential_file.material()))?;
    let production = venue_config.endpoints();
    let (endpoints, relay_tasks) = relay_endpoints(&production, Arc::clone(&relay)).await?;
    venue_config.endpoints_override = Some(endpoints);
    let account = venue_config
        .account
        .as_mut()
        .ok_or("venue credentials do not configure an account")?;
    account.account_uid.clone_from(&args.account_uid);
    let account = account.account_identity(args.venue);
    let config = ExiConfig {
        venues: vec![venue_config.clone()],
    };
    // The capture spends the share EXI's own divisor settings give it, and
    // refuses to start without the divisor: the absent default is the whole
    // per-IP limit.
    let authority = RestAuthority::with_share(
        &config.venues,
        args.egress_ip,
        std::slice::from_ref(&account),
        share,
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )?;
    let adapter = venue_registry::venue(args.venue).ok_or("venue has no adapter")?;
    let credentials = venue_config
        .credentials
        .as_ref()
        .ok_or("venue credentials are incomplete")?;
    // The capture holds no registrations, so every client order ID it decodes
    // is foreign.
    let namespaces = exi_venues::namespaces::Namespaces::default();
    let connector = adapter.private_connector(
        &venue_config,
        credentials,
        venue_config.http.client()?,
        authority.clone(),
        namespaces.clone(),
    )?;
    let execution: Arc<dyn VenueExecution> = Arc::from(adapter.execution(
        &venue_config,
        venue_config.http.client()?,
        authority,
        namespaces,
    )?);
    let sources = connector
        .sources()
        .iter()
        .copied()
        .filter(|source| source.markets.contains(&args.market))
        .collect::<Vec<_>>();
    if sources.is_empty() {
        return Err("venue has no private source for this market".into());
    }
    let order_calls = args
        .order
        .as_ref()
        .map(|order| order_probe_calls(args, order, &account))
        .transpose()?;
    for call in order_calls.iter().flat_map(OrderProbeCalls::calls) {
        execution.validate(call).map_err(|_| {
            format!(
                "{} is not supported for this capture request",
                call.operation().as_str_name()
            )
        })?;
    }
    let confirmed = if needs_no_running_exi(args.venue) {
        println!(
            "private capture precondition: {NO_RUNNING_EXI_CONFIRMATION}; {NO_RUNNING_EXI_REASON}."
        );
        format!("; operator confirmed {NO_RUNNING_EXI_CONFIRMATION}")
    } else {
        String::new()
    };
    if args.dry_run {
        for task in relay_tasks {
            task.abort();
        }
        println!(
            "dry run validated the private source and {} for {} {}; no venue request was sent",
            if order_calls.is_some() {
                "place, edit, cancel calls"
            } else {
                "the account reads; read-only, so no order call exists"
            },
            exi_contract::venue_label(args.venue),
            exi_contract::market_label(args.market),
        );
        return Ok(());
    }
    match &args.order {
        Some(order) => println!(
            "LIVE private capture on {} {} for instrument {} with quantity {} and price {}{confirmed}",
            exi_contract::venue_label(args.venue),
            exi_contract::market_label(args.market),
            order.instrument,
            format_venue_decimal(&order.quantity)?,
            format_venue_decimal(&order.price)?,
        ),
        None => println!(
            "LIVE read-only private capture on {} {}: account snapshot and balances, no order{confirmed}",
            exi_contract::venue_label(args.venue),
            exi_contract::market_label(args.market),
        ),
    }
    std::fs::create_dir(&args.output)?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (probe_stop_tx, probe_stop_rx) = watch::channel(false);
    let (events_tx, mut events_rx) = mpsc::channel(4_096);
    let mut workers = connector.spawn(
        &sources,
        account.clone(),
        "private-capture".to_owned(),
        events_tx,
        shutdown_rx,
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(args.seconds);
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let mut ready = BTreeSet::new();
    let mut reads: Option<JoinHandle<OrderProbeResult>> = None;
    let mut reads_result = None;
    let mut probe_started = false;
    let mut duration_elapsed = false;
    let mut interrupted = false;
    let mut failed = false;
    let mut stopping = false;
    let mut pending_error = None;
    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline), if !duration_elapsed => {
                duration_elapsed = true;
                stopping = true;
                probe_stop_tx.send_replace(true);
                if reads.is_none() {
                    break;
                }
            }
            _ = interrupt.recv() => {
                interrupted = true;
                duration_elapsed = true;
                stopping = true;
                probe_stop_tx.send_replace(true);
                if reads.is_none() {
                    break;
                }
            }
            _ = terminate.recv() => {
                interrupted = true;
                duration_elapsed = true;
                stopping = true;
                probe_stop_tx.send_replace(true);
                if reads.is_none() {
                    break;
                }
            }
            _ = hangup.recv() => {
                interrupted = true;
                duration_elapsed = true;
                stopping = true;
                probe_stop_tx.send_replace(true);
                if reads.is_none() {
                    break;
                }
            }
            result = async { reads.as_mut().expect("probe task exists").await }, if reads.is_some() => {
                reads_result = Some(match result {
                    Ok(records) => records,
                    Err(_) => {
                        failed = true;
                        match &order_calls {
                            Some(order_calls) => {
                                eprintln!(
                                    "order probe task failed; an order may rest on the account; attempting cancel by client id {}",
                                    order_calls.client_order_id
                                );
                                let (cancel_record, cancel_confirmed) = cancel_order(
                                    execution.as_ref(),
                                    &relay,
                                    &account,
                                    order_calls,
                                ).await;
                                OrderProbeResult {
                                    records: vec![cancel_record],
                                    place_attempted: true,
                                    cancel_confirmed,
                                }
                            }
                            None => {
                                eprintln!("account read task failed");
                                OrderProbeResult::default()
                            }
                        }
                    }
                });
                reads = None;
                if stopping {
                    break;
                }
            }
            event = events_rx.recv(), if !stopping => match event {
                Some(PrivateSourceEvent::Ready { source, generation }) => {
                    ready.insert(source.label);
                    manifest.sessions.push(session_record(source, Some(generation), "ready"));
                    if ready.len() == sources.len() && !probe_started {
                        probe_started = true;
                        reads = Some(tokio::spawn(private_reads_and_order_probe(
                            Arc::clone(&execution),
                            Arc::clone(&relay),
                            PrivateProbeScope {
                                account: account.clone(),
                                venue: args.venue,
                                market: args.market,
                            },
                            args.assets.clone(),
                            order_calls.clone(),
                            probe_stop_rx.clone(),
                        )));
                    }
                }
                Some(PrivateSourceEvent::Frame {
                    source,
                    generation,
                    payload,
                    authoritative_fill,
                    received_at_ms,
                }) => {
                    match retain_frame(
                        manifest,
                        &store,
                        source,
                        generation,
                        &payload,
                        authoritative_fill.as_deref(),
                        received_at_ms,
                    ) {
                        Ok(true) => {}
                        Ok(false) => failed = true,
                        Err(error) => {
                            pending_error = Some(error);
                            failed = true;
                            stopping = true;
                            probe_stop_tx.send_replace(true);
                            if reads.is_none() {
                                break;
                            }
                        }
                    }
                }
                Some(PrivateSourceEvent::ConnectionLost { source, generation }) => {
                    manifest.sessions.push(session_record(
                        source,
                        Some(generation),
                        "connection_lost",
                    ));
                }
                Some(PrivateSourceEvent::SourceUnavailable { source, .. }) => {
                    manifest.sessions.push(session_record(source, None, "source_unavailable"));
                    failed = true;
                }
                Some(PrivateSourceEvent::AuthenticationRefused { source, .. }) => {
                    manifest.sessions.push(session_record(source, None, "authentication_refused"));
                    failed = true;
                }
                None => {
                    failed = true;
                    stopping = true;
                    probe_stop_tx.send_replace(true);
                    if reads.is_none() {
                        break;
                    }
                }
            },
        }
    }
    if args.venue == v1::ExiVenue::Binance && args.market != v1::MarketType::Spot {
        relay.wait_before_request().await;
    }
    shutdown_tx.send_replace(true);
    while workers.join_next().await.is_some() {}
    let reads_result = reads_result.unwrap_or_default();
    failed |= reads_result.place_attempted && !reads_result.cancel_confirmed;
    manifest.reads = reads_result.records;
    for task in relay_tasks {
        task.abort();
        let _ = task.await;
    }
    let rest_connections = std::mem::take(
        &mut *relay
            .rest_connections
            .lock()
            .map_err(|_| "private REST connection list is unavailable")?,
    );
    for task in rest_connections {
        let _ = task.await;
    }
    if let Some(error) = pending_error {
        return Err(error);
    }
    manifest.rest = std::mem::take(
        &mut *relay
            .records
            .lock()
            .map_err(|_| "private REST records are unavailable")?,
    );
    manifest.sensitive_refusals = manifest
        .sensitive_refusals
        .checked_add(u32::try_from(
            manifest
                .rest
                .iter()
                .filter(|record| record.body_omitted_reason.is_some())
                .count(),
        )?)
        .ok_or("private sensitive-refusal count exhausted")?;
    let relay_failure = relay
        .failure
        .lock()
        .map_err(|_| "private relay failure state is unavailable")?
        .is_some();
    let answered = |operation: &str| {
        manifest
            .reads
            .iter()
            .any(|record| record.operation == operation && record.outcome == "answered")
    };
    let required_complete = match &args.order {
        Some(_) => [
            v1::ExecutionOperation::PlaceOrder.as_str_name(),
            v1::ExecutionOperation::EditOrder.as_str_name(),
            v1::ExecutionOperation::CancelOrder.as_str_name(),
        ]
        .into_iter()
        .all(|operation| {
            let (has_retained_answer, every_answer_retained) = manifest
                .rest
                .iter()
                .filter(|record| record.operation == operation)
                .fold((false, true), |(has_retained, all_retained), record| {
                    (
                        has_retained || record.file.is_some(),
                        all_retained && record.file.is_some(),
                    )
                });
            answered(operation) && has_retained_answer && every_answer_retained
        }),
        // A read-only capture needs both account reads answered. Its private
        // stream may stay silent, since nothing on the account changes.
        None => [
            v1::ExecutionOperation::AccountSnapshot.as_str_name(),
            v1::ExecutionOperation::Balances.as_str_name(),
        ]
        .into_iter()
        .all(answered),
    };
    failed |= relay_failure
        || ready.len() != sources.len()
        || (args.order.is_some() && manifest.frames.is_empty())
        || !manifest.rest.iter().any(|record| record.file.is_some())
        || !required_complete;
    manifest.completion = if failed {
        Completion::Failed
    } else if interrupted {
        Completion::Interrupted
    } else {
        Completion::Completed
    };
    manifest.stop_detail = if failed {
        if args.order.is_some() {
            "capture did not retain safe private frames and successful order placement, edit and cancellation answers"
        } else {
            "read-only capture did not retain answered account snapshot and balances reads"
        }
        .to_owned()
    } else if interrupted {
        "operator interrupted capture after its sources became ready".to_owned()
    } else {
        "requested capture window completed".to_owned()
    };
    manifest.files = std::mem::take(
        &mut store
            .lock()
            .map_err(|_| "private capture store is unavailable")?
            .files,
    );
    manifest.end_ms = epoch_ms_now()?;
    let manifest_bytes = toml::to_string_pretty(manifest)?.into_bytes();
    if relay
        .sensitive
        .lock()
        .map_err(|_| "private capture credential filter is unavailable")?
        .contains(&manifest_bytes)
    {
        return Err("private capture manifest contains credential material".into());
    }
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(args.output.join("manifest.toml"))?;
    output.write_all(&manifest_bytes)?;
    output.sync_all()?;
    println!(
        "{}: {} private frames, {} retained REST answers, {:?}",
        args.output.display(),
        manifest.frames.len(),
        manifest
            .rest
            .iter()
            .filter(|record| record.file.is_some())
            .count(),
        manifest.completion,
    );
    if manifest.completion == Completion::Failed {
        return Err("private capture did not complete".into());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Fallible<()> {
    let args = Arguments::read()?;
    let share = capture_rest_share_from_settings(std::env::var_os)?;
    let start_ms = epoch_ms_now()?;
    let mut manifest = PrivateManifest {
        private_schema: PRIVATE_SCHEMA.to_owned(),
        source_revision: args.revision.clone(),
        venue: exi_contract::venue_label(args.venue).to_owned(),
        market: exi_contract::market_label(args.market).to_owned(),
        egress_ip: args.egress_ip.to_string(),
        read_only: args.order.is_none(),
        requested_duration_seconds: args.seconds,
        start_ms,
        end_ms: start_ms,
        completion: Completion::Failed,
        stop_detail: "capture has not finalized".to_owned(),
        sensitive_refusals: 0,
        files: BTreeMap::new(),
        frames: Vec::new(),
        rest: Vec::new(),
        reads: Vec::new(),
        sessions: Vec::new(),
    };
    capture(&args, share, &mut manifest).await
}
