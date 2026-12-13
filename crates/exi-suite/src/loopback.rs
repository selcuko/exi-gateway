//! One loopback venue for binary, SDK and later private-path cases.
//! Market facts come from retained captures; control replies are scaffolding.

use crate::evidence::{self, Corpus, CorpusKind};
use crate::facts;
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::{self, Message};

pub(crate) struct Plan {
    venue: v1::ExiVenue,
    market: v1::MarketType,
    pub(crate) frames: BTreeMap<String, Vec<Vec<u8>>>,
    pub(crate) partial: Vec<Vec<u8>>,
    /// Text and binary frames written to EXI after each venue's handshake,
    /// on every connection. EXI counts each one it has finished with.
    pub(crate) written: AtomicU64,
    /// Venue connections that have not yet written their scripted frames.
    writing: AtomicUsize,
    pub(crate) responses: Vec<(String, u16, Vec<u8>)>,
    connections: Mutex<BTreeMap<String, usize>>,
    ws_url: String,
    controlled: bool,
    raw_frames: Vec<Vec<u8>>,
    commands: Mutex<Vec<mpsc::UnboundedSender<PlaybackCommand>>>,
    /// A binary case takes subscription replies under explicit playback control.
    pub(crate) subscriptions: Mutex<Option<mpsc::UnboundedSender<Vec<String>>>>,
    /// A binary case learns of each subscription request a controlled
    /// connection takes after its first ones, once the automatic reply is sent.
    pub(crate) observed_subscriptions: Mutex<Option<mpsc::UnboundedSender<String>>>,
    /// Every subscribe or unsubscribe control frame received per `(route, generation)`.
    pub(crate) subscription_history: Mutex<Option<mpsc::UnboundedSender<(String, usize, String)>>>,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SubscriptionReply {
    Accept,
    Refuse,
    UnattributedRefusal,
    Unsubscribe,
    Withhold,
}

/// Indices address retained frames in the requested wire order. A delay
/// precedes their delivery; drop closes the actual venue socket.
#[derive(Clone, serde::Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum PlaybackAction {
    Frames {
        indices: Vec<usize>,
        delay_ms: u64,
    },
    CorruptPrice {
        index: usize,
    },
    /// Retained Kraken futures frames with `seq` raised by `offset`, as the
    /// venue numbers a resubscription above what the connection carried.
    Renumbered {
        indices: Vec<usize>,
        offset: u64,
    },
    /// Retained OKX `books` update frame whose `prevSeqId` and `seqId` are
    /// rewritten, so a case can plant either a broken chain or a continuing
    /// post-recovery delta on the same retained book payload.
    OkxBookDelta {
        index: usize,
        prev_seq_id: u64,
        seq_id: u64,
    },
    /// Retained OKX `books` frame with `seqId` and any non-negative `prevSeqId`
    /// shifted by `offset` for resubscription recovery.
    OkxBookShifted {
        index: usize,
        offset: u64,
    },
    Subscriptions {
        reply: SubscriptionReply,
        topic: String,
    },
    Drop,
}

struct PlaybackCommand {
    action: PlaybackAction,
    sent: oneshot::Sender<()>,
}

fn is_partial(payload: &[u8]) -> bool {
    let Ok(json) = serde_json::from_slice::<Value>(payload) else {
        return false;
    };
    let Some(data) = json.get("data").and_then(Value::as_object) else {
        return false;
    };
    ["bid1Price", "ask1Price"]
        .iter()
        .filter(|name| data.contains_key(**name))
        .count()
        == 1
}

struct PlanTemplate {
    frames: BTreeMap<String, Vec<Vec<u8>>>,
    partial: Vec<Vec<u8>>,
    responses: Vec<(String, u16, Vec<u8>)>,
    raw_frames: Vec<Vec<u8>>,
}

type PlanTemplateKey = (PathBuf, i32, i32, usize);

fn cached_template(corpus: &Corpus) -> Result<Arc<PlanTemplate>, Box<dyn Error>> {
    static CACHE: OnceLock<Mutex<BTreeMap<PlanTemplateKey, Arc<PlanTemplate>>>> = OnceLock::new();
    let key = (
        corpus.directory.clone(),
        corpus.venue as i32,
        corpus.market as i32,
        corpus.frames.len(),
    );
    if let Some(template) = CACHE
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .map_err(|_| "loopback template cache poisoned")?
        .get(&key)
        .cloned()
    {
        return Ok(template);
    }
    let template = Arc::new(build_template(corpus)?);
    CACHE
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .map_err(|_| "loopback template cache poisoned")?
        .insert(key, Arc::clone(&template));
    Ok(template)
}

fn build_template(corpus: &Corpus) -> Result<PlanTemplate, Box<dyn Error>> {
    let manifest = if matches!(corpus.kind, CorpusKind::Versioned | CorpusKind::VersionedV2) {
        Some(toml::from_str::<evidence::CaptureManifest>(
            &std::fs::read_to_string(corpus.directory.join("manifest.toml"))?,
        )?)
    } else {
        None
    };
    let routes: BTreeMap<u64, &str> = manifest
        .as_ref()
        .map(|manifest| {
            manifest
                .sessions
                .iter()
                .map(|session| (session.session_id, session.route.as_str()))
                .collect()
        })
        .unwrap_or_default();
    let mut frames: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
    let mut partial = Vec::new();
    for frame in &corpus.frames {
        let parsed = serde_json::from_slice::<Value>(&frame.payload).ok();
        if let Some(json) = &parsed {
            let subject = facts::for_venue(corpus.venue)
                .ok_or("capture has no independent frame reader")?
                .binary_subject(corpus.market, json)?;
            if !subject {
                continue; // Only the requested source subjects, never stale controls.
            }
        } else if corpus.venue != v1::ExiVenue::Mexc || corpus.market != v1::MarketType::Spot {
            return Err("capture carries a transport encoding this replay does not serve".into());
        } else {
            let envelope = facts::for_venue(corpus.venue)
                .ok_or("capture has no independent frame reader")?
                .binary_envelope(corpus.market, &frame.payload)?;
            if !envelope.is_some_and(|envelope| {
                envelope
                    .families
                    .iter()
                    .any(|family| matches!(family, v1::EventFamily::Trade | v1::EventFamily::Bbo))
            }) {
                continue; // Channel-only source selection, without financial decoding.
            }
        }
        let path =
            if corpus.venue == v1::ExiVenue::Binance && corpus.market == v1::MarketType::Futures {
                // Both of this tier's subjects use Binance FuturesPublic.
                "/public/ws"
            } else if routes
                .get(&frame.connection.0)
                .is_some_and(|route| route.contains("Business"))
            {
                "/business"
            } else {
                "/public"
            };
        frames
            .entry(path.to_owned())
            .or_default()
            .push(frame.payload.clone());
        if corpus.venue == v1::ExiVenue::Bybit && is_partial(&frame.payload) {
            partial.push(frame.payload.clone());
        }
    }
    let mut catalogs = Vec::new();
    if let Some(manifest) = &manifest {
        let mut body = corpus.catalogs.iter();
        for response in &manifest.catalogs {
            if (200..300).contains(&response.status) {
                let url = url::Url::parse(&response.requested_url)?;
                let target = format!(
                    "{}{}",
                    url.path(),
                    url.query()
                        .map(|query| format!("?{query}"))
                        .unwrap_or_default()
                );
                catalogs.push((
                    target,
                    response.status,
                    body.next().ok_or("catalog body is absent")?.clone(),
                ));
            }
        }
    }
    Ok(PlanTemplate {
        frames,
        partial,
        responses: catalogs,
        raw_frames: corpus
            .frames
            .iter()
            .map(|frame| frame.payload.clone())
            .collect(),
    })
}

pub(crate) fn plan(corpus: &Corpus, port: u16, controlled: bool) -> Result<Plan, Box<dyn Error>> {
    let template = cached_template(corpus)?;
    Ok(Plan {
        venue: corpus.venue,
        market: corpus.market,
        frames: template.frames.clone(),
        partial: template.partial.clone(),
        written: AtomicU64::new(0),
        writing: AtomicUsize::new(0),
        responses: template.responses.clone(),
        connections: Mutex::new(BTreeMap::new()),
        ws_url: format!("ws://127.0.0.1:{port}/public"),
        controlled,
        raw_frames: template.raw_frames.clone(),
        commands: Mutex::new(Vec::new()),
        subscriptions: Mutex::new(None),
        observed_subscriptions: Mutex::new(None),
        subscription_history: Mutex::new(None),
    })
}

impl Plan {
    /// How many connections have supplied their first subscription set. The
    /// venue counts a connection once it has read the subscription, so this is
    /// the first point EXI's own subscription is on a live connection.
    pub(crate) fn connections(&self) -> Result<usize, Box<dyn Error>> {
        Ok(self
            .connections
            .lock()
            .map_err(|_| "connection counter poisoned")?
            .values()
            .sum())
    }

    /// Whether every connection's script has finished: none is still writing
    /// its scripted frames and, without playback control, every route that
    /// carried a connection has been replaced by EXI's reconnect.
    pub(crate) fn finished(&self) -> Result<bool, Box<dyn Error>> {
        if self.writing.load(Ordering::SeqCst) > 0 {
            return Ok(false);
        }
        Ok(self.controlled
            || self
                .connections
                .lock()
                .map_err(|_| "connection counter poisoned")?
                .values()
                .all(|generation| *generation > 1))
    }
}

pub(crate) fn controlled_origin(port: u16, rejected_port: u16, corpus: &Corpus) -> String {
    let mut document = serde_json::Map::new();
    for declaration in exi_venues::venue_registry::declarations() {
        let mut endpoints = serde_json::Map::new();
        for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
            let prefix = if market == v1::MarketType::Spot {
                "spot"
            } else {
                "futures"
            };
            let selected = declaration.venue == corpus.venue && market == corpus.market;
            let destination = if selected { port } else { rejected_port };
            endpoints.insert(
                format!("{prefix}_rest"),
                json!(format!("http://127.0.0.1:{destination}")),
            );
            endpoints.insert(
                format!("{prefix}_public_ws"),
                json!(format!("ws://127.0.0.1:{destination}/public")),
            );
            endpoints.insert(
                format!("{prefix}_business_ws"),
                json!(format!("ws://127.0.0.1:{destination}/business")),
            );
            endpoints.insert(
                format!("{prefix}_private_ws"),
                json!(format!("ws://127.0.0.1:{rejected_port}/unjudged")),
            );
        }
        document.insert(
            exi_contract::venue_label(declaration.venue).to_ascii_uppercase(),
            Value::Object(endpoints),
        );
    }
    Value::Object(document).to_string()
}

fn controls(
    venue: v1::ExiVenue,
    market: v1::MarketType,
    text: &str,
    response: Option<(SubscriptionReply, &str)>,
) -> (Vec<Message>, bool) {
    if venue == v1::ExiVenue::Okx && text == "ping" {
        return (vec![Message::text("pong".to_owned())], false);
    }
    let Ok(request) = serde_json::from_str::<Value>(text) else {
        return (Vec::new(), false);
    };
    let mut replies = Vec::new();
    let mut subscribed = false;
    match venue {
        v1::ExiVenue::Bybit => match request["op"].as_str() {
            Some("subscribe") => {
                subscribed = true;
                replies.push(json!({"success":true,"op":"subscribe","ret_msg":"","conn_id":"loopback","req_id":request["req_id"]}));
            }
            Some("ping") => replies.push(json!({"op":"pong","req_id":request["req_id"]})),
            _ => {}
        },
        v1::ExiVenue::Binance => match request["method"].as_str() {
            Some("SUBSCRIBE") => {
                subscribed = true;
                replies.push(json!({"result":null,"id":request["id"]}));
            }
            Some("SET_PROPERTY" | "UNSUBSCRIBE") => {
                replies.push(json!({"result":null,"id":request["id"]}))
            }
            _ => {}
        },
        v1::ExiVenue::Okx => match request["op"].as_str() {
            Some("subscribe") => {
                subscribed = true;
                for argument in request["args"].as_array().into_iter().flatten() {
                    replies.push(json!({"event":"subscribe","id":request["id"],"arg":argument,"connId":"loopback"}));
                }
            }
            Some("unsubscribe") => {
                for argument in request["args"].as_array().into_iter().flatten() {
                    replies.push(json!({"event":"unsubscribe","id":request["id"],"arg":argument,"connId":"loopback"}));
                }
            }
            _ => {}
        },
        v1::ExiVenue::Mexc => match request["method"].as_str() {
            Some("SUBSCRIPTION") => {
                subscribed = true;
                for topic in request["params"].as_array().into_iter().flatten() {
                    replies.push(json!({"code":0,"msg":topic}));
                }
            }
            Some(method) if method.starts_with("sub.") => {
                subscribed = true;
                replies.push(json!({"channel":format!("rs.{method}"),"data":"success"}));
            }
            Some("ping" | "PING") => replies.push(json!({"channel":"pong","msg":"PONG"})),
            _ => {}
        },
        v1::ExiVenue::Kraken if market == v1::MarketType::Spot => {
            match request["method"].as_str() {
                Some("subscribe") => {
                    subscribed = true;
                    replies.push(json!({"method":"subscribe","success":true,"req_id":request["req_id"],"result":{"channel":request["params"]["channel"],"symbol":request["params"]["symbol"][0]}}));
                }
                Some("ping") => replies.push(json!({"method":"pong","req_id":request["req_id"]})),
                _ => {}
            }
        }
        v1::ExiVenue::Kraken => {
            if request["event"] == "subscribe" {
                subscribed = true;
                replies.push(json!({"event":"subscribed","feed":request["feed"],"product_ids":request["product_ids"]}));
            } else if request["event"] == "unsubscribe" {
                replies.push(json!({"event":"unsubscribed","feed":request["feed"],"product_ids":request["product_ids"]}));
            }
        }
        v1::ExiVenue::Kucoin => match request["type"].as_str() {
            Some("subscribe") => {
                subscribed = true;
                replies.push(json!({"type":"ack","id":request["id"]}));
            }
            Some("ping") => replies.push(json!({"type":"pong","id":request["id"]})),
            _ => {}
        },
        v1::ExiVenue::Coinbase if market == v1::MarketType::Futures => match request["method"]
            .as_str()
        {
            Some("public/subscribe") => {
                subscribed = true;
                replies.push(json!({"jsonrpc":"2.0","id":request["id"],"result":request["params"]["channels"]}));
            }
            Some("public/test") => replies.push(
                json!({"jsonrpc":"2.0","id":request["id"],"result":{"version":"loopback-control"}}),
            ),
            _ => {}
        },
        v1::ExiVenue::Gateio if request["event"] == "subscribe" => {
            subscribed = true;
            replies.push(
                json!({"time":request["time"],"channel":request["channel"],"event":"subscribe",
                "payload":request["payload"],"result":{"status":"success"}}),
            );
        }
        _ => {}
    }
    if subscribed {
        if let Some((response, topic)) = response {
            replies.retain_mut(|reply| {
                let selected = match venue {
                    v1::ExiVenue::Bybit => request["args"]
                        .as_array()
                        .is_some_and(|args| args.iter().any(|arg| arg == topic)),
                    v1::ExiVenue::Okx => reply["arg"]["channel"] == topic,
                    v1::ExiVenue::Gateio => reply["channel"] == topic,
                    v1::ExiVenue::Mexc => true,
                    _ => false,
                };
                if !selected {
                    return true;
                }
                match response {
                    SubscriptionReply::Accept => {}
                    SubscriptionReply::Withhold => return false,
                    SubscriptionReply::Refuse | SubscriptionReply::UnattributedRefusal => {
                        match venue {
                            v1::ExiVenue::Bybit => {
                                reply["success"] = json!(false);
                                reply["ret_msg"] = json!("loopback subscription refused");
                            }
                            v1::ExiVenue::Okx => {
                                reply["event"] = json!("error");
                                reply["code"] = json!("60018");
                                reply["msg"] = json!("loopback subscription refused");
                            }
                            v1::ExiVenue::Gateio => {
                                reply["result"] = Value::Null;
                                reply["error"] =
                                    json!({"code":2,"message":"loopback subscription refused"});
                                if matches!(response, SubscriptionReply::UnattributedRefusal) {
                                    reply
                                        .as_object_mut()
                                        .expect("control object")
                                        .remove("payload");
                                }
                            }
                            _ => unreachable!("refusal cases name an implemented protocol"),
                        }
                    }
                    SubscriptionReply::Unsubscribe => reply["event"] = json!("unsubscribe"),
                }
                true
            });
        }
    }
    (
        replies
            .into_iter()
            .map(|reply| Message::text(reply.to_string()))
            .collect(),
        subscribed,
    )
}

fn subscription_identity(text: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    let mut request: Value = serde_json::from_str(text)?;
    let fields = request
        .as_object_mut()
        .ok_or("subscription is not an object")?;
    for transient in ["id", "req_id", "time"] {
        fields.remove(transient);
    }
    Ok(request.to_string())
}

/// The generation of a physical connection on its route. The route alone keys
/// it: the settle before data can split a subscription burst on a loaded host,
/// and a key built from that partial set would never recur, so a completed run
/// would keep counting a route EXI had already replaced. The stream judges
/// each feed's own reconnect.
fn connection_generation(
    plan: &Plan,
    route: &str,
    subscriptions: &BTreeSet<String>,
) -> Result<usize, Box<dyn Error + Send + Sync>> {
    if subscriptions.is_empty() {
        return Err("physical connection supplied no subscription subjects".into());
    }
    next_route_generation(&plan.connections, route)
}

/// Counts one physical connection on `route`.
fn next_route_generation(
    connections: &Mutex<BTreeMap<String, usize>>,
    route: &str,
) -> Result<usize, Box<dyn Error + Send + Sync>> {
    let mut connections = connections
        .lock()
        .map_err(|_| "connection counter poisoned")?;
    let count = connections.entry(route.to_owned()).or_default();
    *count += 1;
    Ok(*count)
}

async fn http_reply(
    stream: &mut TcpStream,
    status: u16,
    body: &[u8],
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let header = format!("HTTP/1.1 {status} Replay\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len());
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.shutdown().await?;
    Ok(())
}

/// The spot protocol counts controls and data in one connection sequence.
/// Missing controls are transport scaffolding, never rewritten market bytes
/// or a sequence/value oracle. Unsupported source order is refused visibly.
async fn coinbase_spot(
    mut socket: tokio_tungstenite::WebSocketStream<TcpStream>,
    frames: &[Vec<u8>],
    plan: &Plan,
    route: &str,
    writing: Writing<'_>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let first: Value = serde_json::from_slice(
        frames
            .first()
            .ok_or("spot replay has no selected raw subject")?,
    )?;
    let first_sequence = first["sequence_num"]
        .as_u64()
        .filter(|number| *number > 0)
        .ok_or("spot input has no sequence space for its missing subscription control")?;
    // EXI writes its subscription requests back to back, but a loaded host can
    // preempt it between them. A second of silence is ten times the previous
    // wait and far above the observed slowdown, so a slow subscription is read
    // rather than reported as a missing one.
    const SUBSCRIPTION_SETTLE: Duration = Duration::from_secs(1);
    let mut subscriptions = serde_json::Map::new();
    loop {
        let next = tokio::time::timeout(SUBSCRIPTION_SETTLE, socket.next()).await;
        let Ok(Some(Ok(message))) = next else {
            break;
        };
        match message {
            Message::Text(text) => {
                let request: Value = serde_json::from_str(&text)?;
                if request["type"] == "subscribe" {
                    let channel = request["channel"]
                        .as_str()
                        .ok_or("spot subscription states no channel")?;
                    subscriptions.insert(
                        channel.to_owned(),
                        request
                            .get("product_ids")
                            .cloned()
                            .unwrap_or_else(|| json!([])),
                    );
                }
            }
            Message::Ping(bytes) => socket.send(Message::Pong(bytes)).await?,
            _ => {}
        }
    }
    if subscriptions.is_empty() {
        return Err("spot client supplied no subscription".into());
    }
    let generation = connection_generation(
        plan,
        route,
        &BTreeSet::from([Value::Object(subscriptions.clone()).to_string()]),
    )?;
    send(
        &mut socket,
        plan,
        Message::text(
            json!({"channel":"subscriptions","sequence_num":first_sequence-1,
        "events":[{"subscriptions":subscriptions}]})
            .to_string(),
        ),
    )
    .await?;
    let mut next_sequence = first_sequence;
    for payload in frames {
        let json: Value = serde_json::from_slice(payload)?;
        let sequence = json["sequence_num"]
            .as_u64()
            .ok_or("spot market frame states no connection sequence")?;
        if sequence < next_sequence {
            return Err(
                "retained spot subjects do not form one monotonic connection sequence".into(),
            );
        }
        for missing in next_sequence..sequence {
            send(
                &mut socket,
                plan,
                Message::text(
                    json!({"channel":"heartbeats","sequence_num":missing,"events":[]}).to_string(),
                ),
            )
            .await?;
        }
        send(
            &mut socket,
            plan,
            Message::text(String::from_utf8(payload.clone())?),
        )
        .await?;
        next_sequence = sequence.checked_add(1).ok_or("spot sequence overflow")?;
        tokio::task::yield_now().await;
    }
    drop(writing);
    if generation == 1 {
        socket.close(None).await?;
    } else {
        while let Some(Ok(message)) = socket.next().await {
            if let Message::Ping(bytes) = message {
                socket.send(Message::Pong(bytes)).await?;
            }
        }
    }
    Ok(())
}

async fn connection(
    mut stream: TcpStream,
    plan: Arc<Plan>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut header = vec![0; 8192];
    let count = stream.peek(&mut header).await?;
    let request = std::str::from_utf8(&header[..count])?;
    let path = request
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .ok_or("HTTP target absent")?
        .to_owned();
    if !request.to_ascii_lowercase().contains("upgrade: websocket") {
        let mut request = BufReader::new(&mut stream);
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            if request.read_line(&mut line).await? == 0 {
                return Err("HTTP request ended before its headers".into());
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = value.trim().parse::<usize>()?;
                }
            }
        }
        let mut body = vec![0; content_length];
        request.read_exact(&mut body).await?;
        if path == "/__replay/state" {
            let count = plan
                .commands
                .lock()
                .map_err(|_| "playback commands poisoned")?
                .iter()
                .filter(|sender| !sender.is_closed())
                .count();
            return http_reply(
                &mut stream,
                200,
                json!({"connections": count}).to_string().as_bytes(),
            )
            .await;
        }
        if path == "/__replay" {
            let action: PlaybackAction = serde_json::from_slice(&body)?;
            if let PlaybackAction::Frames { indices, .. }
            | PlaybackAction::Renumbered { indices, .. } = &action
            {
                if indices.iter().any(|index| *index >= plan.raw_frames.len()) {
                    return http_reply(&mut stream, 400, b"frame index outside retained capture")
                        .await;
                }
            } else if let PlaybackAction::OkxBookDelta { index, .. }
            | PlaybackAction::OkxBookShifted { index, .. } = &action
            {
                if *index >= plan.raw_frames.len() {
                    return http_reply(&mut stream, 400, b"frame index outside retained capture")
                        .await;
                }
            }
            let mut acknowledgements = Vec::new();
            {
                let mut senders = plan
                    .commands
                    .lock()
                    .map_err(|_| "playback commands poisoned")?;
                senders.retain(|sender| !sender.is_closed());
                for sender in senders.iter() {
                    let (sent, acknowledgement) = oneshot::channel();
                    sender.send(PlaybackCommand {
                        action: action.clone(),
                        sent,
                    })?;
                    acknowledgements.push(acknowledgement);
                }
            }
            let count = acknowledgements.len();
            for acknowledgement in acknowledgements {
                acknowledgement.await?;
            }
            return http_reply(
                &mut stream,
                200,
                json!({"connections": count}).to_string().as_bytes(),
            )
            .await;
        }
        // Retained REST responses share this route table. Future private cases
        // can supply their documented responses here without a second server.
        if plan.venue == v1::ExiVenue::Kucoin
            && path
                .split('?')
                .next()
                .is_some_and(|path| path.ends_with("/bullet-public"))
        {
            let control = json!({"code":"200000","data":{"token":"loopback-public-control","instanceServers":[{"endpoint":plan.ws_url,"encrypt":true,"protocol":"websocket","pingInterval":5000,"pingTimeout":5000}]}}).to_string();
            return http_reply(&mut stream, 200, control.as_bytes()).await;
        }
        if let Some((_, status, body)) =
            plan.responses.iter().find(|(target, _, _)| *target == path)
        {
            return http_reply(&mut stream, *status, body).await;
        }
        return http_reply(&mut stream, 404, b"").await;
    }
    let route = path.split('?').next().ok_or("WS route absent")?.to_owned();
    let mut writing = Some(Writing::new(&plan));
    let mut socket = tokio_tungstenite::accept_async(stream).await?;
    if plan.venue == v1::ExiVenue::Coinbase && plan.market == v1::MarketType::Spot {
        return coinbase_spot(
            socket,
            plan.frames
                .get(&route)
                .ok_or("selected spot route has no raw subject")?,
            &plan,
            &route,
            writing.take().expect("a new connection is writing"),
        )
        .await;
    }
    if plan.venue == v1::ExiVenue::Kucoin {
        // The welcome is KuCoin's handshake, which EXI reads before its
        // session counts frames, so it does not count in `written`.
        socket
            .send(Message::text(json!({"type":"welcome"}).to_string()))
            .await?;
    }
    let (mut writer, mut reader) = socket.split();
    let (sender, mut replies) =
        mpsc::channel::<(Vec<Message>, Option<String>, Option<String>)>(128);
    let venue = plan.venue;
    let market = plan.market;
    let subscription_reader = plan
        .subscriptions
        .lock()
        .map_err(|_| "subscription controls poisoned")?
        .clone();
    let hold_subscriptions = subscription_reader.is_some();
    let subscription_observer = plan
        .observed_subscriptions
        .lock()
        .map_err(|_| "subscription observer poisoned")?
        .clone();
    let history_observer = plan
        .subscription_history
        .lock()
        .map_err(|_| "subscription history poisoned")?
        .clone();
    let reader_task = tokio::spawn(async move {
        while let Some(Ok(message)) = reader.next().await {
            let reply = match message {
                Message::Text(text) => {
                    let (mut messages, subscribed) = controls(venue, market, &text, None);
                    let recorded_control = (subscribed
                        || (venue == v1::ExiVenue::Okx
                            && serde_json::from_str::<Value>(&text)
                                .ok()
                                .is_some_and(|json| json["op"] == "unsubscribe")))
                    .then(|| text.to_string());
                    let identity = if subscribed {
                        if hold_subscriptions {
                            messages.clear();
                        }
                        Some(text.to_string())
                    } else {
                        None
                    };
                    (messages, identity, recorded_control)
                }
                Message::Ping(bytes) => (vec![Message::Pong(bytes)], None, None),
                _ => continue,
            };
            if sender.send(reply).await.is_err() {
                break;
            }
        }
    });
    let result = async {
        let mut subscriptions = BTreeSet::new();
        let mut requests = Vec::new();
        let mut control_history = Vec::new();
        while let Some((messages, subscribed, recorded_control)) = replies.recv().await {
            for message in messages {
                send(&mut writer, &plan, message).await?;
            }
            if let Some(control) = recorded_control {
                control_history.push(control);
            }
            if let Some(identity) = subscribed {
                subscriptions.insert(subscription_identity(&identity)?);
                requests.push(identity);
                break;
            }
        }
        // Let the remaining subscription controls arrive before data; this
        // changes no captured fact and serves no captured stale request id. It
        // does not decide the connection generation, so a burst a loaded host
        // splits after it changes only which subjects this connection listed.
        let settle = tokio::time::sleep(Duration::from_millis(100));
        tokio::pin!(settle);
        loop {
            tokio::select! {
                () = &mut settle => break,
                message = replies.recv() => if let Some((messages, identity, recorded_control)) = message {
                    if let Some(control) = recorded_control { control_history.push(control); }
                    if let Some(identity) = identity {subscriptions.insert(subscription_identity(&identity)?); requests.push(identity);}
                    for message in messages { send(&mut writer, &plan, message).await?; }
                } else { return Ok::<(),Box<dyn Error + Send + Sync>>(()); }
            }
        }
        let generation = connection_generation(&plan, &route, &subscriptions)?;
        if plan.controlled {
            if let Some(history) = &history_observer {
                for control in control_history {
                    let _ = history.send((route.clone(), generation, control));
                }
            }
            let (sender, mut commands) = mpsc::unbounded_channel::<PlaybackCommand>();
            plan.commands
                .lock()
                .map_err(|_| "playback commands poisoned")?
                .push(sender);
            if let Some(reader) = &subscription_reader {
                let _ = reader.send(subscriptions.iter().cloned().collect());
            }
            // From here the connection writes only on a playback command or
            // in reply to EXI.
            drop(writing.take());
            loop {
                tokio::select! {
                    command = commands.recv() => {
                        let Some(command) = command else { break; };
                        match command.action {
                            PlaybackAction::Subscriptions { reply, topic } => {
                                for request in &requests {
                                    for message in controls(venue, market, request, Some((reply, &topic))).0 {
                                        send(&mut writer, &plan, message).await?;
                                    }
                                }
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::Frames { indices, delay_ms } => {
                                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                                for index in indices {
                                    send(&mut writer, &plan, frame_message(&plan.raw_frames[index])).await?;
                                }
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::CorruptPrice { index } => {
                                let mut payload: Value = serde_json::from_slice(&plan.raw_frames[index])?;
                                payload["data"][0]["p"] = Value::String("not-a-price".to_owned());
                                send(&mut writer, &plan, Message::text(payload.to_string())).await?;
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::Renumbered { indices, offset } => {
                                for index in indices {
                                    let mut payload: Value = serde_json::from_slice(&plan.raw_frames[index])?;
                                    let seq = payload["seq"].as_u64().ok_or("renumbered frame states no seq")?;
                                    payload["seq"] = Value::from(seq + offset);
                                    send(&mut writer, &plan, Message::text(payload.to_string())).await?;
                                }
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::OkxBookDelta { index, prev_seq_id, seq_id } => {
                                let mut payload: Value = serde_json::from_slice(&plan.raw_frames[index])?;
                                let entry = payload["data"]
                                    .as_array_mut()
                                    .and_then(|rows| rows.first_mut())
                                    .and_then(Value::as_object_mut)
                                    .ok_or("OKX book frame lacks data[0]")?;
                                entry.insert("prevSeqId".to_owned(), Value::from(prev_seq_id));
                                entry.insert("seqId".to_owned(), Value::from(seq_id));
                                send(&mut writer, &plan, Message::text(payload.to_string())).await?;
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::OkxBookShifted { index, offset } => {
                                let mut payload: Value = serde_json::from_slice(&plan.raw_frames[index])?;
                                let entry = payload["data"]
                                    .as_array_mut()
                                    .and_then(|rows| rows.first_mut())
                                    .and_then(Value::as_object_mut)
                                    .ok_or("OKX book frame lacks data[0]")?;
                                let seq = entry
                                    .get("seqId")
                                    .and_then(Value::as_u64)
                                    .ok_or("OKX book frame lacks seqId")?;
                                entry.insert("seqId".to_owned(), Value::from(seq + offset));
                                if let Some(prev) = entry.get("prevSeqId").and_then(Value::as_i64) {
                                    if prev >= 0 {
                                        let shifted = u64::try_from(prev)? + offset;
                                        entry.insert("prevSeqId".to_owned(), Value::from(shifted));
                                    }
                                }
                                send(&mut writer, &plan, Message::text(payload.to_string())).await?;
                                let _ = command.sent.send(());
                            }
                            PlaybackAction::Drop => {
                                writer.close().await?;
                                let _ = command.sent.send(());
                                break;
                            }
                        }
                    }
                    reply = replies.recv() => {
                        let Some((messages, request, recorded_control)) = reply else { break; };
                        for message in messages { send(&mut writer, &plan, message).await?; }
                        if let Some(control) = recorded_control {
                            if let Some(history) = &history_observer {
                                let _ = history.send((route.clone(), generation, control));
                            }
                        }
                        if let Some(request) = request {
                            if let Some(reader) = &subscription_reader { let _ = reader.send(vec![request.clone()]); }
                            // Learnt only once its automatic reply is on the socket.
                            if let Some(observer) = &subscription_observer { let _ = observer.send(request.clone()); }
                            requests.push(request);
                        }
                    }
                }
            }
            return Ok(());
        }
        let partial = generation > 1 && !plan.partial.is_empty();
        let frames = if partial {
            plan.partial.iter().take(1).collect::<Vec<_>>()
        } else {
            plan.frames
                .get(&route)
                .map(|frames| frames.iter().collect())
                .unwrap_or_default()
        };
        for payload in frames {
            while let Ok((messages, _, _)) = replies.try_recv() {
                for message in messages {
                    send(&mut writer, &plan, message).await?;
                }
            }
            send(&mut writer, &plan, frame_message(payload)).await?;
            tokio::task::yield_now().await;
        }
        drop(writing.take());
        if generation == 1 {
            writer.close().await?;
        } else {
            while let Some((messages, _, _)) = replies.recv().await {
                for message in messages {
                    send(&mut writer, &plan, message).await?;
                }
            }
        }
        Ok(())
    }
    .await;
    reader_task.abort();
    result
}

/// Writes one frame to EXI. A text or binary frame counts in
/// [`Plan::written`]; a WebSocket control frame does not.
async fn send<S>(writer: &mut S, plan: &Plan, message: Message) -> Result<(), tungstenite::Error>
where
    S: futures_util::Sink<Message, Error = tungstenite::Error> + Unpin,
{
    let counted = matches!(message, Message::Text(_) | Message::Binary(_));
    writer.send(message).await?;
    if counted {
        plan.written.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

/// A venue connection counts in [`Plan::writing`] until this is dropped.
struct Writing<'a>(&'a AtomicUsize);

impl<'a> Writing<'a> {
    fn new(plan: &'a Plan) -> Self {
        plan.writing.fetch_add(1, Ordering::SeqCst);
        Self(&plan.writing)
    }
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

fn frame_message(payload: &[u8]) -> Message {
    match std::str::from_utf8(payload) {
        Ok(text) if serde_json::from_str::<Value>(text).is_ok() => Message::text(text.to_owned()),
        _ => Message::binary(payload.to_vec()),
    }
}

pub(crate) async fn serve(listener: TcpListener, plan: Arc<Plan>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else { break; };
                let plan = Arc::clone(&plan);
                let label = format!(
                    "{}/{:?}",
                    exi_contract::venue_label(plan.venue),
                    plan.market
                );
                connections.spawn(async move {
                    if let Err(error) = connection(stream, plan).await {
                        eprintln!("replay transport {label}: {error}");
                    }
                });
            }
            Some(_) = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

pub(crate) async fn reject(listener: TcpListener) {
    while let Ok((mut stream, _)) = listener.accept().await {
        let _ = http_reply(&mut stream, 404, b"").await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_generation_counts_physical_connections_on_one_route() {
        let connections = Mutex::new(BTreeMap::new());
        assert_eq!(next_route_generation(&connections, "/public").unwrap(), 1);
        // A reconnect whose subscription burst the settle split still advances
        // the same route generation; it is not a new connection identity.
        assert_eq!(next_route_generation(&connections, "/public").unwrap(), 2);
        assert_eq!(next_route_generation(&connections, "/business").unwrap(), 1);
        assert_eq!(next_route_generation(&connections, "/public").unwrap(), 3);
    }
}
