use std::sync::{Arc, RwLock};
use std::time::Duration;

use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;

use crate::namespaces::Namespaces;
use crate::venue::private_runner::{
    emit_frame, epoch_ms, supervise_sessions, PrivateRestScope, PrivateSession, PrivateSource,
    PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::venue::RawObject;
use crate::{
    DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome, RestAuthority, VenueConfig,
    VenueCredentials,
};

use super::authentication::CdpSigner;
use super::protocol::{self, ProtocolError};

pub const SPOT_SOURCE: PrivateSource = PrivateSource {
    label: "Coinbase(AdvancedTrade)",
    wallet: v1::WalletKind::Spot,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};
pub const GLOBAL_SOURCE: PrivateSource = PrivateSource {
    label: "Coinbase(GlobalDerivatives)",
    wallet: v1::WalletKind::Futures,
    markets: &[v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Futures],
};

pub struct Connector {
    signer: CdpSigner,
    spot_url: String,
    client: super::rest::Client,
    portfolio: Arc<RwLock<Option<String>>>,
    namespaces: Namespaces,
}

pub fn private_connector(
    config: &VenueConfig,
    credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    let signer = CdpSigner::new(credentials).map_err(PrivateConnectorError::new)?;
    Ok(Arc::new(Connector {
        signer: signer.clone(),
        spot_url: config.endpoints().spot_private_ws.to_string(),
        client: super::rest::Client::new(http, config.endpoints(), signer, authority),
        portfolio: Arc::new(RwLock::new(None)),
        namespaces,
    }))
}

impl PrivateConnector for Connector {
    fn additional_event_kinds(
        &self,
        source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        if source == SPOT_SOURCE || source == GLOBAL_SOURCE {
            &[v1::AdditionalPrivateEventKind::ConditionalOrder]
        } else {
            &[]
        }
    }

    fn sources(&self) -> &'static [PrivateSource] {
        &[SPOT_SOURCE, GLOBAL_SOURCE]
    }

    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder {
            portfolio: self.portfolio.clone(),
            global_uid: self.client.global_uid.clone(),
            namespaces: self.namespaces.clone(),
        })
    }

    fn spawn(
        &self,
        sources: &[PrivateSource],
        account: v1::AccountIdentity,
        client_id: String,
        events: mpsc::Sender<PrivateSourceEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> JoinSet<()> {
        let mut workers = JoinSet::new();
        if sources.contains(&SPOT_SOURCE) {
            workers.spawn(supervise_sessions(
                SPOT_SOURCE,
                SpotSession {
                    signer: self.signer.clone(),
                    url: self.spot_url.clone(),
                    client: self.client.clone(),
                    account: account.clone(),
                    client_id: client_id.clone(),
                    portfolio: self.portfolio.clone(),
                },
                events.clone(),
                shutdown.clone(),
            ));
        }
        if sources.contains(&GLOBAL_SOURCE) {
            workers.spawn(supervise_sessions(
                GLOBAL_SOURCE,
                super::global_private::Session {
                    client: self.client.clone(),
                    url: self.client.endpoints.futures_private_ws.to_string(),
                    account,
                    client_id,
                },
                events,
                shutdown,
            ));
        }
        workers
    }
}

struct SpotSession {
    signer: CdpSigner,
    url: String,
    client: super::rest::Client,
    account: v1::AccountIdentity,
    client_id: String,
    portfolio: Arc<RwLock<Option<String>>>,
}

impl SpotSession {
    async fn bind_portfolio(&self) -> Result<(), v1::Problem> {
        let caller = crate::venue::language::CallScope::new(
            &self.client_id,
            Some(tokio::time::Instant::now() + PRIVATE_HANDSHAKE_TIMEOUT),
        )
        .recovery();
        let mut plan = super::rest::SpotPlan::get("/api/v3/brokerage/key_permissions");
        plan.work_class = crate::RestWorkClass::PrivateSessionMaintenance;
        let body = self
            .client
            .spot(caller, &self.account, &plan, None)
            .await
            .map_err(|error| {
                crate::venue::dispatch::private_failure_problem(
                    crate::venue::dispatch::read_failure(error),
                )
            })?;
        let row: RawObject = protocol::decode(&body)
            .map_err(|error| crate::venue::language::dependency_problem(&error.to_string()))?;
        let native: String = protocol::read(&row, "portfolio_uuid")
            .map_err(|error| crate::venue::language::dependency_problem(&error.to_string()))?;
        if native.is_empty() {
            return Err(crate::venue::language::dependency_problem(
                "CDP key supplied no native portfolio identity",
            ));
        }
        let mut portfolio = self.portfolio.write().map_err(|_| {
            crate::venue::language::dependency_problem("native portfolio binding lock is poisoned")
        })?;
        if portfolio
            .as_ref()
            .is_some_and(|previous| *previous != native)
        {
            return Err(crate::venue::language::dependency_problem(
                "CDP key changed its native portfolio during one credential generation",
            ));
        }
        *portfolio = Some(native);
        Ok(())
    }
}

impl PrivateSession for SpotSession {
    async fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> (SessionEnd, bool) {
        if let Err(problem) = self.bind_portfolio().await {
            if events
                .send(PrivateSourceEvent::SourceUnavailable {
                    source: SPOT_SOURCE,
                    problem,
                })
                .await
                .is_err()
            {
                return (SessionEnd::Shutdown, false);
            }
            return (SessionEnd::Disconnected, false);
        }
        if *shutdown.borrow() {
            return (SessionEnd::Shutdown, false);
        }
        let (mut socket, _) = match tokio_tungstenite::connect_async(&self.url).await {
            Ok(socket) => socket,
            Err(_) => return (SessionEnd::Disconnected, false),
        };
        for channel in ["user", "heartbeats"] {
            let jwt = match self.signer.spot_websocket(epoch_ms().div_euclid(1_000)) {
                Ok(jwt) => jwt,
                Err(_) => return (SessionEnd::Disconnected, false),
            };
            let message =
                json!({"type":"subscribe","channel":channel,"jwt":jwt.expose_secret()}).to_string();
            if socket.send(Message::text(message)).await.is_err() {
                return (SessionEnd::Disconnected, false);
            }
        }
        let established = tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
            let mut queued = Vec::new();
            loop {
                match socket.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let row: RawObject = protocol::decode(text.as_bytes())
                            .map_err(|_| SessionEnd::Disconnected)?;
                        if protocol::optional::<String>(&row, "type")
                            .map_err(|_| SessionEnd::Disconnected)?
                            .as_deref()
                            == Some("error")
                        {
                            return Err(SessionEnd::Disconnected);
                        }
                        let channel: String = protocol::read(&row, "channel")
                            .map_err(|_| SessionEnd::Disconnected)?;
                        if channel == "subscriptions" {
                            let subscription_events: Vec<RawObject> =
                                protocol::read(&row, "events")
                                    .map_err(|_| SessionEnd::Disconnected)?;
                            if subscription_events.iter().any(|event| {
                                protocol::read::<RawObject>(event, "subscriptions").is_ok_and(
                                    |subscriptions| {
                                        subscriptions.contains_key("user")
                                            && subscriptions.contains_key("heartbeats")
                                    },
                                )
                            }) {
                                return Ok(queued);
                            }
                        } else if channel == "user" {
                            if queued.len() >= 256 {
                                return Err(SessionEnd::Disconnected);
                            }
                            queued.push(text.as_bytes().to_vec());
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        socket
                            .send(Message::Pong(payload))
                            .await
                            .map_err(|_| SessionEnd::Disconnected)?;
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => {
                        return Err(SessionEnd::Disconnected)
                    }
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;
        let queued = match established {
            Ok(Ok(queued)) => queued,
            _ => return (SessionEnd::Disconnected, false),
        };
        if events
            .send(PrivateSourceEvent::Ready {
                source: SPOT_SOURCE,
                generation,
            })
            .await
            .is_err()
        {
            return (SessionEnd::Shutdown, true);
        }
        for frame in queued {
            if emit_frame(events, SPOT_SOURCE, generation, frame)
                .await
                .is_err()
            {
                return (SessionEnd::Shutdown, true);
            }
        }
        loop {
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { let _ = socket.close(None).await; return (SessionEnd::Shutdown, true); }
                }
                message = tokio::time::timeout(Duration::from_secs(35), socket.next()) => {
                    match message {
                        Ok(Some(Ok(Message::Text(text)))) => {
                            let row: RawObject = match protocol::decode(text.as_bytes()) { Ok(row) => row, Err(_) => return (SessionEnd::Disconnected, true) };
                            let channel: Option<String> = match protocol::optional(&row, "channel") { Ok(channel) => channel, Err(_) => return (SessionEnd::Disconnected, true) };
                            if channel.as_deref() == Some("user") && emit_frame(events, SPOT_SOURCE, generation, text.as_bytes().to_vec()).await.is_err() { return (SessionEnd::Shutdown, true); }
                            if protocol::optional::<String>(&row, "type").is_ok_and(|kind| kind.as_deref() == Some("error")) { return (SessionEnd::Disconnected, true); }
                        }
                        Ok(Some(Ok(Message::Ping(payload)))) => { if socket.send(Message::Pong(payload)).await.is_err() { return (SessionEnd::Disconnected, true); } }
                        Ok(Some(Ok(Message::Pong(_)))) => {},
                        _ => return (SessionEnd::Disconnected, true),
                    }
                }
            }
        }
    }
}

struct Decoder {
    portfolio: Arc<RwLock<Option<String>>>,
    global_uid: Arc<tokio::sync::OnceCell<String>>,
    namespaces: Namespaces,
}

impl PrivateDecoder for Decoder {
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str) {
        let document: serde_json::Value =
            serde_json::from_slice(payload).unwrap_or(serde_json::Value::Null);
        let kind = match document
            .get("channel")
            .or_else(|| document.pointer("/params/channel"))
            .and_then(serde_json::Value::as_str)
            .map(|channel| {
                if channel.starts_with("user.portfolio.") {
                    "user.portfolio"
                } else {
                    channel
                }
            }) {
            Some("user") => "user",
            Some("user.changes.future.USDC.100ms") => "user.changes.future.USDC.100ms",
            Some("user.portfolio") => "user.portfolio",
            _ => "unknown",
        };
        (source.markets.to_vec(), kind)
    }

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        _fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
        if source == GLOBAL_SOURCE {
            let uid = self.global_uid.get().ok_or_else(|| {
                PrivateDecodeError::frame(ProtocolError::Unestablished(
                    "global native account identity",
                ))
            })?;
            return super::global_private::decode(scope, payload, uid, &self.namespaces)
                .map_err(PrivateDecodeError::frame);
        }
        if source != SPOT_SOURCE {
            return Err(PrivateDecodeError::WrongSource);
        }
        let portfolio = self
            .portfolio
            .read()
            .map_err(|_| PrivateDecodeError::frame(ProtocolError::Lock))?;
        let portfolio = portfolio.as_deref().ok_or_else(|| {
            PrivateDecodeError::frame(ProtocolError::Unestablished(
                "private native portfolio identity",
            ))
        })?;
        decode_spot(scope, payload, portfolio, &self.namespaces).map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}

fn decode_spot(
    scope: &v1::ExecutionAccountScope,
    payload: &[u8],
    portfolio: &str,
    namespaces: &Namespaces,
) -> Result<PrivateFrameOutcome, ProtocolError> {
    let envelope: RawObject = protocol::decode(payload)?;
    let channel: String = protocol::read(&envelope, "channel")?;
    if channel != "user" {
        return Err(ProtocolError::Malformed("private channel"));
    }
    let source_time: String = protocol::read(&envelope, "timestamp")?;
    let source_time = protocol::rfc3339(&source_time, v1::TimestampKind::SourceEvent)?;
    let sequence: Option<u64> = protocol::optional(&envelope, "sequence_num")?;
    let rows: Vec<RawObject> = protocol::read(&envelope, "events")?;
    let mut frame = DecodedPrivateFrame::events(Vec::new(), true);
    for row in rows {
        let orders: Vec<RawObject> = protocol::read(&row, "orders")?;
        for order in orders {
            let decoded =
                decode_stream_order(&order, scope, &source_time, sequence, portfolio, namespaces);
            match decoded {
                Ok(event) => frame.push(Ok::<_, ProtocolError>(event)),
                Err(error) => {
                    frame.push(Err::<DecodedPrivateEvent, _>(error));
                    continue;
                }
            }
            if super::native_orders::is_conditional(&order, false)? {
                let event = (|| {
                    let mut record =
                        super::native_orders::record(&order, scope, false, epoch_ms())?;
                    record.source_time = Some(source_time.clone());
                    let id: String = protocol::read(&order, "order_id")?;
                    Ok::<_, ProtocolError>(DecodedPrivateEvent {
                        market_type: v1::MarketType::Spot,
                        source_timestamp: source_time.clone(),
                        source_sequence: sequence,
                        venue_event_id: format!(
                            "{id}:conditional:{}",
                            sequence.map_or_else(
                                || source_time.epoch_value.to_string(),
                                |value| value.to_string(),
                            )
                        ),
                        payload: v1::PrivateEventPayload {
                            payload: Some(v1::private_event_payload::Payload::ConditionalOrder(
                                Box::new(record),
                            )),
                        },
                    })
                })();
                frame.push(event);
            }
        }
    }
    // The user channel reports cumulative order quantities, not individual
    // fill entries or a complete wallet. Existing source-scoped correction
    // obtains those separate REST facts, never invents a fill from this total.
    Ok(PrivateFrameOutcome::Data(frame))
}

fn decode_stream_order(
    row: &RawObject,
    scope: &v1::ExecutionAccountScope,
    time: &v1::Timestamp,
    sequence: Option<u64>,
    portfolio: &str,
    namespaces: &Namespaces,
) -> Result<DecodedPrivateEvent, ProtocolError> {
    let native: String = protocol::read(row, "product_id")?;
    let metadata = super::catalog::by_native(v1::MarketType::Spot, &native)?;
    let stated_portfolio: String = protocol::read(row, "retail_portfolio_id")?;
    if stated_portfolio != portfolio {
        return Err(ProtocolError::Malformed(
            "private order names another native portfolio",
        ));
    }
    let id: String = protocol::read(row, "order_id")?;
    let client: Option<String> = protocol::optional(row, "client_order_id")?;
    let status: String = protocol::read(row, "status")?;
    let terminal = match status.as_str() {
        "FILLED" => Some(v1::TerminalOrderReason::Filled),
        "CANCELLED" => Some(v1::TerminalOrderReason::Canceled),
        "EXPIRED" => Some(v1::TerminalOrderReason::Expired),
        "FAILED" => Some(v1::TerminalOrderReason::Rejected),
        "OPEN" | "PENDING" | "QUEUED" | "CANCEL_QUEUED" | "EDIT_QUEUED" => None,
        _ => return Err(ProtocolError::Malformed("private order status")),
    };
    let client = client.filter(|client| !client.is_empty());
    let record = v1::OrderRecord {
        order: Some(v1::OrderReference {
            account_scope: Some(scope.clone()),
            instrument: Some(metadata.identity()),
            client_order_id: client.clone(),
            exchange_order_id: Some(id.clone()),
        }),
        state: if terminal.is_some() {
            v1::OrderState::Terminal
        } else {
            v1::OrderState::Live
        } as i32,
        terminal_reason: terminal.map(|reason| reason as i32),
        terminal_time_absence: terminal.map(|_| v1::TerminalTimeAbsence::NativeNotProvided as i32),
        venue_status: Some(status),
        venue_cumulative_filled_quantity: protocol::optional_decimal(row, "cumulative_quantity")?,
        observed_at: Some(super::response::observed(epoch_ms())),
        namespace: client
            .as_deref()
            .map(|client| namespaces.owner(v1::ExiVenue::Coinbase as i32, client)),
        ..Default::default()
    };
    exi_contract::ValidateContract::validate_contract(&record)?;
    Ok(DecodedPrivateEvent {
        market_type: v1::MarketType::Spot,
        source_timestamp: time.clone(),
        source_sequence: sequence,
        venue_event_id: format!(
            "{id}:{}",
            sequence
                .map(|sequence| sequence.to_string())
                .unwrap_or_else(|| time.epoch_value.to_string())
        ),
        payload: v1::PrivateEventPayload {
            payload: Some(v1::private_event_payload::Payload::Order(Box::new(record))),
        },
    })
}
