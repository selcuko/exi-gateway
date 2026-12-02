use std::time::Duration;
use tokio::time::Instant;

use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use crate::namespaces::Namespaces;
use crate::venue::private_runner::{
    emit_frame, epoch_ms, PrivateSession, PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::{language::CallScope, RawObject};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};

use super::{
    authentication::GlobalAccessToken,
    global_execution, global_response,
    private::GLOBAL_SOURCE,
    protocol::{self, ProtocolError},
    rest::Client,
};

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

pub struct Session {
    pub client: Client,
    pub url: String,
    pub account: v1::AccountIdentity,
    pub client_id: String,
}

async fn request(
    socket: &mut Socket,
    text: &str,
    id: u64,
    queued: &mut Vec<Vec<u8>>,
) -> Result<Vec<u8>, ProtocolError> {
    socket
        .send(Message::text(text.to_owned()))
        .await
        .map_err(|_| ProtocolError::Malformed("private request send"))?;
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                let row: RawObject = protocol::decode(text.as_bytes())?;
                if protocol::optional::<u64>(&row, "id")? == Some(id) {
                    if row.contains_key("error") {
                        return Err(ProtocolError::Malformed("private request refused"));
                    }
                    if !row.contains_key("result") {
                        return Err(ProtocolError::Missing("result"));
                    }
                    return Ok(text.as_bytes().to_vec());
                }
                if protocol::optional::<String>(&row, "method")?.as_deref() == Some("subscription")
                {
                    if queued.len() >= 256 {
                        return Err(ProtocolError::Malformed("private handshake queue full"));
                    }
                    queued.push(text.as_bytes().to_vec());
                }
                if protocol::optional::<String>(&row, "method")?.as_deref() == Some("heartbeat") {
                    let params: RawObject = protocol::read(&row, "params")?;
                    if protocol::optional::<String>(&params, "type")?.as_deref()
                        == Some("test_request")
                    {
                        let test = json!({"jsonrpc":"2.0","id":u64::MAX,"method":"public/test","params":{}}).to_string();
                        socket
                            .send(Message::text(test))
                            .await
                            .map_err(|_| ProtocolError::Malformed("heartbeat reply send"))?;
                    }
                }
            }
            Some(Ok(Message::Ping(payload))) => socket
                .send(Message::Pong(payload))
                .await
                .map_err(|_| ProtocolError::Malformed("private pong send"))?,
            Some(Ok(Message::Pong(_))) => {}
            _ => {
                return Err(ProtocolError::Malformed(
                    "private connection closed during request",
                ))
            }
        }
    }
}

async fn authenticate(
    client: &Client,
    socket: &mut Socket,
    id: u64,
    queued: &mut Vec<Vec<u8>>,
) -> Result<GlobalAccessToken, ProtocolError> {
    let started = epoch_ms();
    let jwt = client
        .signer
        .spot_websocket(started.div_euclid(1_000))
        .map_err(|_| ProtocolError::Malformed("global private JWT signing"))?;
    let auth = super::authentication::global_token_exchange(&jwt, id);
    let body = request(socket, auth.expose_secret(), id, queued).await?;
    GlobalAccessToken::decode(&body, started, epoch_ms())
}

impl PrivateSession for Session {
    async fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> (SessionEnd, bool) {
        let caller = CallScope::new(
            &self.client_id,
            Some(Instant::now() + PRIVATE_HANDSHAKE_TIMEOUT),
        )
        .recovery();
        if let Err(error) = global_execution::summaries(&self.client, caller, &self.account).await {
            let failure = crate::venue::dispatch::read_failure(error);
            if let Some(v1::operation_failure::Failure::Authentication(authentication)) =
                &failure.failure
            {
                if let Some(problem) = &authentication.problem {
                    return (SessionEnd::AuthenticationRefused(problem.clone()), false);
                }
            }
            let problem = crate::venue::dispatch::private_failure_problem(failure);
            if events
                .send(PrivateSourceEvent::SourceUnavailable {
                    source: GLOBAL_SOURCE,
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
        let mut socket = match tokio::time::timeout(
            PRIVATE_HANDSHAKE_TIMEOUT,
            tokio_tungstenite::connect_async(&self.url),
        )
        .await
        {
            Ok(Ok((socket, _))) => socket,
            _ => return (SessionEnd::Disconnected, false),
        };
        let mut queued = Vec::new();
        let established = tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, async {
            let token = authenticate(&self.client, &mut socket, 1, &mut queued).await?;
            let channels = ["user.changes.future.USDC.100ms", "user.portfolio.any"];
            let subscription = json!({"jsonrpc":"2.0","id":2,"method":"private/subscribe","params":{"channels":channels}}).to_string();
            let body = request(&mut socket, &subscription, 2, &mut queued).await?;
            let envelope: RawObject = protocol::decode(&body)?;
            let admitted: Vec<String> = protocol::read(&envelope, "result")?;
            if channels.iter().any(|channel| !admitted.iter().any(|admitted| admitted == channel)) { return Err(ProtocolError::Malformed("global private subscription not acknowledged")); }
            let heartbeat = json!({"jsonrpc":"2.0","id":3,"method":"public/set_heartbeat","params":{"interval":20}}).to_string();
            request(&mut socket, &heartbeat, 3, &mut queued).await?;
            Ok::<_, ProtocolError>(token)
        }).await;
        let mut token = match established {
            Ok(Ok(token)) => token,
            _ => return (SessionEnd::Disconnected, false),
        };
        if events
            .send(PrivateSourceEvent::Ready {
                source: GLOBAL_SOURCE,
                generation,
            })
            .await
            .is_err()
        {
            return (SessionEnd::Shutdown, true);
        }
        for payload in queued.drain(..) {
            if emit_frame(events, GLOBAL_SOURCE, generation, payload)
                .await
                .is_err()
            {
                return (SessionEnd::Shutdown, true);
            }
        }
        let mut request_id = 3_u64;
        loop {
            let renew_after_ms = token.renew_at_ms.saturating_sub(epoch_ms()).max(0) as u64;
            tokio::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { let _ = socket.close(None).await; return (SessionEnd::Shutdown, true); }
                }
                _ = tokio::time::sleep(Duration::from_millis(renew_after_ms)) => {
                    request_id = match request_id.checked_add(1).filter(|id| *id < u64::MAX) { Some(id) => id, None => return (SessionEnd::Disconnected, true) };
                    token = match tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, authenticate(&self.client, &mut socket, request_id, &mut queued)).await { Ok(Ok(token)) => token, _ => return (SessionEnd::Disconnected, true) };
                    for payload in queued.drain(..) { if emit_frame(events, GLOBAL_SOURCE, generation, payload).await.is_err() { return (SessionEnd::Shutdown, true); } }
                }
                message = tokio::time::timeout(Duration::from_secs(35), socket.next()) => {
                    match message {
                        Ok(Some(Ok(Message::Text(text)))) => {
                            let row: RawObject = match protocol::decode(text.as_bytes()) { Ok(row) => row, Err(_) => return (SessionEnd::Disconnected, true) };
                            match protocol::optional::<String>(&row, "method") {
                                Ok(Some(method)) if method == "subscription" => {
                                    if emit_frame(events, GLOBAL_SOURCE, generation, text.as_bytes().to_vec()).await.is_err() { return (SessionEnd::Shutdown, true); }
                                }
                                Ok(Some(method)) if method == "heartbeat" => {
                                    let params: RawObject = match protocol::read(&row, "params") { Ok(params) => params, Err(_) => return (SessionEnd::Disconnected, true) };
                                    if protocol::optional::<String>(&params, "type").is_ok_and(|kind| kind.as_deref() == Some("test_request")) {
                                        request_id = match request_id.checked_add(1).filter(|id| *id < u64::MAX) { Some(id) => id, None => return (SessionEnd::Disconnected, true) };
                                        let test = json!({"jsonrpc":"2.0","id":request_id,"method":"public/test","params":{}}).to_string();
                                        if socket.send(Message::text(test)).await.is_err() { return (SessionEnd::Disconnected, true); }
                                    }
                                }
                                Ok(_) if row.contains_key("error") => return (SessionEnd::Disconnected, true),
                                Ok(_) => {}, Err(_) => return (SessionEnd::Disconnected, true),
                            }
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

pub fn decode(
    scope: &v1::ExecutionAccountScope,
    payload: &[u8],
    uid: &str,
    namespaces: &Namespaces,
) -> Result<PrivateFrameOutcome, ProtocolError> {
    let envelope: RawObject = protocol::decode(payload)?;
    if protocol::read::<String>(&envelope, "method")? != "subscription" {
        return Err(ProtocolError::Malformed("global private method"));
    }
    let params: RawObject = protocol::read(&envelope, "params")?;
    let channel: String = protocol::read(&params, "channel")?;
    let data: RawObject = protocol::read(&params, "data")?;
    // Portfolio/position notifications carry no native update time. They
    // trigger the existing scoped REST correction, whose observation clock is
    // separate. Native order and trade clocks are forwarded directly.
    let mut frame = DecodedPrivateFrame::events(Vec::new(), true);
    if channel.starts_with("user.portfolio.") {
        global_response::balance(&data)?;
        return Ok(PrivateFrameOutcome::Data(frame));
    }
    if channel != "user.changes.future.USDC.100ms" {
        return Err(ProtocolError::Malformed("global private channel"));
    }
    let observed = epoch_ms();
    for row in protocol::optional::<Vec<RawObject>>(&data, "orders")?.unwrap_or_default() {
        let event = (|| {
            let record = global_response::order(&row, scope, uid, observed, namespaces)?;
            let time = record
                .source_time
                .clone()
                .ok_or(ProtocolError::Missing("last_update_timestamp"))?;
            let id: String = protocol::read(&row, "order_id")?;
            Ok::<_, ProtocolError>(DecodedPrivateEvent {
                market_type: v1::MarketType::Futures,
                source_timestamp: time.clone(),
                source_sequence: None,
                venue_event_id: format!("{id}:{}", time.epoch_value),
                payload: v1::PrivateEventPayload {
                    payload: Some(v1::private_event_payload::Payload::Order(Box::new(record))),
                },
            })
        })();
        frame.push(event);
        if super::native_orders::is_conditional(&row, true)? {
            let event = (|| {
                global_response::check_account(&row, uid)?;
                let record = super::native_orders::record(&row, scope, true, observed)?;
                let time = record.source_time.clone().expect("decoded source time");
                let id: String = protocol::read(&row, "order_id")?;
                Ok::<_, ProtocolError>(DecodedPrivateEvent {
                    market_type: v1::MarketType::Futures,
                    source_timestamp: time.clone(),
                    source_sequence: None,
                    venue_event_id: format!("{id}:conditional:{}", time.epoch_value),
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
    for row in protocol::optional::<Vec<RawObject>>(&data, "trades")?.unwrap_or_default() {
        let event = (|| {
            let fill = global_response::fill(&row, uid, namespaces)?;
            let time = fill
                .transact_time
                .clone()
                .ok_or(ProtocolError::Missing("timestamp"))?;
            Ok::<_, ProtocolError>(DecodedPrivateEvent {
                market_type: v1::MarketType::Futures,
                source_timestamp: time,
                source_sequence: protocol::optional(&row, "trade_seq")?,
                venue_event_id: fill.trade_id.clone(),
                payload: v1::PrivateEventPayload {
                    payload: Some(v1::private_event_payload::Payload::Fill(Box::new(fill))),
                },
            })
        })();
        frame.push(event);
    }
    for row in protocol::optional::<Vec<RawObject>>(&data, "positions")?.unwrap_or_default() {
        if let Err(error) = global_response::position(&row, uid, observed) {
            frame.rejected.push(error.to_string());
        }
    }
    Ok(PrivateFrameOutcome::Data(frame))
}
