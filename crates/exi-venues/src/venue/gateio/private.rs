use super::protocol::{self as p, Error};
use super::rest::Plan;
use crate::namespaces::Namespaces;
use crate::venue::private_runner::{
    emit_frame, epoch_ms, private_payload, supervise_sessions, PrivateRestScope, PrivateSession,
    PrivateSource, PrivateSourceEvent, SessionEnd, PRIVATE_HANDSHAKE_TIMEOUT,
};
use crate::venue::private_seam::{
    PrivateConnector, PrivateConnectorError, PrivateDecodeError, PrivateDecoder,
};
use crate::venue::RawObject;
use crate::{
    DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome, RestAuthority, VenueConfig,
    VenueCredentials,
};
use exi_contract::v1;
use futures_util::{SinkExt, StreamExt};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};

const SPOT: PrivateSource = PrivateSource {
    label: "Gate(Spot)",
    wallet: v1::WalletKind::Spot,
    markets: &[v1::MarketType::Spot],
    rest_scopes: &[PrivateRestScope::Spot],
};
const FUTURES: PrivateSource = PrivateSource {
    label: "Gate(USDTPerpetual)",
    wallet: v1::WalletKind::Futures,
    markets: &[v1::MarketType::Futures],
    rest_scopes: &[PrivateRestScope::Futures],
};
const SPOT_CHANNELS: &[&str] = &[
    "spot.orders",
    "spot.usertrades",
    "spot.balances",
    "spot.priceorders",
];
const FUTURES_CHANNELS: &[&str] = &[
    "futures.orders",
    "futures.usertrades",
    "futures.balances",
    "futures.positions",
    "futures.autoorders",
];
struct Connector {
    client: super::rest::Client,
    namespaces: Namespaces,
}
pub fn connector(
    config: &VenueConfig,
    _credentials: &VenueCredentials,
    http: reqwest::Client,
    authority: RestAuthority,
    namespaces: Namespaces,
) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError> {
    Ok(Arc::new(Connector {
        client: super::execution::client(config, http, authority)
            .map_err(PrivateConnectorError::new)?,
        namespaces,
    }))
}
impl PrivateConnector for Connector {
    fn sources(&self) -> &'static [PrivateSource] {
        &[SPOT, FUTURES]
    }
    fn additional_event_kinds(
        &self,
        _source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        &[v1::AdditionalPrivateEventKind::ConditionalOrder]
    }
    fn decoder(&self, _account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder> {
        Box::new(Decoder {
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
        for &source in sources {
            workers.spawn(supervise_sessions(
                source,
                Session {
                    source,
                    client: self.client.clone(),
                    account: account.clone(),
                    client_id: client_id.clone(),
                },
                events.clone(),
                shutdown.clone(),
            ));
        }
        workers
    }
}
struct Session {
    source: PrivateSource,
    client: super::rest::Client,
    account: v1::AccountIdentity,
    client_id: String,
}
impl PrivateSession for Session {
    fn run<'a>(
        &'a self,
        generation: u64,
        events: &'a mpsc::Sender<PrivateSourceEvent>,
        shutdown: &'a mut watch::Receiver<bool>,
    ) -> impl std::future::Future<Output = (SessionEnd, bool)> + Send + 'a {
        self.run_session(generation, events, shutdown)
    }
}
impl Session {
    async fn run_session(
        &self,
        generation: u64,
        events: &mpsc::Sender<PrivateSourceEvent>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> (SessionEnd, bool) {
        let spot = self.source == SPOT;
        let channels = if spot {
            SPOT_CHANNELS
        } else {
            FUTURES_CHANNELS
        };
        let url = if spot {
            &self.client.endpoints.spot_private_ws
        } else {
            &self.client.endpoints.futures_private_ws
        };
        let establishment = async {
            let caller = crate::venue::language::CallScope::new(
                &self.client_id,
                Some(tokio::time::Instant::now() + PRIVATE_HANDSHAKE_TIMEOUT),
            )
            .recovery();
            let body = self
                .client
                .send(
                    caller,
                    &self.account,
                    &Plan::get(v1::MarketType::Spot, "/api/v4/account/detail"),
                    None,
                )
                .await
                .map_err(|e| {
                    let failure = crate::venue::dispatch::read_failure(e);
                    let auth = matches!(
                        &failure.failure,
                        Some(v1::operation_failure::Failure::Authentication(_))
                    );
                    let problem = crate::venue::dispatch::private_failure_problem(failure);
                    if auth {
                        SessionEnd::AuthenticationRefused(problem)
                    } else {
                        SessionEnd::Disconnected
                    }
                })?;
            let row: RawObject = p::decode(&body).map_err(|_| SessionEnd::Disconnected)?;
            let uid = p::text(&row, "user_id").map_err(|_| SessionEnd::Disconnected)?;
            let (mut socket, _) = tokio_tungstenite::connect_async({
                let mut request = url
                    .as_str()
                    .into_client_request()
                    .map_err(|_| SessionEnd::Disconnected)?;
                if !spot {
                    request
                        .headers_mut()
                        .insert("X-Gate-Size-Decimal", "1".parse().expect("constant header"));
                }
                request
            })
            .await
            .map_err(|_| SessionEnd::Disconnected)?;
            for &channel in channels {
                let time = epoch_ms() / 1_000;
                let signature = super::rest::ws_signature(&self.client.credentials, channel, time);
                let payload = if spot {
                    if channel == "spot.balances" {
                        vec![]
                    } else {
                        vec!["!all".to_owned()]
                    }
                } else if channel == "futures.balances" {
                    vec![uid.clone()]
                } else {
                    vec![uid.clone(), "!all".to_owned()]
                };
                let subscription=serde_json::json!({"time":time,"channel":channel,"event":"subscribe","payload":payload,"auth":{"method":"api_key","KEY":self.client.credentials.api_key.expose_secret(),"SIGN":signature}}).to_string();
                socket
                    .send(Message::text(subscription))
                    .await
                    .map_err(|_| SessionEnd::Disconnected)?;
            }
            let mut pending: BTreeSet<_> = channels.iter().copied().collect();
            let mut queued = Vec::new();
            while !pending.is_empty() {
                let payload = private_payload(socket.next().await, &mut socket)
                    .await
                    .map_err(|_| SessionEnd::Disconnected)?;
                let Some(payload) = payload else {
                    continue;
                };
                let row: RawObject = p::decode(&payload).map_err(|_| SessionEnd::Disconnected)?;
                if let Some(error) =
                    p::optional::<RawObject>(&row, "error").map_err(|_| SessionEnd::Disconnected)?
                {
                    let message =
                        p::text(&error, "message").map_err(|_| SessionEnd::Disconnected)?;
                    let code = p::text(&error, "code").map_err(|_| SessionEnd::Disconnected)?;
                    return Err(if code == "4" {
                        SessionEnd::AuthenticationRefused(
                            crate::venue::private_runner::authentication_refusal(&message),
                        )
                    } else {
                        SessionEnd::Disconnected
                    });
                }
                match p::text(&row, "event")
                    .map_err(|_| SessionEnd::Disconnected)?
                    .as_str()
                {
                    "subscribe" => {
                        let result: RawObject =
                            p::read(&row, "result").map_err(|_| SessionEnd::Disconnected)?;
                        if p::text(&result, "status").map_err(|_| SessionEnd::Disconnected)?
                            != "success"
                        {
                            return Err(SessionEnd::Disconnected);
                        }
                        let channel =
                            p::text(&row, "channel").map_err(|_| SessionEnd::Disconnected)?;
                        pending.remove(channel.as_str());
                    }
                    "update" => queued.push(payload),
                    _ => {}
                }
            }
            Ok((socket, queued))
        };
        let (mut socket, queued) =
            match tokio::time::timeout(PRIVATE_HANDSHAKE_TIMEOUT, establishment).await {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => return (e, false),
                Err(_) => return (SessionEnd::Disconnected, false),
            };
        if events
            .send(PrivateSourceEvent::Ready {
                source: self.source,
                generation,
            })
            .await
            .is_err()
        {
            return (SessionEnd::Shutdown, true);
        }
        for payload in queued {
            if emit_frame(events, self.source, generation, payload)
                .await
                .is_err()
            {
                return (SessionEnd::Shutdown, true);
            }
        }
        let mut ping = tokio::time::interval(Duration::from_secs(15));
        ping.tick().await;
        loop {
            tokio::select! {
                            changed=shutdown.changed()=>{if changed.is_err()||*shutdown.borrow(){let _=socket.close(None).await;return(SessionEnd::Shutdown,true);}},
                            _=ping.tick()=>{let channel=if spot {"spot.ping"} else {"futures.ping"};if socket.send(Message::text(serde_json::json!({"time":epoch_ms()/1_000,"channel":channel}).to_string())).await.is_err(){return(SessionEnd::Disconnected,true);}},
                            message=socket.next()=>{let payload=match private_payload(message,&mut socket).await {Ok(Some(p))=>p,Ok(None)=>continue,Err(_)=>return(SessionEnd::Disconnected,true)};let row:RawObject=match p::decode(&payload){Ok(r)=>r,Err(_)=>return(SessionEnd::Disconnected,true)};if p::optional::<RawObject>(&row,"error").ok().flatten().is_some(){return(SessionEnd::Disconnected,true);}
            if p::text(&row,"event").ok().as_deref()==Some("update")&&emit_frame(events,self.source,generation,payload).await.is_err(){return(SessionEnd::Shutdown,true);}}
                        }
        }
    }
}

struct Decoder {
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
        let kind = match document.get("channel").and_then(serde_json::Value::as_str) {
            Some("futures.autoorders") => "futures.autoorders",
            Some("futures.balances") => "futures.balances",
            Some("futures.orders") => "futures.orders",
            Some("futures.positions") => "futures.positions",
            Some("futures.usertrades") => "futures.usertrades",
            Some("spot.balances") => "spot.balances",
            Some("spot.orders") => "spot.orders",
            Some("spot.priceorders") => "spot.priceorders",
            Some("spot.usertrades") => "spot.usertrades",
            _ => "unknown",
        };
        (source.markets.to_vec(), kind)
    }

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        _authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError> {
        decode(scope, source, payload, &self.namespaces).map_err(PrivateDecodeError::frame)
    }
    fn reset_connection(&mut self, _source: PrivateSource) {}
}
fn decode(
    scope: &v1::ExecutionAccountScope,
    source: PrivateSource,
    payload: &[u8],
    namespaces: &Namespaces,
) -> Result<PrivateFrameOutcome, Error> {
    let envelope: RawObject = p::decode(payload)?;
    let channel = p::text(&envelope, "channel")?;
    let spot = source == SPOT;
    let market = if spot {
        v1::MarketType::Spot
    } else {
        v1::MarketType::Futures
    };
    if !(if spot {
        SPOT_CHANNELS
    } else {
        FUTURES_CHANNELS
    })
    .contains(&channel.as_str())
    {
        return Err(Error::Field("private channel"));
    }
    let source_time = if envelope.contains_key("time_ms") {
        p::time(&envelope, "time_ms", 6)?
    } else {
        p::time(&envelope, "time", 9)?
    };
    let rows = if channel == "spot.priceorders" {
        vec![p::read::<RawObject>(&envelope, "result")?]
    } else {
        p::read::<Vec<RawObject>>(&envelope, "result")?
    };
    let mut frame = DecodedPrivateFrame::events(vec![], false);
    for mut row in rows {
        let mut event = || -> Result<DecodedPrivateEvent, Error> {
            let (payload, event_id) = if channel.ends_with(".orders") {
                if !spot {
                    if let Some(t) = row.get("update_time").cloned() {
                        row.insert("update_time_ms".to_owned(), t);
                    }
                }
                let record = super::response::order(&row, scope, market, namespaces, &mut None)?;
                (
                    v1::private_event_payload::Payload::Order(record.into()),
                    p::text(&row, "id")?,
                )
            } else if channel.ends_with(".usertrades") {
                let payload = if super::response::has_fee_components(&row)? {
                    v1::private_event_payload::Payload::NativeExecutionEntry(
                        super::response::native_fill(&row, market, "id", namespaces, &mut None)?
                            .into(),
                    )
                } else {
                    v1::private_event_payload::Payload::Fill(
                        super::response::fill(&row, market, "id", namespaces, &mut None)?.into(),
                    )
                };
                (payload, p::text(&row, "id")?)
            } else if channel.ends_with(".positions") {
                (
                    v1::private_event_payload::Payload::PositionUpdate(v1::PrivatePositionUpdate {
                        position: Some(super::response::position(&row, &mut None)?),
                    }),
                    p::text(&row, "update_id")?,
                )
            } else if channel.ends_with(".balances") {
                let asset = p::text(&row, "currency")?.to_ascii_uppercase();
                let patch = if spot {
                    v1::PrivateBalancePatch {
                        free: p::optional_decimal(&row, "available")?,
                        locked: p::optional_decimal(&row, "freeze")?,
                        total_balance: p::optional_decimal(&row, "total")?,
                        source_time: Some(p::time(&row, "timestamp_ms", 6)?),
                        ..Default::default()
                    }
                } else {
                    v1::PrivateBalancePatch {
                        wallet_balance: Some(p::decimal(&row, "balance")?),
                        source_time: Some(p::time(&row, "time_ms", 6)?),
                        ..Default::default()
                    }
                };
                (
                    v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
                        wallet: scope.wallet,
                        asset,
                        patch: Some(patch),
                    }),
                    String::new(),
                )
            } else {
                let symbol = if spot {
                    p::text(&row, "market")?
                } else {
                    let initial: RawObject = p::read(&row, "initial")?;
                    p::text(&initial, "contract")?
                };
                let native = super::instrument_for_native(market, &symbol)?
                    .ok_or(Error::Unavailable("private conditional instrument absent"))?;
                let source_time_override = if spot {
                    Some(p::time(&row, "ctime", 6)?)
                } else {
                    None
                };
                if spot {
                    row.remove("ctime");
                }
                let mut record =
                    super::conditional::record(&row, scope, &p::identity(&native), None)?;
                if source_time_override.is_some() {
                    record.source_time = source_time_override;
                }
                (
                    v1::private_event_payload::Payload::ConditionalOrder(record.into()),
                    p::text(&row, "id")?,
                )
            };
            Ok(DecodedPrivateEvent {
                market_type: market,
                source_timestamp: source_time.clone(),
                source_sequence: None,
                venue_event_id: event_id,
                payload: v1::PrivateEventPayload {
                    payload: Some(payload),
                },
            })
        };
        frame.push(event());
    }
    Ok(PrivateFrameOutcome::Data(frame))
}
