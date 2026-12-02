use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use exi_contract::v1;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::venue::public_session::{
    take_request, Control, Heartbeat, PendingRequest, Ping, Request, SessionTarget, SessionVenue,
};
use crate::venue::{RawObject, ReconnectPolicy};

use super::protocol::{self, ProtocolError};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Topic {
    pub native: String,
    pub channel: String,
}

impl Topic {
    pub fn subscription_id(&self, market: v1::MarketType) -> String {
        if market == v1::MarketType::Spot {
            format!("{}:{}", self.channel, self.native)
        } else {
            self.channel.clone()
        }
    }
}

pub enum Command {
    Subscribe(Vec<Topic>),
    Unsubscribe(Vec<Topic>),
    Reconnect,
}

#[derive(PartialEq, Eq)]
pub enum RequestKey {
    Spot {
        channel: String,
        natives: Vec<String>,
        subscribe: bool,
    },
    Global(u64),
}

pub struct Session {
    pub market: v1::MarketType,
    pub url: String,
    pub topics: Vec<Topic>,
    pub first_epoch: u64,
    request_id: u64,
    heartbeat_id: Option<u64>,
    last_sequence: Option<u64>,
}

impl Session {
    pub fn new(market: v1::MarketType, url: String, topics: Vec<Topic>, first_epoch: u64) -> Self {
        Self {
            market,
            url,
            topics,
            first_epoch,
            request_id: 1,
            heartbeat_id: None,
            last_sequence: None,
        }
    }

    fn next_id(&mut self) -> Result<u64, ProtocolError> {
        self.request_id = self
            .request_id
            .checked_add(1)
            .filter(|id| *id < u64::MAX)
            .ok_or(ProtocolError::Malformed("request id overflow"))?;
        Ok(self.request_id)
    }

    fn subscription(
        &mut self,
        topics: &[Topic],
        subscribe: bool,
    ) -> Result<Request<RequestKey>, ProtocolError> {
        let topic = topics
            .first()
            .ok_or(ProtocolError::Malformed("empty subscription batch"))?;
        if self.market == v1::MarketType::Spot {
            if topics
                .iter()
                .any(|candidate| candidate.channel != topic.channel)
            {
                return Err(ProtocolError::Malformed("mixed spot subscription channels"));
            }
            let natives = topics
                .iter()
                .map(|candidate| candidate.native.clone())
                .collect::<Vec<_>>();
            Ok(Request {
                subscribe,
                text: json!({"type": if subscribe {"subscribe"} else {"unsubscribe"},
                    "product_ids": &natives, "channel": &topic.channel})
                .to_string(),
                key: RequestKey::Spot {
                    channel: topic.channel.clone(),
                    natives,
                    subscribe,
                },
                topics: topics
                    .iter()
                    .map(|candidate| candidate.subscription_id(self.market))
                    .collect(),
            })
        } else {
            if topics.len() != 1 {
                return Err(ProtocolError::Malformed("global subscription batch"));
            }
            let id = self.next_id()?;
            Ok(Request {
                subscribe,
                text: json!({"jsonrpc":"2.0","id":id,"method":if subscribe {"public/subscribe"} else {"public/unsubscribe"},
                    "params":{"channels":[&topic.channel]}}).to_string(),
                key: RequestKey::Global(id),
                topics: vec![topic.subscription_id(self.market)],
            })
        }
    }

    fn subscriptions(
        &mut self,
        topics: &[Topic],
        subscribe: bool,
        requests: &mut Vec<Request<RequestKey>>,
    ) -> Result<(), ProtocolError> {
        if self.market == v1::MarketType::Spot {
            let mut by_channel = BTreeMap::<String, Vec<Topic>>::new();
            for topic in topics {
                by_channel
                    .entry(topic.channel.clone())
                    .or_default()
                    .push(topic.clone());
            }
            for batch in by_channel.into_values() {
                requests.push(self.subscription(&batch, subscribe)?);
            }
        } else {
            for topic in topics {
                requests.push(self.subscription(std::slice::from_ref(topic), subscribe)?);
            }
        }
        Ok(())
    }
}

impl SessionVenue for Session {
    const NAME: &'static str = "Coinbase";
    type Command = Command;
    type RequestKey = RequestKey;
    type Error = ProtocolError;

    fn first_connection_epoch(&self) -> u64 {
        self.first_epoch
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        ReconnectPolicy::new(250, 30_000).expect("fixed reconnect bounds")
    }

    async fn connection_target(&mut self, _epoch: u64) -> Result<SessionTarget<Self>, Self::Error> {
        Ok(SessionTarget {
            url: self.url.clone(),
            deflate: super::declaration::DECLARATION.public_deflate,
            headers: &[],
            heartbeat: (self.market == v1::MarketType::Futures).then_some(Heartbeat {
                interval: Duration::from_secs(20),
                timeout: Duration::from_secs(10),
                ping: |session| {
                    // This reserved ID cannot collide with subscriptions. The
                    // shared driver permits only one outstanding heartbeat.
                    let id = 1_u64;
                    session.heartbeat_id = Some(id);
                    Ping {
                        message: Message::text(
                            json!({"jsonrpc":"2.0","id":id,"method":"public/test","params":{}})
                                .to_string(),
                        ),
                        request_id: Some(id.to_string()),
                    }
                },
            }),
            read_idle_timeout: Some(Duration::from_secs(35)),
            lifetime: None,
        })
    }

    fn open_connection(
        &mut self,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<(), Self::Error> {
        self.last_sequence = None;
        self.heartbeat_id = None;
        if self.market == v1::MarketType::Spot {
            requests.push(Request {
                subscribe: true,
                text: json!({"type":"subscribe","channel":"heartbeats"}).to_string(),
                key: RequestKey::Spot {
                    channel: "heartbeats".to_owned(),
                    natives: Vec::new(),
                    subscribe: true,
                },
                topics: Vec::new(),
            });
        }
        self.subscriptions(&self.topics.clone(), true, requests)?;
        Ok(())
    }

    fn command(
        &mut self,
        command: Self::Command,
        _queued: &mut mpsc::Receiver<Self::Command>,
        requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Option<String>, Self::Error> {
        match command {
            Command::Subscribe(topics) => {
                let mut added = Vec::new();
                for topic in topics {
                    if !self.topics.contains(&topic) && !added.contains(&topic) {
                        added.push(topic);
                    }
                }
                self.subscriptions(&added, true, requests)?;
                self.topics.extend(added);
            }
            Command::Unsubscribe(topics) => {
                let mut removed = Vec::new();
                for topic in topics {
                    if self.topics.contains(&topic) && !removed.contains(&topic) {
                        removed.push(topic);
                    }
                }
                self.subscriptions(&removed, false, requests)?;
                self.topics.retain(|active| !removed.contains(active));
            }
            Command::Reconnect => return Ok(Some("Coinbase book recovery requested".to_owned())),
        }
        Ok(None)
    }

    fn classify(
        &mut self,
        _epoch: u64,
        text: &str,
        pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        let envelope: RawObject = protocol::decode(text.as_bytes())?;
        if self.market == v1::MarketType::Spot {
            let message_type: Option<String> = protocol::optional(&envelope, "type")?;
            if message_type.as_deref() == Some("error") {
                let message: Option<String> = protocol::optional(&envelope, "message")?;
                return Ok(Control::Refused {
                    topics: pending
                        .iter()
                        .flat_map(|request| request.topics.clone())
                        .collect(),
                    detail: message.unwrap_or_else(|| "Coinbase subscription refused".to_owned()),
                    still_healthy: false,
                    acknowledged: Vec::new(),
                });
            }
            let sequence: u64 = protocol::read(&envelope, "sequence_num")?;
            if self
                .last_sequence
                .is_some_and(|previous| previous.checked_add(1) != Some(sequence))
            {
                return Ok(Control::Reconnect(
                    "Coinbase connection sequence lost continuity".to_owned(),
                ));
            }
            self.last_sequence = Some(sequence);
            let channel: String = protocol::read(&envelope, "channel")?;
            match channel.as_str() {
                "subscriptions" => {
                    let events: Vec<RawObject> = protocol::read(&envelope, "events")?;
                    let mut topics = Vec::new();
                    for event in events {
                        let subscriptions: RawObject = protocol::read(&event, "subscriptions")?;
                        let mut acknowledged = BTreeSet::new();
                        for (index, request) in pending.iter().enumerate() {
                            if let RequestKey::Spot {
                                channel,
                                natives,
                                subscribe,
                            } = &request.key
                            {
                                let requested_state = if natives.is_empty() {
                                    subscriptions.contains_key(channel) == *subscribe
                                } else {
                                    let products: Vec<String> = subscriptions
                                        .get(channel)
                                        .map(|value| protocol::decode(value.get().as_bytes()))
                                        .transpose()?
                                        .unwrap_or_default();
                                    natives
                                        .iter()
                                        .all(|native| products.contains(native) == *subscribe)
                                };
                                if requested_state {
                                    acknowledged.insert(index);
                                    if request.subscribe {
                                        topics.extend(request.topics.iter().cloned());
                                    }
                                }
                            }
                        }
                        let mut index = 0;
                        pending.retain(|_| {
                            let keep = !acknowledged.contains(&index);
                            index += 1;
                            keep
                        });
                    }
                    Ok(Control::Acknowledged {
                        topics,
                        unattributed: Vec::new(),
                    })
                }
                "heartbeats" => Ok(Control::Pong { request_id: None }),
                _ => Ok(Control::Data),
            }
        } else if let Some(id) = protocol::optional::<u64>(&envelope, "id")? {
            if self.heartbeat_id == Some(id) {
                self.heartbeat_id = None;
                if envelope.contains_key("error") {
                    return Err(ProtocolError::Malformed("public heartbeat refused"));
                }
                return Ok(Control::Pong {
                    request_id: Some(id.to_string()),
                });
            }
            let request = take_request(pending, |key, _| *key == RequestKey::Global(id));
            if let Some(error) = protocol::optional::<RawObject>(&envelope, "error")? {
                let message: String = protocol::read(&error, "message")?;
                return Ok(Control::Refused {
                    topics: request.map(|request| request.topics).unwrap_or_default(),
                    detail: message,
                    still_healthy: false,
                    acknowledged: Vec::new(),
                });
            }
            if !envelope.contains_key("result") {
                return Err(ProtocolError::Missing("result"));
            }
            Ok(Control::Acknowledged {
                topics: request
                    .map(PendingRequest::acknowledged_topics)
                    .unwrap_or_default(),
                unattributed: Vec::new(),
            })
        } else {
            Ok(Control::Data)
        }
    }

    fn subscription_timeout_error(&self) -> Option<Self::Error> {
        Some(ProtocolError::Unestablished(
            "public subscription acknowledgement",
        ))
    }
}
