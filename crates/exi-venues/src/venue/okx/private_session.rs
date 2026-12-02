use crate::venue::{authenticated_from_slice, hmac_sha256};
use crate::{SecretValue, VenueCredentials, VenueEndpoints};
use base64::Engine;
use serde_json::Value;
use std::fmt;
use std::time::Duration;
use thiserror::Error;
use url::Url;

const LOGIN_REQUEST_PATH: &str = "/users/self/verify";
pub const OKX_PRIVATE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);
pub const OKX_PRIVATE_CHANNELS: [&str; 3] = ["orders", "account", "positions"];
pub const OKX_PRIVATE_SUBSCRIPTION_IDS: [&str; 4] =
    ["orders:SPOT", "orders:SWAP", "account:*", "positions:SWAP"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OkxPrivateControlFrame {
    Data,
    LoginAccepted {
        connection_id: Option<String>,
    },
    LoginRejected {
        code: Option<String>,
        message: String,
    },
    SubscribeAccepted {
        channel: String,
        instrument_type: Option<String>,
    },
    SubscribeRejected {
        channel: Option<String>,
        code: Option<String>,
        message: String,
    },
    ConnectionCount {
        channel: String,
        count: u32,
    },
    ConnectionCountRejected {
        channel: String,
        count: u32,
    },
    Error {
        code: Option<String>,
        message: String,
    },
    Pong,
}

#[derive(Debug, Error)]
pub enum OkxPrivateSessionError {
    #[error("OKX private WebSocket requires one shared spot/futures endpoint")]
    SplitPrivateEndpoints,
    #[error("OKX private WebSocket endpoint must use ws or wss")]
    InvalidWebSocketUrl,
    #[error("OKX private WebSocket credentials require a passphrase")]
    MissingPassphrase,
    #[error("OKX private WebSocket timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("invalid OKX private WebSocket control JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("OKX private WebSocket control frame omitted {0}")]
    Missing(&'static str),
}

#[derive(Clone)]
pub struct OkxPrivateLifecycleCodec {
    websocket_url: Url,
    business: bool,
    api_key: SecretValue,
    api_secret: SecretValue,
    passphrase: SecretValue,
}

impl fmt::Debug for OkxPrivateLifecycleCodec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OkxPrivateLifecycleCodec")
            .field("websocket_url", &self.websocket_url)
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .field("passphrase", &"[REDACTED]")
            .finish()
    }
}

impl OkxPrivateLifecycleCodec {
    pub fn new(
        endpoints: &VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, OkxPrivateSessionError> {
        if endpoints.spot_private_ws != endpoints.futures_private_ws {
            return Err(OkxPrivateSessionError::SplitPrivateEndpoints);
        }
        if !matches!(endpoints.spot_private_ws.scheme(), "ws" | "wss") {
            return Err(OkxPrivateSessionError::InvalidWebSocketUrl);
        }
        let passphrase = credentials
            .api_passphrase
            .as_ref()
            .filter(|value| !value.expose_secret().is_empty())
            .cloned()
            .ok_or(OkxPrivateSessionError::MissingPassphrase)?;
        Ok(Self {
            websocket_url: endpoints.spot_private_ws.clone(),
            business: false,
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
            passphrase,
        })
    }

    pub(super) fn business(
        endpoints: &VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, OkxPrivateSessionError> {
        let mut lifecycle = Self::new(endpoints, credentials)?;
        if endpoints.spot_business_ws != endpoints.futures_business_ws {
            return Err(OkxPrivateSessionError::SplitPrivateEndpoints);
        }
        lifecycle.websocket_url = endpoints.spot_business_ws.clone();
        lifecycle.business = true;
        Ok(lifecycle)
    }
    pub(super) fn source(&self) -> crate::venue::private_runner::PrivateSource {
        if self.business {
            super::private_worker::BUSINESS_SOURCE
        } else {
            super::private_worker::PRIVATE_SOURCE
        }
    }
    pub(super) fn channels(&self) -> &'static [&'static str] {
        if self.business {
            &["orders-algo", "algo-advance"]
        } else {
            &OKX_PRIVATE_CHANNELS
        }
    }
    pub(super) fn subscription_ids(&self) -> &'static [&'static str] {
        if self.business {
            &[
                "orders-algo:SPOT",
                "orders-algo:SWAP",
                "algo-advance:SPOT",
                "algo-advance:SWAP",
            ]
        } else {
            &OKX_PRIVATE_SUBSCRIPTION_IDS
        }
    }
    pub(super) fn subscribe(&self) -> String {
        if self.business {
            serde_json::json!({"op":"subscribe","args":[{"channel":"orders-algo","instType":"SPOT"},{"channel":"orders-algo","instType":"SWAP"},{"channel":"algo-advance","instType":"SPOT"},{"channel":"algo-advance","instType":"SWAP"}]}).to_string()
        } else {
            Self::subscription_message()
        }
    }

    #[must_use]
    pub const fn websocket_url(&self) -> &Url {
        &self.websocket_url
    }

    pub fn authentication_message(
        &self,
        local_timestamp_ms: i64,
    ) -> Result<SecretValue, OkxPrivateSessionError> {
        let timestamp_seconds = local_timestamp_ms
            .checked_div(1_000)
            .filter(|value| *value >= 0)
            .ok_or(OkxPrivateSessionError::InvalidTimestamp)?;
        let timestamp = timestamp_seconds.to_string();
        let preimage = format!("{timestamp}GET{LOGIN_REQUEST_PATH}");
        let signature = base64::engine::general_purpose::STANDARD.encode(hmac_sha256(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        ));
        Ok(SecretValue::new(
            serde_json::json!({
                "op": "login",
                "args": [{
                    "apiKey": self.api_key.expose_secret(),
                    "passphrase": self.passphrase.expose_secret(),
                    "timestamp": timestamp,
                    "sign": signature,
                }],
            })
            .to_string(),
        ))
    }

    #[must_use]
    pub fn subscription_message() -> String {
        serde_json::json!({
            "op": "subscribe",
            "args": [
                {"channel": "orders", "instType": "SPOT"},
                {"channel": "orders", "instType": "SWAP"},
                {
                    "channel": "account",
                    "extraParams": "{\"updateInterval\":\"0\"}",
                },
                {
                    "channel": "positions",
                    "instType": "SWAP",
                    "extraParams": "{\"updateInterval\":\"0\"}",
                },
            ],
        })
        .to_string()
    }

    #[must_use]
    pub fn ping_message() -> &'static str {
        "ping"
    }

    pub fn classify_control_frame(
        body: &[u8],
    ) -> Result<OkxPrivateControlFrame, OkxPrivateSessionError> {
        if body == b"pong" {
            return Ok(OkxPrivateControlFrame::Pong);
        }
        let value: Value = authenticated_from_slice(body)?;
        let object = value
            .as_object()
            .ok_or(OkxPrivateSessionError::Missing("root object"))?;
        let Some(event) = object.get("event").and_then(Value::as_str) else {
            return Ok(OkxPrivateControlFrame::Data);
        };
        let code = optional_stringish(object, "code")?;
        let message = optional_stringish(object, "msg")?.unwrap_or_default();
        match event {
            "login" if code.as_deref().is_none_or(|value| value == "0") => {
                Ok(OkxPrivateControlFrame::LoginAccepted {
                    connection_id: optional_stringish(object, "connId")?
                        .filter(|value| !value.is_empty()),
                })
            }
            "login" => Ok(OkxPrivateControlFrame::LoginRejected { code, message }),
            "subscribe" => {
                let channel = object
                    .get("arg")
                    .and_then(Value::as_object)
                    .and_then(|arg| arg.get("channel"))
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .map(ToOwned::to_owned);
                if code.as_deref().is_none_or(|value| value == "0") {
                    Ok(OkxPrivateControlFrame::SubscribeAccepted {
                        channel: channel.ok_or(OkxPrivateSessionError::Missing("arg.channel"))?,
                        instrument_type: object
                            .get("arg")
                            .and_then(Value::as_object)
                            .and_then(|arg| arg.get("instType"))
                            .and_then(Value::as_str)
                            .filter(|value| !value.is_empty())
                            .map(ToOwned::to_owned),
                    })
                } else {
                    Ok(OkxPrivateControlFrame::SubscribeRejected {
                        channel,
                        code,
                        message,
                    })
                }
            }
            "error" => Ok(OkxPrivateControlFrame::Error { code, message }),
            "channel-conn-count" | "channel-conn-count-error" => {
                let channel = optional_stringish(object, "channel")?
                    .filter(|value| !value.is_empty())
                    .ok_or(OkxPrivateSessionError::Missing("channel"))?;
                let count = optional_stringish(object, "connCount")?
                    .ok_or(OkxPrivateSessionError::Missing("connCount"))?
                    .parse()
                    .map_err(|_| OkxPrivateSessionError::Missing("connCount"))?;
                if event == "channel-conn-count" {
                    Ok(OkxPrivateControlFrame::ConnectionCount { channel, count })
                } else {
                    Ok(OkxPrivateControlFrame::ConnectionCountRejected { channel, count })
                }
            }
            _ => Ok(OkxPrivateControlFrame::Error {
                code,
                message: if message.is_empty() {
                    format!("unsupported OKX private control event {event}")
                } else {
                    message
                },
            }),
        }
    }
}

#[must_use]
pub fn private_subscription_id(
    channel: &str,
    instrument_type: Option<&str>,
) -> Option<&'static str> {
    match (channel, instrument_type) {
        ("orders-algo", Some("SPOT")) => Some("orders-algo:SPOT"),
        ("orders-algo", Some("SWAP")) => Some("orders-algo:SWAP"),
        ("algo-advance", Some("SPOT")) => Some("algo-advance:SPOT"),
        ("algo-advance", Some("SWAP")) => Some("algo-advance:SWAP"),
        ("orders", Some("SPOT")) => Some("orders:SPOT"),
        ("orders", Some("SWAP")) => Some("orders:SWAP"),
        ("account", None) => Some("account:*"),
        ("positions", Some("SWAP")) => Some("positions:SWAP"),
        _ => None,
    }
}

fn optional_stringish(
    object: &serde_json::Map<String, Value>,
    field: &'static str,
) -> Result<Option<String>, OkxPrivateSessionError> {
    match object.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(Value::Number(value)) => Ok(Some(value.to_string())),
        Some(_) => Err(OkxPrivateSessionError::Missing(field)),
    }
}
