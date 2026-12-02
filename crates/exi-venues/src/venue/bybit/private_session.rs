use crate::venue::{authenticated_from_slice, hmac_sha256_hex};
use crate::{SecretValue, VenueCredentials, VenueEndpoints};
use serde_json::Value;
use std::fmt;
use std::time::Duration;
use thiserror::Error;
use url::Url;

const AUTH_EXPIRES_OFFSET_MS: i64 = 10_000;
pub const BYBIT_PRIVATE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(20);
pub const BYBIT_PRIVATE_TOPICS: [&str; 4] = ["order", "execution", "wallet", "position"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BybitPrivateControlFrame {
    Data,
    AuthAccepted { connection_id: Option<String> },
    AuthRejected { code: Option<i64>, message: String },
    SubscribeAccepted,
    SubscribeRejected { code: Option<i64>, message: String },
    Pong,
}

#[derive(Debug, Error)]
pub enum BybitPrivateSessionError {
    #[error("Bybit unified private WebSocket requires one shared spot/futures endpoint")]
    SplitPrivateEndpoints,
    #[error("Bybit private WebSocket endpoint must use ws or wss")]
    InvalidWebSocketUrl,
    #[error("Bybit private WebSocket timestamp must be nonnegative and in range")]
    InvalidTimestamp,
    #[error("invalid Bybit private WebSocket control JSON: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone)]
pub struct BybitPrivateLifecycleCodec {
    websocket_url: Url,
    api_key: SecretValue,
    api_secret: SecretValue,
}

impl fmt::Debug for BybitPrivateLifecycleCodec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BybitPrivateLifecycleCodec")
            .field("websocket_url", &self.websocket_url)
            .field("api_key", &"[REDACTED]")
            .field("api_secret", &"[REDACTED]")
            .finish()
    }
}

impl BybitPrivateLifecycleCodec {
    pub fn new(
        endpoints: &VenueEndpoints,
        credentials: &VenueCredentials,
    ) -> Result<Self, BybitPrivateSessionError> {
        if endpoints.spot_private_ws != endpoints.futures_private_ws {
            return Err(BybitPrivateSessionError::SplitPrivateEndpoints);
        }
        if !matches!(endpoints.spot_private_ws.scheme(), "ws" | "wss") {
            return Err(BybitPrivateSessionError::InvalidWebSocketUrl);
        }
        Ok(Self {
            websocket_url: endpoints.spot_private_ws.clone(),
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
        })
    }

    #[must_use]
    pub const fn websocket_url(&self) -> &Url {
        &self.websocket_url
    }

    pub fn authentication_message(
        &self,
        local_timestamp_ms: i64,
    ) -> Result<SecretValue, BybitPrivateSessionError> {
        if local_timestamp_ms < 0 {
            return Err(BybitPrivateSessionError::InvalidTimestamp);
        }
        let expires = local_timestamp_ms
            .checked_add(AUTH_EXPIRES_OFFSET_MS)
            .ok_or(BybitPrivateSessionError::InvalidTimestamp)?;
        let preimage = format!("GET/realtime{expires}");
        let signature = hmac_sha256_hex(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        );
        Ok(SecretValue::new(
            serde_json::json!({
                "op": "auth",
                "args": [self.api_key.expose_secret(), expires, signature],
            })
            .to_string(),
        ))
    }

    #[must_use]
    pub fn subscription_message() -> String {
        serde_json::json!({
            "op": "subscribe",
            "args": BYBIT_PRIVATE_TOPICS,
        })
        .to_string()
    }

    #[must_use]
    pub fn ping_message() -> &'static str {
        r#"{"op":"ping"}"#
    }

    pub fn classify_control_frame(
        body: &[u8],
    ) -> Result<BybitPrivateControlFrame, BybitPrivateSessionError> {
        let value: Value = authenticated_from_slice(body)?;
        let Some(object) = value.as_object() else {
            return Ok(BybitPrivateControlFrame::Data);
        };
        let Some(operation) = object.get("op").and_then(Value::as_str) else {
            return Ok(BybitPrivateControlFrame::Data);
        };
        match operation {
            "auth" => {
                if object.get("success").and_then(Value::as_bool) == Some(true) {
                    Ok(BybitPrivateControlFrame::AuthAccepted {
                        connection_id: optional_control_string(object, "conn_id"),
                    })
                } else {
                    Ok(BybitPrivateControlFrame::AuthRejected {
                        code: control_code(object),
                        message: control_message(object, "Bybit private authentication rejected"),
                    })
                }
            }
            "subscribe" => {
                if object.get("success").and_then(Value::as_bool) == Some(true) {
                    Ok(BybitPrivateControlFrame::SubscribeAccepted)
                } else {
                    Ok(BybitPrivateControlFrame::SubscribeRejected {
                        code: control_code(object),
                        message: control_message(object, "Bybit private subscription rejected"),
                    })
                }
            }
            "pong" => Ok(BybitPrivateControlFrame::Pong),
            _ => Ok(BybitPrivateControlFrame::Data),
        }
    }
}

fn optional_control_string(object: &serde_json::Map<String, Value>, field: &str) -> Option<String> {
    object
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn control_code(object: &serde_json::Map<String, Value>) -> Option<i64> {
    object
        .get("retCode")
        .or_else(|| object.get("ret_code"))
        .and_then(Value::as_i64)
}

fn control_message(object: &serde_json::Map<String, Value>, fallback: &str) -> String {
    object
        .get("ret_msg")
        .or_else(|| object.get("retMsg"))
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}
