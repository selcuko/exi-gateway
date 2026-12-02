use super::mexc_futures_wire_symbol;
use crate::venue::{authenticated_from_slice, hmac_sha256_hex};
use crate::{SecretValue, VenueConfig};
use exi_contract::v1;
use serde_json::Value;
use std::fmt;
use std::time::Duration;
use thiserror::Error;
use url::Url;

pub const MEXC_FUTURES_PRIVATE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
pub const MEXC_FUTURES_PRIVATE_FILTERS: [&str; 4] = ["order", "order.deal", "position", "asset"];

/// MEXC's futures private control answers. `rs.error` is the venue's failure
/// answer for every private command ("Success: none, failure: return the
/// corresponding error message, channel = rs.error"), so it names no command
/// and the caller keeps the phase it failed in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MexcFuturesPrivateControlFrame {
    Data,
    AuthenticationAccepted,
    AuthenticationRejected { message: String },
    FilterAccepted,
    FilterRejected { message: String },
    VenueError { message: String },
    Pong,
}

#[derive(Debug, Error)]
pub enum MexcFuturesPrivateSessionError {
    #[error("MEXC futures private-session configuration names another venue")]
    WrongVenue,
    #[error("MEXC futures private session requires configured credentials")]
    MissingCredentials,
    #[error("MEXC futures private WebSocket endpoint must use ws or wss")]
    InvalidWebSocketUrl,
    #[error("MEXC futures private login timestamp must be nonnegative")]
    InvalidTimestamp,
    #[error("MEXC futures private filter symbol is unsupported: {0}")]
    InvalidSymbol(String),
    #[error("invalid MEXC futures private-session JSON")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone)]
pub struct MexcFuturesPrivateLifecycleCodec {
    websocket_url: Url,
    api_key: SecretValue,
    api_secret: SecretValue,
}

impl fmt::Debug for MexcFuturesPrivateLifecycleCodec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcFuturesPrivateLifecycleCodec")
            .field(
                "websocket_origin",
                &self.websocket_url.origin().ascii_serialization(),
            )
            .field("websocket_path", &self.websocket_url.path())
            .field("credentials", &"[REDACTED]")
            .finish()
    }
}

impl MexcFuturesPrivateLifecycleCodec {
    pub fn new(config: &VenueConfig) -> Result<Self, MexcFuturesPrivateSessionError> {
        if config.venue != v1::ExiVenue::Mexc {
            return Err(MexcFuturesPrivateSessionError::WrongVenue);
        }
        if !matches!(config.endpoints().futures_private_ws.scheme(), "ws" | "wss") {
            return Err(MexcFuturesPrivateSessionError::InvalidWebSocketUrl);
        }
        let credentials = config
            .credentials
            .as_ref()
            .ok_or(MexcFuturesPrivateSessionError::MissingCredentials)?;
        Ok(Self {
            websocket_url: config.endpoints().futures_private_ws.clone(),
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
        })
    }

    #[must_use]
    pub fn websocket_url(&self) -> &Url {
        &self.websocket_url
    }

    pub fn login_message(
        &self,
        request_time_ms: i64,
    ) -> Result<SecretValue, MexcFuturesPrivateSessionError> {
        if request_time_ms < 0 {
            return Err(MexcFuturesPrivateSessionError::InvalidTimestamp);
        }
        let request_time = request_time_ms.to_string();
        let preimage = format!("{}{request_time}", self.api_key.expose_secret());
        let signature = hmac_sha256_hex(
            self.api_secret.expose_secret().as_bytes(),
            preimage.as_bytes(),
        );
        Ok(SecretValue::new(
            serde_json::json!({
                "method":"login",
                "subscribe":false,
                "param":{
                    "apiKey":self.api_key.expose_secret(),
                    "signature":signature,
                    "reqTime":request_time,
                },
            })
            .to_string(),
        ))
    }

    pub fn filter_message(symbols: &[String]) -> Result<String, MexcFuturesPrivateSessionError> {
        let filters = if symbols.is_empty() {
            MEXC_FUTURES_PRIVATE_FILTERS
                .iter()
                .map(|filter| serde_json::json!({"filter":filter}))
                .collect::<Vec<_>>()
        } else {
            let rules = symbols
                .iter()
                .map(|symbol| {
                    mexc_futures_wire_symbol(symbol).ok_or_else(|| {
                        MexcFuturesPrivateSessionError::InvalidSymbol(symbol.clone())
                    })
                })
                .collect::<Result<Vec<_>, _>>()?;
            ["order", "order.deal", "position"]
                .into_iter()
                .map(|filter| serde_json::json!({"filter":filter,"rules":rules}))
                .chain(std::iter::once(serde_json::json!({"filter":"asset"})))
                .collect::<Vec<_>>()
        };
        Ok(serde_json::json!({
            "method":"personal.filter",
            "param":{"filters":filters},
        })
        .to_string())
    }

    #[must_use]
    pub fn ping_message() -> &'static str {
        r#"{"method":"ping"}"#
    }

    pub fn classify_control_frame(
        body: &[u8],
    ) -> Result<MexcFuturesPrivateControlFrame, MexcFuturesPrivateSessionError> {
        let value: Value = authenticated_from_slice(body)?;
        let Some(root) = value.as_object() else {
            return Ok(MexcFuturesPrivateControlFrame::Data);
        };
        let channel = root
            .get("channel")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let data = root.get("data").and_then(Value::as_str).unwrap_or_default();
        match channel {
            "rs.login" if data.eq_ignore_ascii_case("success") => {
                Ok(MexcFuturesPrivateControlFrame::AuthenticationAccepted)
            }
            "rs.login" => Ok(MexcFuturesPrivateControlFrame::AuthenticationRejected {
                message: nonempty_message(data, "MEXC futures authentication rejected"),
            }),
            "rs.personal.filter" if data.eq_ignore_ascii_case("success") => {
                Ok(MexcFuturesPrivateControlFrame::FilterAccepted)
            }
            "rs.personal.filter" => Ok(MexcFuturesPrivateControlFrame::FilterRejected {
                message: nonempty_message(data, "MEXC futures private filters rejected"),
            }),
            "rs.error" => {
                let message = root
                    .get("data")
                    .map(|value| {
                        value
                            .as_str()
                            .map_or_else(|| value.to_string(), str::to_owned)
                    })
                    .unwrap_or_else(|| "MEXC futures private session error".to_owned());
                Ok(MexcFuturesPrivateControlFrame::VenueError { message })
            }
            "pong" => Ok(MexcFuturesPrivateControlFrame::Pong),
            _ if root.get("method").and_then(Value::as_str) == Some("ping") => {
                Ok(MexcFuturesPrivateControlFrame::Pong)
            }
            _ => Ok(MexcFuturesPrivateControlFrame::Data),
        }
    }
}

fn nonempty_message(value: &str, fallback: &str) -> String {
    if value.trim().is_empty() {
        fallback.to_owned()
    } else {
        value.to_owned()
    }
}
