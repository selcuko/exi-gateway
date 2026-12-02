use super::{MexcEndpoint, MexcHttpMethod, MexcRequestError, MexcRestCall};
use crate::venue::authenticated_from_slice;
use crate::{SecretValue, VenueEndpoints};
use serde::Deserialize;
use serde_json::Value;
use std::fmt;
use std::time::Duration;
use thiserror::Error;
use url::Url;

pub const MEXC_SPOT_PRIVATE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30 * 60);
/// MEXC closes a spot socket that sends nothing for 60 s (observed 2026-10-01:
/// every private session ended 60 s after it was ready). EXI's public spot
/// session pings at the same interval.
pub const MEXC_SPOT_PRIVATE_PING_INTERVAL: Duration = Duration::from_secs(20);
pub const MEXC_SPOT_PRIVATE_TOPICS: [&str; 3] = [
    "spot@private.orders.v3.api.pb",
    "spot@private.deals.v3.api.pb",
    "spot@private.account.v3.api.pb",
];

/// MEXC's spot private control answers. A subscription is acknowledged with
/// `code` 0 and the subscribed channels echoed in `msg`, so the accepted variant
/// carries that acknowledgement: a mismatch against the request stays visible
/// instead of being inferred.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MexcSpotPrivateControlFrame {
    /// A text frame that is no control answer. MEXC sends private data only as
    /// binary protobuf frames, so EXI does not decode it.
    NotControl,
    SubscriptionAccepted {
        acknowledgement: String,
    },
    SubscriptionRejected {
        code: Option<i64>,
        message: String,
    },
    Pong,
}

#[derive(Debug, Error)]
pub enum MexcSpotPrivateSessionError {
    #[error(transparent)]
    Request(#[from] MexcRequestError),
    #[error("invalid MEXC spot private-session JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("MEXC spot private-session response omitted listenKey")]
    MissingListenKey,
    #[error("MEXC spot private WebSocket endpoint must use ws or wss")]
    InvalidWebSocketUrl,
}

#[derive(Clone)]
pub struct MexcSpotPrivateSessionToken(SecretValue);

impl fmt::Debug for MexcSpotPrivateSessionToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("MexcSpotPrivateSessionToken([REDACTED])")
    }
}

impl MexcSpotPrivateSessionToken {
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        self.0.expose_secret()
    }
}

#[derive(Clone)]
pub struct MexcSpotPrivateLifecycleCodec {
    websocket_url: Url,
}

impl fmt::Debug for MexcSpotPrivateLifecycleCodec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MexcSpotPrivateLifecycleCodec")
            .field(
                "websocket_origin",
                &self.websocket_url.origin().ascii_serialization(),
            )
            .field("websocket_path", &self.websocket_url.path())
            .finish()
    }
}

impl MexcSpotPrivateLifecycleCodec {
    pub fn new(endpoints: &VenueEndpoints) -> Result<Self, MexcSpotPrivateSessionError> {
        if !matches!(endpoints.spot_private_ws.scheme(), "ws" | "wss") {
            return Err(MexcSpotPrivateSessionError::InvalidWebSocketUrl);
        }
        Ok(Self {
            websocket_url: endpoints.spot_private_ws.clone(),
        })
    }

    pub fn create_call() -> Result<MexcRestCall, MexcSpotPrivateSessionError> {
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotUserDataStream,
            MexcHttpMethod::Post,
            Vec::<(String, String)>::new(),
            None,
        )?)
    }

    pub fn decode_session_token(
        body: &[u8],
    ) -> Result<MexcSpotPrivateSessionToken, MexcSpotPrivateSessionError> {
        let wire: SessionTokenWire = authenticated_from_slice(body)?;
        let listen_key = wire
            .listen_key
            .filter(|value| !value.trim().is_empty())
            .ok_or(MexcSpotPrivateSessionError::MissingListenKey)?;
        Ok(MexcSpotPrivateSessionToken(SecretValue::new(listen_key)))
    }

    pub fn websocket_url(
        &self,
        token: &MexcSpotPrivateSessionToken,
    ) -> Result<SecretValue, MexcSpotPrivateSessionError> {
        let mut url = self.websocket_url.clone();
        url.query_pairs_mut()
            .append_pair("listenKey", token.expose_secret());
        if !matches!(url.scheme(), "ws" | "wss") {
            return Err(MexcSpotPrivateSessionError::InvalidWebSocketUrl);
        }
        Ok(SecretValue::new(url.to_string()))
    }

    #[must_use]
    pub fn subscription_message() -> String {
        serde_json::json!({
            "method": "SUBSCRIPTION",
            "params": MEXC_SPOT_PRIVATE_TOPICS,
        })
        .to_string()
    }

    #[must_use]
    pub fn ping_message() -> &'static str {
        r#"{"method":"PING"}"#
    }

    pub fn keepalive_call(
        token: &MexcSpotPrivateSessionToken,
    ) -> Result<MexcRestCall, MexcSpotPrivateSessionError> {
        lifecycle_call(MexcHttpMethod::Put, token)
    }

    pub fn close_call(
        token: &MexcSpotPrivateSessionToken,
    ) -> Result<MexcRestCall, MexcSpotPrivateSessionError> {
        lifecycle_call(MexcHttpMethod::Delete, token)
    }

    pub fn classify_control_frame(
        body: &[u8],
    ) -> Result<MexcSpotPrivateControlFrame, MexcSpotPrivateSessionError> {
        let value: Value = authenticated_from_slice(body)?;
        let Some(object) = value.as_object() else {
            return Ok(MexcSpotPrivateControlFrame::NotControl);
        };
        if object.contains_key("channel") {
            return Ok(MexcSpotPrivateControlFrame::NotControl);
        }
        let code = object.get("code").and_then(json_i64);
        let message = object
            .get("msg")
            .or_else(|| object.get("message"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        match code {
            // The PONG reply is the one documented control answer whose text is
            // fixed: {"id":0,"code":0,"msg":"PONG"}.
            Some(0) if message.eq_ignore_ascii_case("PONG") => {
                Ok(MexcSpotPrivateControlFrame::Pong)
            }
            // Every other code-0 answer accepts the request: MEXC documents the
            // subscription answer as {"id":0,"code":0,"msg":"<channel>"} where
            // "if the msg in the response matches the corresponding request
            // field, it indicates that the request was sent successfully". A
            // literal "SUCCESS" is not part of the spot protocol, so requiring
            // it made every real subscription wait for an answer that never
            // came.
            Some(0) => Ok(MexcSpotPrivateControlFrame::SubscriptionAccepted {
                acknowledgement: message.to_owned(),
            }),
            Some(code) => Ok(MexcSpotPrivateControlFrame::SubscriptionRejected {
                code: Some(code),
                message: if message.is_empty() {
                    "MEXC spot subscription was refused without a message".to_owned()
                } else {
                    message.to_owned()
                },
            }),
            None => Ok(MexcSpotPrivateControlFrame::NotControl),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionTokenWire {
    listen_key: Option<String>,
}

/// The listen key goes in the signed query: MEXC refused a `DELETE` that
/// carried it as a JSON body with 700002, "Signature for this request is not
/// valid" (observed 2026-10-01).
fn lifecycle_call(
    method: MexcHttpMethod,
    token: &MexcSpotPrivateSessionToken,
) -> Result<MexcRestCall, MexcSpotPrivateSessionError> {
    Ok(MexcRestCall::new(
        MexcEndpoint::SpotUserDataStream,
        method,
        [("listenKey", token.expose_secret())],
        None,
    )?)
}

pub(super) fn json_i64(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_str().and_then(|raw| raw.parse().ok()))
}
