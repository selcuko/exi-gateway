use super::{
    BinanceEndpoint, BinanceHttpMethod, BinanceRestCall, BinanceSigner, BinanceTimeOffset,
};
use crate::venue::authenticated_from_slice;
use crate::{RestWorkClass, SecretValue, VenueCredentials, VenueEndpoints};
use serde::Deserialize;
use serde_json::Value;
use thiserror::Error;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinancePrivateSessionKind {
    SpotWsApi,
    FuturesListenKey,
}

impl BinancePrivateSessionKind {
    #[must_use]
    pub const fn wallet(self) -> exi_contract::v1::WalletKind {
        match self {
            Self::SpotWsApi => exi_contract::v1::WalletKind::Spot,
            Self::FuturesListenKey => exi_contract::v1::WalletKind::Futures,
        }
    }
}

#[derive(Clone)]
pub struct BinancePrivateSessionToken(SecretValue);

impl std::fmt::Debug for BinancePrivateSessionToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("BinancePrivateSessionToken([REDACTED])")
    }
}

impl BinancePrivateSessionToken {
    #[must_use]
    pub fn expose_secret(&self) -> &str {
        self.0.expose_secret()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinancePrivateAuthAck {
    Accepted,
    Rejected {
        status: Option<u16>,
        code: Option<i64>,
        message: String,
    },
    Data,
}

#[derive(Debug, Error)]
pub enum BinancePrivateSessionError {
    #[error("Binance private-session response is invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Binance private-session response omitted its session token")]
    MissingToken,
    #[error("Binance private-session token is not valid for this lifecycle")]
    UnexpectedToken,
    #[error("Binance private-session WebSocket URL is invalid")]
    InvalidWebSocketUrl,
    #[error("Binance private-session timestamp is invalid")]
    InvalidTimestamp,
}

#[derive(Clone)]
pub struct BinancePrivateLifecycleCodec {
    endpoints: VenueEndpoints,
    signer: BinanceSigner,
    clock: BinanceTimeOffset,
}

impl std::fmt::Debug for BinancePrivateLifecycleCodec {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BinancePrivateLifecycleCodec")
            .field("endpoints", &self.endpoints)
            .field("signer", &self.signer)
            .field("clock", &self.clock)
            .finish()
    }
}

impl BinancePrivateLifecycleCodec {
    #[must_use]
    pub fn new(endpoints: VenueEndpoints, credentials: &VenueCredentials) -> Self {
        Self {
            endpoints,
            signer: BinanceSigner::new(credentials),
            clock: BinanceTimeOffset::default(),
        }
    }

    #[must_use]
    pub fn create_call(kind: BinancePrivateSessionKind) -> Option<BinanceRestCall> {
        lifecycle_endpoint(kind).map(|endpoint| lifecycle_call(endpoint, BinanceHttpMethod::Post))
    }

    pub fn decode_session_token(
        kind: BinancePrivateSessionKind,
        body: &[u8],
    ) -> Result<Option<BinancePrivateSessionToken>, BinancePrivateSessionError> {
        if kind == BinancePrivateSessionKind::SpotWsApi {
            if body.is_empty() {
                return Ok(None);
            }
            return Err(BinancePrivateSessionError::UnexpectedToken);
        }
        let wire: SessionTokenWire = authenticated_from_slice(body)?;
        let token = wire
            .listen_key
            .filter(|token| !token.trim().is_empty())
            .ok_or(BinancePrivateSessionError::MissingToken)?;
        Ok(Some(BinancePrivateSessionToken(SecretValue::new(token))))
    }

    pub fn websocket_url(
        &self,
        kind: BinancePrivateSessionKind,
        token: Option<&BinancePrivateSessionToken>,
    ) -> Result<SecretValue, BinancePrivateSessionError> {
        let value = match kind {
            BinancePrivateSessionKind::SpotWsApi => {
                require_absent_token(token)?;
                self.endpoints.spot_private_ws.to_string()
            }
            BinancePrivateSessionKind::FuturesListenKey => {
                append_token(&self.endpoints.futures_private_ws, require_token(token)?)
            }
        };
        let parsed =
            Url::parse(&value).map_err(|_| BinancePrivateSessionError::InvalidWebSocketUrl)?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            return Err(BinancePrivateSessionError::InvalidWebSocketUrl);
        }
        Ok(SecretValue::new(value))
    }

    pub fn authentication_message(
        &self,
        kind: BinancePrivateSessionKind,
        request_id: &str,
        local_timestamp_ms: i64,
        token: Option<&BinancePrivateSessionToken>,
    ) -> Result<Option<SecretValue>, BinancePrivateSessionError> {
        if local_timestamp_ms < 0 || request_id.trim().is_empty() {
            return Err(BinancePrivateSessionError::InvalidTimestamp);
        }
        let message = match kind {
            BinancePrivateSessionKind::SpotWsApi => {
                require_absent_token(token)?;
                let timestamp_ms = self
                    .clock
                    .signed_timestamp_ms(local_timestamp_ms)
                    .map_err(|_| BinancePrivateSessionError::InvalidTimestamp)?;
                let params = self.signer.ws_api_auth_parameters(timestamp_ms);
                Some(serde_json::json!({
                    "id": request_id,
                    "method": "userDataStream.subscribe.signature",
                    "params": params,
                }))
            }
            BinancePrivateSessionKind::FuturesListenKey => {
                require_token(token)?;
                None
            }
        };
        Ok(message.map(|message| SecretValue::new(message.to_string())))
    }

    pub fn classify_auth_ack(expected_request_id: &str, body: &[u8]) -> BinancePrivateAuthAck {
        let Ok(value) = authenticated_from_slice::<Value>(body) else {
            return BinancePrivateAuthAck::Data;
        };
        if value.get("id").and_then(Value::as_str) != Some(expected_request_id) {
            return BinancePrivateAuthAck::Data;
        }
        let status = value
            .get("status")
            .and_then(Value::as_u64)
            .and_then(|value| u16::try_from(value).ok());
        if status == Some(200) {
            return BinancePrivateAuthAck::Accepted;
        }
        let error = value.get("error");
        BinancePrivateAuthAck::Rejected {
            status,
            code: error
                .and_then(|value| value.get("code"))
                .and_then(Value::as_i64),
            message: error
                .and_then(|value| value.get("msg"))
                .and_then(Value::as_str)
                .unwrap_or("Binance private-session authentication rejected")
                .to_owned(),
        }
    }

    #[must_use]
    pub fn keepalive_call(kind: BinancePrivateSessionKind) -> Option<BinanceRestCall> {
        lifecycle_endpoint(kind).map(|endpoint| lifecycle_call(endpoint, BinanceHttpMethod::Put))
    }

    #[must_use]
    pub fn close_call(kind: BinancePrivateSessionKind) -> Option<BinanceRestCall> {
        lifecycle_endpoint(kind).map(|endpoint| lifecycle_call(endpoint, BinanceHttpMethod::Delete))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionTokenWire {
    #[serde(default)]
    listen_key: Option<String>,
}

fn lifecycle_endpoint(kind: BinancePrivateSessionKind) -> Option<BinanceEndpoint> {
    match kind {
        BinancePrivateSessionKind::SpotWsApi => None,
        BinancePrivateSessionKind::FuturesListenKey => Some(BinanceEndpoint::FuturesListenKey),
    }
}

// Binance names the futures listen key by the request's API key.
fn lifecycle_call(endpoint: BinanceEndpoint, method: BinanceHttpMethod) -> BinanceRestCall {
    BinanceRestCall::new(
        endpoint,
        method,
        Vec::new(),
        RestWorkClass::PrivateSessionMaintenance,
    )
}

fn require_token(
    token: Option<&BinancePrivateSessionToken>,
) -> Result<&str, BinancePrivateSessionError> {
    token
        .map(BinancePrivateSessionToken::expose_secret)
        .ok_or(BinancePrivateSessionError::MissingToken)
}

fn require_absent_token(
    token: Option<&BinancePrivateSessionToken>,
) -> Result<(), BinancePrivateSessionError> {
    if token.is_some() {
        return Err(BinancePrivateSessionError::UnexpectedToken);
    }
    Ok(())
}

fn append_token(base: &Url, token: &str) -> String {
    format!("{}/{}", base.as_str().trim_end_matches('/'), token)
}
