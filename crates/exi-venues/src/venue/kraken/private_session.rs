use crate::venue::{authenticated_from_slice, hmac_sha512};
use crate::{SecretValue, VenueConfig};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;
use url::Url;

pub const KRAKEN_PRIVATE_KEEPALIVE_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(30);
pub const KRAKEN_SPOT_PRIVATE_CHANNELS: &[&str] = &["executions", "balances"];
pub const KRAKEN_FUTURES_PRIVATE_FEEDS: &[&str] =
    &["fills", "open_orders_verbose", "open_positions", "balances"];

#[derive(Debug, Error)]
pub enum KrakenPrivateSessionError {
    #[error(transparent)]
    Settings(#[from] crate::venue::settings::VenueSettingsError),
    #[error("Kraken private-session credentials are unavailable")]
    MissingCredentials,
    #[error("Kraken Futures API secret is invalid base64")]
    InvalidSecret,
    #[error("Kraken private-session response is malformed")]
    Malformed,
    #[error("Kraken private-session request serialization failed")]
    Serialization,
}

#[derive(Debug, Clone)]
pub struct KrakenPrivateLifecycleCodec {
    spot_url: Url,
    futures_url: Url,
    futures_api_key: SecretValue,
    futures_secret: SecretValue,
}

impl KrakenPrivateLifecycleCodec {
    pub fn new(config: &VenueConfig) -> Result<Self, KrakenPrivateSessionError> {
        let futures = config
            .settings
            .require::<super::config::Settings>()?
            .futures_credentials
            .as_ref()
            .ok_or(KrakenPrivateSessionError::MissingCredentials)?;
        Ok(Self {
            spot_url: config.endpoints().spot_private_ws,
            futures_url: config.endpoints().futures_private_ws,
            futures_api_key: futures.api_key.clone(),
            futures_secret: futures.api_secret.clone(),
        })
    }

    #[must_use]
    pub const fn spot_url(&self) -> &Url {
        &self.spot_url
    }

    #[must_use]
    pub const fn futures_url(&self) -> &Url {
        &self.futures_url
    }

    pub fn decode_spot_token(body: &[u8]) -> Result<SecretValue, KrakenPrivateSessionError> {
        let value: Value =
            authenticated_from_slice(body).map_err(|_| KrakenPrivateSessionError::Malformed)?;
        let errors = value
            .get("error")
            .and_then(Value::as_array)
            .ok_or(KrakenPrivateSessionError::Malformed)?;
        if !errors.is_empty() {
            return Err(KrakenPrivateSessionError::Malformed);
        }
        let token = value
            .get("result")
            .and_then(|result| result.get("token"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or(KrakenPrivateSessionError::Malformed)?;
        let expires = value
            .get("result")
            .and_then(|result| result.get("expires"))
            .and_then(Value::as_u64)
            .filter(|value| *value > 0)
            .ok_or(KrakenPrivateSessionError::Malformed)?;
        let _ = expires;
        Ok(SecretValue::new(token.to_owned()))
    }

    pub fn spot_subscription(
        channel: &str,
        token: &SecretValue,
    ) -> Result<SecretValue, KrakenPrivateSessionError> {
        if !KRAKEN_SPOT_PRIVATE_CHANNELS.contains(&channel) {
            return Err(KrakenPrivateSessionError::Malformed);
        }
        let mut params = serde_json::json!({
            "channel": channel,
            "token": token.expose_secret(),
        });
        if channel == "executions" {
            params["snap_orders"] = Value::Bool(true);
            params["snap_trades"] = Value::Bool(false);
            params["order_status"] = Value::Bool(true);
        } else {
            params["snapshot"] = Value::Bool(true);
        }
        let message = serde_json::to_string(&serde_json::json!({
            "method": "subscribe",
            "params": params,
        }))
        .map_err(|_| KrakenPrivateSessionError::Serialization)?;
        Ok(SecretValue::new(message))
    }

    pub fn futures_challenge_request(&self) -> Result<SecretValue, KrakenPrivateSessionError> {
        let message = serde_json::to_string(&serde_json::json!({
            "event": "challenge",
            "api_key": self.futures_api_key.expose_secret(),
        }))
        .map_err(|_| KrakenPrivateSessionError::Serialization)?;
        Ok(SecretValue::new(message))
    }

    pub fn decode_futures_challenge(body: &[u8]) -> Result<String, KrakenPrivateSessionError> {
        let value: Value =
            authenticated_from_slice(body).map_err(|_| KrakenPrivateSessionError::Malformed)?;
        if value.get("event").and_then(Value::as_str) != Some("challenge") {
            return Err(KrakenPrivateSessionError::Malformed);
        }
        value
            .get("message")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(ToOwned::to_owned)
            .ok_or(KrakenPrivateSessionError::Malformed)
    }

    pub fn futures_subscriptions(
        &self,
        challenge: &str,
    ) -> Result<Vec<SecretValue>, KrakenPrivateSessionError> {
        let decoded = STANDARD
            .decode(self.futures_secret.expose_secret())
            .map_err(|_| KrakenPrivateSessionError::InvalidSecret)?;
        if decoded.is_empty() || challenge.is_empty() {
            return Err(KrakenPrivateSessionError::InvalidSecret);
        }
        let signature =
            STANDARD.encode(hmac_sha512(&decoded, &Sha256::digest(challenge.as_bytes())));
        KRAKEN_FUTURES_PRIVATE_FEEDS
            .iter()
            .map(|feed| {
                serde_json::to_string(&serde_json::json!({
                    "event": "subscribe",
                    "feed": feed,
                    "api_key": self.futures_api_key.expose_secret(),
                    "original_challenge": challenge,
                    "signed_challenge": signature,
                }))
                .map(SecretValue::new)
                .map_err(|_| KrakenPrivateSessionError::Serialization)
            })
            .collect()
    }

    #[must_use]
    pub fn futures_ping_message() -> &'static str {
        r#"{"event":"ping"}"#
    }

    #[must_use]
    pub fn spot_ping_message() -> &'static str {
        r#"{"method":"ping"}"#
    }
}
