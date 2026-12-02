use exi_contract::v1;
use serde_json::json;
use url::Url;

use crate::venue::signing::{jwt_nonce, Es256Key, JwtSigningError};
use crate::{SecretValue, VenueCredentials};

use super::protocol::{self, ProtocolError};

#[derive(Clone)]
pub struct CdpSigner {
    identifier: SecretValue,
    key: Es256Key,
}

impl CdpSigner {
    pub fn new(credentials: &VenueCredentials) -> Result<Self, JwtSigningError> {
        let parts = credentials
            .api_key
            .expose_secret()
            .split('/')
            .collect::<Vec<_>>();
        if !matches!(parts.as_slice(), ["organizations", organization, "apiKeys", key] if !organization.is_empty() && !key.is_empty())
        {
            return Err(JwtSigningError::InvalidClaims);
        }
        Ok(Self {
            identifier: credentials.api_key.clone(),
            key: Es256Key::from_pem(credentials.api_secret.expose_secret())?,
        })
    }

    fn jwt(&self, now_s: i64, uri: Option<String>) -> Result<SecretValue, JwtSigningError> {
        let expires = now_s
            .checked_add(120)
            .filter(|_| now_s >= 0)
            .ok_or(JwtSigningError::InvalidClaims)?;
        let mut claims =
            json!({"sub":self.identifier.expose_secret(),"iss":"cdp","nbf":now_s,"exp":expires});
        if let Some(uri) = uri {
            claims["uri"] = json!(uri);
        }
        self.key.sign_jwt(
            &json!({"alg":"ES256","kid":self.identifier.expose_secret(),"nonce":jwt_nonce()?}),
            &claims,
        )
    }

    pub fn spot_rest(
        &self,
        method: &str,
        url: &Url,
        now_s: i64,
    ) -> Result<SecretValue, JwtSigningError> {
        let host = url.host_str().ok_or(JwtSigningError::InvalidClaims)?;
        self.jwt(now_s, Some(format!("{method} {host}{}", url.path())))
    }

    pub fn spot_websocket(&self, now_s: i64) -> Result<SecretValue, JwtSigningError> {
        self.jwt(now_s, None)
    }
}

#[derive(Clone)]
pub struct GlobalAccessToken {
    pub token: SecretValue,
    pub expires_at_ms: i64,
    pub renew_at_ms: i64,
    pub scope: Option<String>,
    pub refresh_token: Option<SecretValue>,
}

impl GlobalAccessToken {
    /// Honor the returned lifetime, measured conservatively from request start.
    /// A token arriving after that lifetime is unusable rather than refreshed
    /// under a guessed gateway lifetime.
    pub fn decode(
        body: &[u8],
        started_at_ms: i64,
        received_at_ms: i64,
    ) -> Result<Self, ProtocolError> {
        let envelope: crate::venue::RawObject = protocol::decode(body)?;
        let result: crate::venue::RawObject = protocol::read(&envelope, "result")?;
        let token_type: String = protocol::read(&result, "token_type")?;
        if token_type != "bearer" {
            return Err(ProtocolError::Malformed("token_type"));
        }
        let token: String = protocol::read(&result, "access_token")?;
        if token.is_empty() {
            return Err(ProtocolError::Malformed("empty access_token"));
        }
        let seconds: i64 = protocol::read(&result, "expires_in")?;
        let expires_at_ms = seconds
            .checked_mul(1_000)
            .and_then(|duration| started_at_ms.checked_add(duration))
            .filter(|expires| seconds > 0 && *expires > received_at_ms)
            .ok_or(ProtocolError::Malformed("token expiry"))?;
        Ok(Self {
            token: SecretValue::new(token),
            expires_at_ms,
            renew_at_ms: expires_at_ms - ((expires_at_ms - started_at_ms) / 2).min(30_000),
            scope: protocol::optional(&result, "scope")?,
            refresh_token: protocol::optional::<String>(&result, "refresh_token")?
                .map(SecretValue::new),
        })
    }

    pub fn expires_at(&self) -> v1::Timestamp {
        protocol::timestamp_ms(self.expires_at_ms, v1::TimestampKind::Derived)
    }
}

/// Exchange a fresh CDP JWT on the selected gateway; never put it in a URL.
pub fn global_token_exchange(jwt: &SecretValue, request_id: u64) -> SecretValue {
    SecretValue::new(
        json!({
            "jsonrpc":"2.0", "id":request_id, "method":"public/auth",
            "params":{"grant_type":"coinbase_cdp","token":jwt.expose_secret()}
        })
        .to_string(),
    )
}
