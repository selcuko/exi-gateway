use exi_contract::v1::{AccountIdentity, ExiVenue};
use serde::Deserialize;
use std::fmt;
use std::num::NonZeroU32;
use url::Url;

/// How much of a venue's limits one EXI spends, set by its process settings.
///
/// Every EXI behind one egress IP spends the same per-IP limit, so each EXI
/// budgets `1 / ip_share_divisor` of it. History may spend that share less the
/// `1 / trading_headroom_divisor` kept for trading and account requests;
/// trading and account attempts still count against it. Trading public work
/// also keeps `1 / trading_headroom_divisor` of each shared acquisition budget
/// and lane queue. The REST authority and the scheduler both reserve against
/// it and live in this crate, so it is defined here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestShare {
    pub ip_share_divisor: NonZeroU32,
    pub trading_headroom_divisor: NonZeroU32,
}

impl Default for RestShare {
    /// The whole per-IP limit, with a quarter kept for trading.
    fn default() -> Self {
        Self {
            ip_share_divisor: NonZeroU32::MIN,
            trading_headroom_divisor: NonZeroU32::new(4).expect("four is nonzero"),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretValue([REDACTED])")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueCredentials {
    pub api_key: SecretValue,
    pub api_secret: SecretValue,
    pub api_passphrase: Option<SecretValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueAccount {
    pub account_uid: String,
    /// The native UID required by this venue's credential form, separately
    /// from the stable EXI routing identity.
    pub venue_account_id: Option<String>,
}

impl VenueAccount {
    #[must_use]
    pub fn account_identity(&self, venue: ExiVenue) -> AccountIdentity {
        AccountIdentity {
            venue: venue as i32,
            account_uid: self.account_uid.clone(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VenueEndpoints {
    pub spot_rest: Url,
    pub futures_rest: Url,
    pub spot_public_ws: Url,
    pub futures_public_ws: Url,
    pub spot_business_ws: Url,
    pub futures_business_ws: Url,
    pub spot_private_ws: Url,
    pub futures_private_ws: Url,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VenueHttpSettings {
    pub spot_receive_window_ms: u64,
    pub futures_receive_window_ms: u64,
    pub timeout_ms: u64,
    pub pool_max_idle_per_host: usize,
    pub pool_idle_timeout_ms: u64,
    pub connect_timeout_ms: u64,
    pub tcp_keepalive_ms: u64,
}

impl VenueHttpSettings {
    /// The HTTP client every configured venue REST caller is built on.
    pub fn client(&self) -> reqwest::Result<reqwest::Client> {
        use std::time::Duration;
        reqwest::Client::builder()
            .timeout(Duration::from_millis(self.timeout_ms))
            .pool_max_idle_per_host(self.pool_max_idle_per_host)
            .pool_idle_timeout(Duration::from_millis(self.pool_idle_timeout_ms))
            .connect_timeout(Duration::from_millis(self.connect_timeout_ms))
            .tcp_keepalive(Duration::from_millis(self.tcp_keepalive_ms))
            .build()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueConfig {
    pub venue: ExiVenue,
    pub http: VenueHttpSettings,
    pub settings: crate::venue::settings::VenueSettings,
    pub credentials: Option<VenueCredentials>,
    pub account: Option<VenueAccount>,
    pub endpoints_override: Option<VenueEndpoints>,
}

impl VenueConfig {
    #[must_use]
    pub fn endpoints(&self) -> VenueEndpoints {
        self.endpoints_override
            .clone()
            .unwrap_or_else(|| VenueDefinition::for_venue(self.venue).production_endpoints())
    }

    #[must_use]
    pub fn account_identity(&self) -> Option<AccountIdentity> {
        self.account
            .as_ref()
            .map(|account| account.account_identity(self.venue))
    }
}

#[derive(Clone, Copy)]
pub struct VenueDefinition {
    pub api_key_env: &'static str,
    pub api_secret_env: &'static str,
    pub api_passphrase_env: Option<&'static str>,
    pub account_uid_env: Option<&'static str>,
    pub futures_api_key_env: Option<&'static str>,
    pub futures_api_secret_env: Option<&'static str>,
    pub spot_rest_default: &'static str,
    pub futures_rest_default: &'static str,
    pub spot_public_ws_default: &'static str,
    pub futures_public_ws_default: &'static str,
    pub spot_business_ws_default: &'static str,
    pub futures_business_ws_default: &'static str,
    pub spot_private_ws_default: &'static str,
    pub futures_private_ws_default: &'static str,
}

impl VenueDefinition {
    /// The venue's credential names and production endpoint defaults, from
    /// its declaration.
    #[must_use]
    pub fn for_venue(venue: ExiVenue) -> Self {
        crate::venue_registry::declaration(venue).definition
    }

    pub fn production_endpoints(self) -> VenueEndpoints {
        VenueEndpoints {
            spot_rest: production_endpoint(self.spot_rest_default),
            futures_rest: production_endpoint(self.futures_rest_default),
            spot_public_ws: production_endpoint(self.spot_public_ws_default),
            futures_public_ws: production_endpoint(self.futures_public_ws_default),
            spot_business_ws: production_endpoint(self.spot_business_ws_default),
            futures_business_ws: production_endpoint(self.futures_business_ws_default),
            spot_private_ws: production_endpoint(self.spot_private_ws_default),
            futures_private_ws: production_endpoint(self.futures_private_ws_default),
        }
    }
}

fn production_endpoint(value: &'static str) -> Url {
    Url::parse(value).expect("fixed authenticated venue endpoint must be valid")
}
