use exi_contract::v1::ExiVenue;
use exi_venues::venue::{adapter_support, concrete_venues};
pub use exi_venues::{
    RestShare, SecretValue, VenueAccount, VenueConfig, VenueCredentials, VenueDefinition,
    VenueEndpoints, VenueHttpSettings,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;
use url::{Host, Url};

const DEFAULT_RECEIVE_WINDOW_MS: u64 = 5_000;
const DEFAULT_HTTP_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_POOL_MAX_IDLE_PER_HOST: usize = 4;
const DEFAULT_POOL_IDLE_TIMEOUT_MS: u64 = 90_000;
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_TCP_KEEPALIVE_MS: u64 = 30_000;

/// One endpoint set per declared venue, keyed by the venue's upper-case
/// contract label. Every declared venue must be
/// present, no other key is accepted, and a repeated key is refused rather
/// than letting the last entry win.
#[derive(Debug)]
struct ControlledOriginDocument {
    venues: BTreeMap<String, VenueEndpoints>,
}

impl<'de> Deserialize<'de> for ControlledOriginDocument {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = ControlledOriginDocument;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a map of venue label to endpoints")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut access: A,
            ) -> Result<Self::Value, A::Error> {
                let mut venues = BTreeMap::new();
                while let Some((key, endpoints)) = access.next_entry::<String, VenueEndpoints>()? {
                    if venues.insert(key.clone(), endpoints).is_some() {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate venue key {key}"
                        )));
                    }
                }
                Ok(ControlledOriginDocument { venues })
            }
        }

        deserializer.deserialize_map(Visitor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExiConfig {
    pub venues: Vec<VenueConfig>,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error(transparent)]
    VenueSettings(#[from] exi_venues::venue::settings::VenueSettingsError),
    #[error("credential reference is invalid")]
    InvalidCredentialBundle,
    #[error("authenticated {venue:?} configuration requires {key}")]
    MissingAccountUid { venue: ExiVenue, key: &'static str },
    #[error("venue endpoint {key} is invalid")]
    InvalidEndpoint { key: &'static str },
    #[error("controlled-origin file {path} cannot be read: {detail}")]
    ControlledOriginRead { path: PathBuf, detail: String },
    #[error("controlled-origin file is invalid: {detail}")]
    InvalidControlledOrigin { detail: String },
}

impl ExiConfig {
    pub fn bind_local_defaults(&mut self) -> Result<(), ConfigError> {
        for venue in &mut self.venues {
            bind_venue_defaults(venue)?;
        }
        Ok(())
    }

    /// Every venue without a key. Keys come from EXI's own store at boot and
    /// from the operator afterwards, never from the process environment.
    pub fn public() -> Result<Self, ConfigError> {
        let venues = concrete_venues()
            .map(|venue| build_venue_config(venue, &BTreeMap::new()))
            .collect::<Result<_, _>>()?;
        Ok(Self { venues })
    }

    /// One venue's configuration with `material` as its key, or without a key.
    /// The venue keeps the endpoints this configuration already gives it.
    pub fn venue_with_material(
        &self,
        venue: ExiVenue,
        material: Option<&exi_contract::v1::CredentialMaterial>,
    ) -> Result<VenueConfig, ConfigError> {
        let settings = material
            .map(|material| material_settings(venue, material))
            .unwrap_or_default();
        let mut config = build_venue_config(venue, &settings)?;
        config.endpoints_override = self
            .venues
            .iter()
            .find(|candidate| candidate.venue == venue)
            .and_then(|candidate| candidate.endpoints_override.clone());
        bind_venue_defaults(&mut config)?;
        Ok(config)
    }

    /// Replace one venue's configuration.
    pub fn replace_venue(&mut self, config: VenueConfig) {
        if let Some(slot) = self
            .venues
            .iter_mut()
            .find(|candidate| candidate.venue == config.venue)
        {
            *slot = config;
        }
    }

    pub(crate) fn with_controlled_origin_file(mut self, path: &Path) -> Result<Self, ConfigError> {
        let bytes = fs::read(path).map_err(|error| ConfigError::ControlledOriginRead {
            path: path.to_path_buf(),
            detail: error.to_string(),
        })?;
        let document: ControlledOriginDocument =
            serde_json::from_slice(&bytes).map_err(|error| {
                ConfigError::InvalidControlledOrigin {
                    detail: error.to_string(),
                }
            })?;
        document.validate()?;

        for venue in &mut self.venues {
            venue.endpoints_override = Some(
                document
                    .venues
                    .get(&controlled_origin_key(venue.venue))
                    .expect("validated controlled-origin document names every declared venue")
                    .clone(),
            );
        }
        Ok(self)
    }
}

fn controlled_origin_key(venue: ExiVenue) -> String {
    exi_contract::venue_label(venue).to_ascii_uppercase()
}

impl ControlledOriginDocument {
    fn validate(&self) -> Result<(), ConfigError> {
        let expected = concrete_venues()
            .map(controlled_origin_key)
            .collect::<BTreeSet<_>>();
        let present = self.venues.keys().cloned().collect::<BTreeSet<_>>();
        if expected != present {
            let missing = expected.difference(&present).cloned().collect::<Vec<_>>();
            let unknown = present.difference(&expected).cloned().collect::<Vec<_>>();
            return Err(ConfigError::InvalidControlledOrigin {
                detail: format!("missing venues {missing:?}, unknown keys {unknown:?}"),
            });
        }
        for endpoints in self.venues.values() {
            validate_controlled_endpoint("spot_rest", &endpoints.spot_rest, "http")?;
            validate_controlled_endpoint("futures_rest", &endpoints.futures_rest, "http")?;
            validate_controlled_endpoint("spot_public_ws", &endpoints.spot_public_ws, "ws")?;
            validate_controlled_endpoint("futures_public_ws", &endpoints.futures_public_ws, "ws")?;
            validate_controlled_endpoint("spot_business_ws", &endpoints.spot_business_ws, "ws")?;
            validate_controlled_endpoint(
                "futures_business_ws",
                &endpoints.futures_business_ws,
                "ws",
            )?;
            validate_controlled_endpoint("spot_private_ws", &endpoints.spot_private_ws, "ws")?;
            validate_controlled_endpoint(
                "futures_private_ws",
                &endpoints.futures_private_ws,
                "ws",
            )?;
        }
        Ok(())
    }
}

fn validate_controlled_endpoint(
    key: &'static str,
    endpoint: &Url,
    expected_scheme: &str,
) -> Result<(), ConfigError> {
    let loopback = match endpoint.host() {
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        Some(Host::Domain(_)) | None => false,
    };
    if endpoint.scheme() != expected_scheme
        || !loopback
        || endpoint.port().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(ConfigError::InvalidEndpoint { key });
    }
    Ok(())
}

fn build_venue_config(
    venue: ExiVenue,
    settings: &BTreeMap<String, String>,
) -> Result<VenueConfig, ConfigError> {
    let definition = VenueDefinition::for_venue(venue);
    let api_key = settings
        .get(definition.api_key_env)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty());
    let api_secret = settings
        .get(definition.api_secret_env)
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty());
    let api_passphrase = definition
        .api_passphrase_env
        .and_then(|key| settings.get(key))
        .map(|value| value.trim())
        .filter(|value| !value.is_empty());
    let credentials = match (
        api_key,
        api_secret,
        api_passphrase,
        definition.api_passphrase_env,
    ) {
        (Some(api_key), Some(api_secret), Some(api_passphrase), Some(_)) => {
            Some(VenueCredentials {
                api_key: SecretValue::new(api_key.to_owned()),
                api_secret: SecretValue::new(api_secret.to_owned()),
                api_passphrase: Some(SecretValue::new(api_passphrase.to_owned())),
            })
        }
        (Some(api_key), Some(api_secret), None, None) => Some(VenueCredentials {
            api_key: SecretValue::new(api_key.to_owned()),
            api_secret: SecretValue::new(api_secret.to_owned()),
            api_passphrase: None,
        }),
        (None, None, None, _) => None,
        _ => return Err(ConfigError::InvalidCredentialBundle),
    };
    let adapter = exi_venues::venue_registry::venue(venue).expect("configured venue is declared");
    let venue_settings = adapter.settings(settings, credentials.as_ref())?;
    let has_credentials = adapter.credentials_ready(credentials.as_ref(), &venue_settings)?;
    let configured_account_uid = definition
        .account_uid_env
        .and_then(|key| settings.get(key))
        .map(|value| value.trim())
        .filter(|value| !value.is_empty());
    if let Some(key) = definition.account_uid_env {
        if has_credentials && configured_account_uid.is_none() {
            return Err(ConfigError::MissingAccountUid { venue, key });
        }
    }
    let account = (has_credentials && adapter_requires_account(venue)).then(|| VenueAccount {
        account_uid: configured_account_uid.unwrap_or("main-account").to_owned(),
        venue_account_id: configured_account_uid.map(str::to_owned),
    });
    Ok(VenueConfig {
        venue,
        http: VenueHttpSettings {
            spot_receive_window_ms: DEFAULT_RECEIVE_WINDOW_MS,
            futures_receive_window_ms: DEFAULT_RECEIVE_WINDOW_MS,
            timeout_ms: DEFAULT_HTTP_TIMEOUT_MS,
            pool_max_idle_per_host: DEFAULT_POOL_MAX_IDLE_PER_HOST,
            pool_idle_timeout_ms: DEFAULT_POOL_IDLE_TIMEOUT_MS,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            tcp_keepalive_ms: DEFAULT_TCP_KEEPALIVE_MS,
        },
        settings: venue_settings,
        credentials,
        account,
        endpoints_override: None,
    })
}

/// An account serves execution, account reads, private streams and transfers,
/// all of which the venue declares through its execution markets.
fn adapter_requires_account(venue: ExiVenue) -> bool {
    adapter_support(venue).execution_markets().next().is_some()
}

/// A venue whose declaration names an account-uid setting takes the account
/// from that setting, never from a default.
fn requires_explicit_account_uid(venue: ExiVenue) -> bool {
    VenueDefinition::for_venue(venue).account_uid_env.is_some()
}

fn bind_venue_defaults(venue: &mut VenueConfig) -> Result<(), ConfigError> {
    let authenticated = exi_venues::venue_registry::venue(venue.venue)
        .expect("configured venue is declared")
        .credentials_ready(venue.credentials.as_ref(), &venue.settings)?;
    if authenticated && adapter_requires_account(venue.venue) {
        if !requires_explicit_account_uid(venue.venue) {
            venue.account.get_or_insert_with(|| VenueAccount {
                account_uid: "main-account".into(),
                venue_account_id: None,
            });
        }
    } else {
        venue.account = None;
    }
    Ok(())
}

/// The fields a venue's key bundle is made of, from its declaration. Every
/// field listed is required. A venue that serves no account has no form.
#[must_use]
pub fn credential_form(venue: ExiVenue) -> Option<Vec<exi_contract::v1::CredentialField>> {
    use exi_contract::v1::CredentialField;
    if !adapter_requires_account(venue) {
        return None;
    }
    let definition = VenueDefinition::for_venue(venue);
    let mut fields = vec![CredentialField::ApiKey, CredentialField::ApiSecret];
    if definition.api_passphrase_env.is_some() {
        fields.push(CredentialField::ApiPassphrase);
    }
    if definition.account_uid_env.is_some() {
        fields.push(CredentialField::AccountUid);
    }
    if definition.futures_api_key_env.is_some() {
        fields.push(CredentialField::FuturesApiKey);
    }
    if definition.futures_api_secret_env.is_some() {
        fields.push(CredentialField::FuturesApiSecret);
    }
    Some(fields)
}

/// A key bundle under the setting names the venue's declaration gives them.
fn material_settings(
    venue: ExiVenue,
    material: &exi_contract::v1::CredentialMaterial,
) -> BTreeMap<String, String> {
    let definition = VenueDefinition::for_venue(venue);
    let mut settings = BTreeMap::from([
        (definition.api_key_env.to_owned(), material.api_key.clone()),
        (
            definition.api_secret_env.to_owned(),
            material.api_secret.clone(),
        ),
    ]);
    for (name, value) in [
        (definition.api_passphrase_env, &material.api_passphrase),
        (definition.account_uid_env, &material.account_uid),
        (definition.futures_api_key_env, &material.futures_api_key),
        (
            definition.futures_api_secret_env,
            &material.futures_api_secret,
        ),
    ] {
        if let (Some(name), Some(value)) = (name, value) {
            settings.insert(name.to_owned(), value.clone());
        }
    }
    settings
}
