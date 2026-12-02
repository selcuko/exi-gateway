use crate::PrivateServiceBinding;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use thiserror::Error;

pub const SERVICE_BIND_KEY: &str = "EXI_SERVICE_BIND";

const DEFAULT_SERVICE_BIND: &str = "127.0.0.1:50051";

#[derive(Debug, Error)]
pub enum ServiceBootstrapError {
    #[error("EXI service setting {key} is duplicated")]
    DuplicateSetting { key: String },
    #[error("EXI service setting {key} is unknown")]
    UnknownSetting { key: String },
    #[error("EXI service setting {key} is not a private socket address")]
    InvalidSocketAddress { key: &'static str },
    #[error(transparent)]
    Binding(#[from] crate::ServiceBindingError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExiServiceEndpointConfig {
    service_bind: SocketAddr,
}

impl ExiServiceEndpointConfig {
    pub fn from_env() -> Result<Self, ServiceBootstrapError> {
        let values =
            known_keys().filter_map(|key| std::env::var(key).ok().map(|value| (key, value)));
        Self::from_settings(values)
    }

    pub fn from_settings<I, K, V>(values: I) -> Result<Self, ServiceBootstrapError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let known = known_keys().collect::<BTreeSet<_>>();
        let mut settings = BTreeMap::new();
        for (key, value) in values {
            let key = key.into();
            if !known.contains(key.as_str()) {
                return Err(ServiceBootstrapError::UnknownSetting { key });
            }
            if settings.insert(key.clone(), value.into()).is_some() {
                return Err(ServiceBootstrapError::DuplicateSetting { key });
            }
        }
        Ok(Self {
            service_bind: private_socket_setting(
                &settings,
                SERVICE_BIND_KEY,
                DEFAULT_SERVICE_BIND,
            )?,
        })
    }

    #[must_use]
    pub const fn service_bind(&self) -> SocketAddr {
        self.service_bind
    }

    pub fn load(&self) -> Result<ExiServiceRuntime, ServiceBootstrapError> {
        let endpoint = PreparedServiceEndpoint {
            binding: PrivateServiceBinding::private(self.service_bind)?,
        };
        Ok(ExiServiceRuntime { endpoint })
    }
}

pub struct ExiServiceRuntime {
    pub endpoint: PreparedServiceEndpoint,
}

pub struct PreparedServiceEndpoint {
    pub binding: PrivateServiceBinding,
}

fn known_keys() -> impl Iterator<Item = &'static str> {
    [SERVICE_BIND_KEY].into_iter()
}

fn private_socket_setting(
    settings: &BTreeMap<String, String>,
    key: &'static str,
    default: &'static str,
) -> Result<SocketAddr, ServiceBootstrapError> {
    let address: SocketAddr = settings
        .get(key)
        .map_or(default, String::as_str)
        .parse()
        .map_err(|_| ServiceBootstrapError::InvalidSocketAddress { key })?;
    crate::binding::validate_private_address(address.ip())
        .map_err(|_| ServiceBootstrapError::InvalidSocketAddress { key })?;
    Ok(address)
}
