use std::collections::BTreeMap;

use crate::venue::settings::VenueSettingsError;
use crate::{SecretValue, VenueCredentials};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub futures_credentials: Option<VenueCredentials>,
}

impl Settings {
    pub fn from_settings(
        values: &BTreeMap<String, String>,
        primary: Option<&VenueCredentials>,
    ) -> Result<Self, VenueSettingsError> {
        let definition = super::declaration::DECLARATION.definition;
        let key_name = definition
            .futures_api_key_env
            .expect("futures key is declared");
        let secret_name = definition
            .futures_api_secret_env
            .expect("futures secret is declared");
        let key = values
            .get(key_name)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty());
        let secret = values
            .get(secret_name)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty());
        let futures_credentials = match (key, secret) {
            (Some(key), Some(secret)) => Some(VenueCredentials {
                api_key: SecretValue::new(key.to_owned()),
                api_secret: SecretValue::new(secret.to_owned()),
                api_passphrase: None,
            }),
            (None, None) => None,
            _ => return Err(VenueSettingsError::InvalidCredentialBundle),
        };
        if primary.is_some() != futures_credentials.is_some() {
            return Err(VenueSettingsError::InvalidCredentialBundle);
        }
        Ok(Self {
            futures_credentials,
        })
    }
}
