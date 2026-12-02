//! The account-configuration extension exposed by the served contract.

use thiserror::Error;

use super::execution_seam::VenueFuture;
use crate::venue_registry::{
    ApplyConfigurationRequest, ApplyConfigurationResult, ReadConfigurationRequest,
    ReadConfigurationResult,
};

#[derive(Debug, Error)]
pub enum AdministrationBuildError {
    #[error("declared account administration has no implementation")]
    MissingImplementation,
    #[error(transparent)]
    Native(Box<dyn std::error::Error + Send + Sync>),
}

impl AdministrationBuildError {
    pub fn native(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Native(Box::new(error))
    }
}

/// The released extension's request and result shapes.
pub trait VenueAdministration: Send + Sync {
    fn read_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a ReadConfigurationRequest,
    ) -> VenueFuture<'a, ReadConfigurationResult>;
    fn apply_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a ApplyConfigurationRequest,
    ) -> VenueFuture<'a, ApplyConfigurationResult>;
}

/// Neutral READ/APPLY, implemented where the declaration serves it.
pub trait VenueAccountConfiguration: Send + Sync {
    fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a exi_contract::v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, exi_contract::v1::GetAccountConfigurationResult>;
    fn apply_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a exi_contract::v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, exi_contract::v1::ApplyAccountConfigurationResult>;
}
