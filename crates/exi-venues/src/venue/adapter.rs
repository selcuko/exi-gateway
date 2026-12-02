//! Factories for one declared venue's configured interfaces.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::execution_seam::{ExecutionBuildError, VenueExecution};
use super::private_seam::{PrivateConnector, PrivateConnectorError};
use super::public_seam::PublicVenue;
use super::settings::{VenueSettings, VenueSettingsError};
use crate::namespaces::Namespaces;
use crate::{RestAuthority, VenueConfig, VenueCredentials};

/// The existing read that supplies a venue's declared margin terms.
pub enum MarginTermsSource {
    AccountLeverageBrackets,
    PublicRiskTiers,
}

pub struct MarginTermsDeclaration {
    pub source: MarginTermsSource,
    pub method: exi_contract::v1::MarginMethod,
}

pub trait Venue: PublicVenue {
    /// Absent until the venue declares its method and the source of its tiers.
    fn margin_terms(&self) -> Option<MarginTermsDeclaration> {
        None
    }

    fn account_configuration(
        &self,
        configuration: Option<(&VenueConfig, RestAuthority)>,
    ) -> Result<
        Option<Box<dyn super::administration_seam::VenueAccountConfiguration>>,
        super::administration_seam::AdministrationBuildError,
    >;
    fn administration(
        &self,
        configuration: Option<(&VenueConfig, RestAuthority)>,
    ) -> Result<
        Option<Box<dyn super::administration_seam::VenueAdministration>>,
        super::administration_seam::AdministrationBuildError,
    >;
    fn settings(
        &self,
        values: &BTreeMap<String, String>,
        credentials: Option<&VenueCredentials>,
    ) -> Result<VenueSettings, VenueSettingsError>;
    fn credentials_ready(
        &self,
        credentials: Option<&VenueCredentials>,
        settings: &VenueSettings,
    ) -> Result<bool, VenueSettingsError>;
    fn execution(
        &self,
        config: &VenueConfig,
        http: reqwest::Client,
        authority: RestAuthority,
        namespaces: Namespaces,
    ) -> Result<Box<dyn VenueExecution>, ExecutionBuildError>;
    fn private_connector(
        &self,
        config: &VenueConfig,
        credentials: &VenueCredentials,
        http: reqwest::Client,
        authority: RestAuthority,
        namespaces: Namespaces,
    ) -> Result<Arc<dyn PrivateConnector>, PrivateConnectorError>;
}
