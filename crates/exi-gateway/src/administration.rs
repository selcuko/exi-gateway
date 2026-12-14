use crate::{ExiConfig, RestAuthority, VenueConfig};
use exi_contract::v1;
pub use exi_venues::venue::administration_seam::AdministrationBuildError;
use exi_venues::venue::administration_seam::{VenueAccountConfiguration, VenueAdministration};
use exi_venues::venue::execution_seam::VenueFuture;
use exi_venues::venue_inputs::Outcome;
use exi_venues::venue_registry::{
    self, ApplyConfigurationRequest, ApplyConfigurationResult, ReadConfigurationRequest,
    ReadConfigurationResult,
};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// Dispatches configuration to the requested account's declared venue adapter.
/// Replacing one key rebuilds only its account's owner.
pub struct AdministrationRuntime {
    inputs: Arc<exi_venues::venue_inputs::VenueInputs>,
    adapters: RwLock<BTreeMap<(i32, String), Arc<AdministrationOwner>>>,
}

/// A rebuilt owner of the extension, not yet serving.
pub struct PreparedAdministration {
    account: v1::AccountIdentity,
    adapter: Arc<AdministrationOwner>,
}

struct AdministrationOwner {
    extension: Option<Arc<dyn VenueAdministration>>,
    configuration: Option<Arc<dyn VenueAccountConfiguration>>,
}

impl AdministrationRuntime {
    pub fn from_config(
        config: &ExiConfig,
        authority: RestAuthority,
    ) -> Result<Self, AdministrationBuildError> {
        let mut adapters = BTreeMap::new();
        for venue in &config.venues {
            if let Some(prepared) = Self::prepare_venue(venue, authority.clone())? {
                adapters.insert(
                    (prepared.account.venue, prepared.account.account_uid),
                    prepared.adapter,
                );
            }
        }
        Ok(Self {
            inputs: Arc::clone(authority.venue_inputs()),
            adapters: RwLock::new(adapters),
        })
    }

    #[must_use]
    pub fn disabled() -> Self {
        Self {
            inputs: Arc::default(),
            adapters: RwLock::new(BTreeMap::new()),
        }
    }

    /// Build the owner from its venue's new configuration without serving
    /// it. A venue that does not own the extension has nothing to build.
    pub fn prepare_venue(
        venue: &VenueConfig,
        authority: RestAuthority,
    ) -> Result<Option<PreparedAdministration>, AdministrationBuildError> {
        let Some(owner) = venue_registry::venue(venue.venue) else {
            return Ok(None);
        };
        if !owner.declaration().administration && !owner.declaration().account_configuration {
            return Ok(None);
        }
        let Some(account) = venue.account_identity() else {
            return Ok(None);
        };
        Ok(Some(PreparedAdministration {
            account,
            adapter: Arc::new(AdministrationOwner {
                extension: if owner.declaration().administration {
                    Some(Arc::from(
                        owner
                            .administration(Some((venue, authority.clone())))?
                            .ok_or(AdministrationBuildError::MissingImplementation)?,
                    ))
                } else {
                    None
                },
                configuration: if owner.declaration().account_configuration {
                    Some(Arc::from(
                        owner
                            .account_configuration(Some((venue, authority)))?
                            .ok_or(AdministrationBuildError::MissingImplementation)?,
                    ))
                } else {
                    None
                },
            }),
        }))
    }

    pub fn install(&self, prepared: PreparedAdministration) {
        self.adapters
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                (prepared.account.venue, prepared.account.account_uid),
                prepared.adapter,
            );
    }

    pub fn retire(&self, account: &v1::AccountIdentity) {
        self.adapters
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&(account.venue, account.account_uid.clone()));
    }

    /// A named UID selects that account's owner. An empty UID names the
    /// venue's one account and selects nothing while the venue serves several.
    fn adapter(&self, account: Option<&v1::AccountIdentity>) -> Option<Arc<AdministrationOwner>> {
        let account = account?;
        let adapters = self
            .adapters
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if account.account_uid.is_empty() {
            let mut owners = adapters
                .iter()
                .filter(|((venue, _), _)| *venue == account.venue)
                .map(|(_, owner)| owner);
            let owner = owners.next()?;
            return owners.next().is_none().then(|| Arc::clone(owner));
        }
        adapters
            .get(&(account.venue, account.account_uid.clone()))
            .cloned()
    }

    pub fn get_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a ReadConfigurationRequest,
    ) -> VenueFuture<'a, ReadConfigurationResult> {
        let adapter = self
            .adapter(request.account.as_ref())
            .and_then(|owner| owner.extension.clone());
        Box::pin(async move {
            match adapter {
                Some(adapter) => {
                    self.inputs
                        .rest(
                            v1::ExiVenue::try_from(
                                request
                                    .account
                                    .as_ref()
                                    .expect("selected administration account")
                                    .venue,
                            )
                            .expect("selected configuration venue"),
                            v1::MarketType::Unspecified,
                            "get_configuration",
                            adapter.read_configuration(caller, request),
                            |result| match &result.outcome {
                                Some(venue_registry::ReadConfigurationOutcome::Failure(_)) => {
                                    Outcome::Refused
                                }
                                _ => Outcome::Decoded,
                            },
                        )
                        .await
                }
                None => ReadConfigurationResult {
                    outcome: Some(venue_registry::ReadConfigurationOutcome::Failure(
                        configuration_unavailable(),
                    )),
                },
            }
        })
    }
    pub fn apply_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a ApplyConfigurationRequest,
    ) -> VenueFuture<'a, ApplyConfigurationResult> {
        let adapter = self
            .adapter(request.account.as_ref())
            .and_then(|owner| owner.extension.clone());
        Box::pin(async move {
            match adapter {
                Some(adapter) => {
                    self.inputs
                        .rest(
                            v1::ExiVenue::try_from(
                                request
                                    .account
                                    .as_ref()
                                    .expect("selected administration account")
                                    .venue,
                            )
                            .expect("selected configuration venue"),
                            v1::MarketType::Unspecified,
                            "apply_configuration",
                            exi_venues::venue_inputs::command(
                                adapter.apply_configuration(caller, request),
                            ),
                            |result| match &result.outcome {
                                Some(venue_registry::ApplyConfigurationOutcome::Failure(_)) => {
                                    Outcome::Refused
                                }
                                _ => Outcome::Decoded,
                            },
                        )
                        .await
                }
                None => ApplyConfigurationResult {
                    outcome: Some(venue_registry::ApplyConfigurationOutcome::Failure(
                        configuration_unavailable(),
                    )),
                },
            }
        })
    }
    pub fn read_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::GetAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::GetAccountConfigurationResult> {
        let adapter = self.configuration_adapter(
            request
                .account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
        );
        Box::pin(async move {
            match adapter {
                Ok(adapter) => {
                    self.inputs
                        .rest(
                            v1::ExiVenue::try_from(
                                request
                                    .account_scope
                                    .as_ref()
                                    .and_then(|scope| scope.account.as_ref())
                                    .expect("selected configuration account")
                                    .venue,
                            )
                            .expect("selected configuration venue"),
                            v1::MarketType::Unspecified,
                            "get_account_configuration",
                            adapter.read_account_configuration(caller, request),
                            |result| match &result.outcome {
                                Some(v1::get_account_configuration_result::Outcome::Failure(_)) => {
                                    Outcome::Refused
                                }
                                _ => Outcome::Decoded,
                            },
                        )
                        .await
                }
                Err(failure) => v1::GetAccountConfigurationResult {
                    outcome: Some(v1::get_account_configuration_result::Outcome::Failure(
                        *failure,
                    )),
                },
            }
        })
    }
    pub fn apply_account_configuration<'a>(
        &'a self,
        caller: &'a str,
        request: &'a v1::ApplyAccountConfigurationRequest,
    ) -> VenueFuture<'a, v1::ApplyAccountConfigurationResult> {
        let adapter = self.configuration_adapter(
            request
                .account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
        );
        Box::pin(async move {
            match adapter {
                Ok(adapter) => {
                    self.inputs
                        .rest(
                            v1::ExiVenue::try_from(
                                request
                                    .account_scope
                                    .as_ref()
                                    .and_then(|scope| scope.account.as_ref())
                                    .expect("selected configuration account")
                                    .venue,
                            )
                            .expect("selected configuration venue"),
                            v1::MarketType::Unspecified,
                            "apply_account_configuration",
                            exi_venues::venue_inputs::command(
                                adapter.apply_account_configuration(caller, request),
                            ),
                            |result| match &result.outcome {
                                Some(v1::apply_account_configuration_result::Outcome::Failure(
                                    _,
                                )) => Outcome::Refused,
                                _ => Outcome::Decoded,
                            },
                        )
                        .await
                }
                Err(failure) => v1::ApplyAccountConfigurationResult {
                    outcome: Some(v1::apply_account_configuration_result::Outcome::Failure(
                        *failure,
                    )),
                },
            }
        })
    }

    fn configuration_adapter(
        &self,
        account: Option<&v1::AccountIdentity>,
    ) -> Result<Arc<dyn VenueAccountConfiguration>, Box<v1::OperationFailure>> {
        let declared = account
            .and_then(|account| v1::ExiVenue::try_from(account.venue).ok())
            .and_then(venue_registry::find_declaration)
            .is_some_and(|declaration| declaration.account_configuration);
        if !declared {
            return Err(Box::new(crate::execution::terminal_failure(
                crate::execution::problem(
                    7_570,
                    v1::ProblemCategory::Capability,
                    "account configuration is not declared",
                    "this venue does not declare the neutral configuration READ/APPLY surface",
                    v1::RetryDisposition::Terminal,
                ),
            )));
        }
        self.adapter(account)
            .and_then(|owner| owner.configuration.clone())
            .ok_or_else(|| Box::new(configuration_unavailable()))
    }
}

fn configuration_unavailable() -> v1::OperationFailure {
    crate::execution::terminal_failure(crate::execution::problem(
        7_521,
        v1::ProblemCategory::Capability,
        "account configuration is not configured",
        "this EXI serves no configuration owner for the requested account",
        v1::RetryDisposition::Terminal,
    ))
}
