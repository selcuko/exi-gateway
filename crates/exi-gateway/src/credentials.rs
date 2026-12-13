//! EXI keeps each operator-supplied venue key in its own store, installs a new
//! key without a restart, and never returns key material.

use crate::administration::{AdministrationRuntime, PreparedAdministration};
use crate::config::credential_form;
use crate::execution::{AccountRuntime, ExecutionRuntime, ExecutionRuntimeError};
use crate::execution_constraints::failure_problem;
use crate::fact_store::{FactStore, FactStoreError};
use crate::{
    AdministrationBuildError, ConfigError, ExiClockError, ExiConfig, RestAuthority,
    SupervisedWorker, VenueConfig, WorkerFailure, WorkerFuture,
};
use exi_contract::v1;
use exi_venues::clock::producer_timestamp_now;
use exi_venues::venue::dispatch::producer_timestamp_ms;
use exi_venues::venue::language::{dependency_problem, invalid_problem};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// Client-side bound for reading stored credentials/registrations at boot or reload.
const STORE_LOAD_TIMEOUT: Duration = Duration::from_secs(45);
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::Instant;

/// How long the venue may take to answer a key read.
const KEY_READ_DEADLINE: Duration = Duration::from_secs(15);

#[derive(Debug, Error)]
pub enum CredentialError {
    #[error("{0}")]
    Refused(&'static str),
    #[error("the venue refused the key read")]
    Venue(v1::Problem),
    #[error(transparent)]
    Store(#[from] FactStoreError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Execution(#[from] ExecutionRuntimeError),
    #[error(transparent)]
    Administration(#[from] AdministrationBuildError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
}

impl CredentialError {
    fn problem(self) -> v1::Problem {
        match self {
            Self::Venue(problem) => problem,
            Self::Refused(detail) => invalid_problem(detail),
            Self::Store(FactStoreError::Conflict { detail }) => invalid_problem(&detail),
            error => dependency_problem(&error.to_string()),
        }
    }
}

pub struct CredentialAuthority {
    config: Mutex<ExiConfig>,
    execution: Arc<ExecutionRuntime>,
    administration: Arc<AdministrationRuntime>,
    rest_authority: RestAuthority,
    fact_store: Arc<FactStore>,
    /// The generation each account serves now.
    installed: Mutex<BTreeMap<(i32, String), u64>>,
    /// One key change at a time.
    changes: tokio::sync::Mutex<()>,
}

impl CredentialAuthority {
    #[must_use]
    pub fn new(
        config: ExiConfig,
        execution: Arc<ExecutionRuntime>,
        administration: Arc<AdministrationRuntime>,
        rest_authority: RestAuthority,
        fact_store: Arc<FactStore>,
    ) -> Self {
        Self {
            config: Mutex::new(config),
            execution,
            administration,
            rest_authority,
            fact_store,
            installed: Mutex::default(),
            changes: tokio::sync::Mutex::new(()),
        }
    }

    /// Serve every venue's stored active key. A venue already serving that
    /// generation is left running. A key that cannot be served leaves only its
    /// venue without an account; only an unreadable store fails the load.
    pub async fn load_stored(&self) -> Result<(), CredentialError> {
        let _change = self.changes.lock().await;
        self.load_stored_locked().await
    }

    /// The registered namespaces load first and stay unchanged until every
    /// stored key is served, so no account runs before its prefixes are known
    /// and no removal passes over an account still loading. Account calls
    /// wait until this succeeds once.
    async fn load_stored_locked(&self) -> Result<(), CredentialError> {
        let registry = self.execution.registry()?;
        let _held = match tokio::time::timeout(STORE_LOAD_TIMEOUT, registry.hold()).await {
            Ok(held) => held?,
            Err(_) => {
                let error = FactStoreError::TimedOut(STORE_LOAD_TIMEOUT);
                registry.wait(&error);
                return Err(error.into());
            }
        };
        let stored =
            match tokio::time::timeout(STORE_LOAD_TIMEOUT, self.fact_store.credentials()).await {
                Ok(Ok(stored)) => stored,
                Ok(Err(error)) => {
                    registry.wait(&error);
                    return Err(error.into());
                }
                Err(_) => {
                    let error = FactStoreError::TimedOut(STORE_LOAD_TIMEOUT);
                    registry.wait(&error);
                    return Err(error.into());
                }
            };
        for stored in stored {
            let Some(material) = stored.material else {
                continue;
            };
            let generation = stored.generation;
            let account_uid = generation
                .venue_statement
                .as_ref()
                .and_then(|statement| statement.account.as_ref())
                .map(|account| account.account_uid.as_str())
                .ok_or(CredentialError::Refused(
                    "stored generation names no account",
                ))?;
            if self.installed_generation(generation.venue, account_uid)
                == Some(generation.generation)
            {
                continue;
            }
            if let Err(error) = self.serve_stored(&generation, &material) {
                tracing::error!(
                    venue = generation.venue,
                    generation = generation.generation,
                    %error,
                    "a stored account key cannot be served; this account remains unavailable"
                );
                continue;
            }
            self.publish(generation);
        }
        registry.open();
        self.execution.log_unclaimed_overflow();
        Ok(())
    }

    fn serve_stored(
        &self,
        generation: &v1::CredentialGeneration,
        material: &v1::CredentialMaterial,
    ) -> Result<(), CredentialError> {
        let venue = v1::ExiVenue::try_from(generation.venue)
            .map_err(|_| CredentialError::Refused("a stored key names no venue"))?;
        let account_uid = generation
            .venue_statement
            .as_ref()
            .and_then(|statement| statement.account.as_ref())
            .map(|account| account.account_uid.as_str())
            .ok_or(CredentialError::Refused(
                "stored generation names no account",
            ))?;
        let config = self.venue_config(venue, account_uid, Some(material))?;
        let administration = self.prepare_administration(&config)?;
        let runtime = self.execution.build_account(&config)?;
        self.install(
            config,
            administration,
            Some(runtime),
            Some(generation.generation),
        )
    }

    pub async fn overview(&self) -> v1::GetCredentialsResult {
        let outcome = match self.fact_store.credentials().await {
            Ok(stored) => v1::get_credentials_result::Outcome::Overview(v1::CredentialOverview {
                forms: self
                    .execution
                    .account_venues()
                    .filter_map(|venue| {
                        credential_form(venue).map(|fields| v1::VenueCredentialForm {
                            venue: venue as i32,
                            fields: fields.into_iter().map(|field| field as i32).collect(),
                        })
                    })
                    .collect(),
                generations: stored.into_iter().map(|stored| stored.generation).collect(),
            }),
            Err(error) => {
                v1::get_credentials_result::Outcome::Problem(CredentialError::from(error).problem())
            }
        };
        v1::GetCredentialsResult {
            outcome: Some(outcome),
        }
    }

    pub async fn validate(
        &self,
        client_id: &str,
        request: &v1::CredentialRequest,
    ) -> v1::ValidateCredentialResult {
        let outcome = match self.read_key(client_id, request).await {
            Ok((_, _, statement)) => v1::validate_credential_result::Outcome::Statement(statement),
            Err(error) => v1::validate_credential_result::Outcome::Problem(error.problem()),
        };
        v1::ValidateCredentialResult {
            outcome: Some(outcome),
        }
    }

    pub async fn apply(
        &self,
        client_id: &str,
        request: &v1::CredentialRequest,
    ) -> v1::ApplyCredentialResult {
        let outcome = match self.apply_key(client_id, request).await {
            Ok(generation) => v1::apply_credential_result::Outcome::Applied(generation),
            Err(error) => v1::apply_credential_result::Outcome::Problem(error.problem()),
        };
        v1::ApplyCredentialResult {
            outcome: Some(outcome),
        }
    }

    pub async fn retire(
        &self,
        request: &v1::RetireCredentialRequest,
    ) -> v1::RetireCredentialResult {
        let outcome = match self.retire_key(request).await {
            Ok(generation) => v1::retire_credential_result::Outcome::Retired(generation),
            Err(error) => v1::retire_credential_result::Outcome::Problem(error.problem()),
        };
        v1::RetireCredentialResult {
            outcome: Some(outcome),
        }
    }

    /// Build the runtime a key describes and read what the venue says about
    /// the key with it.
    async fn read_key(
        &self,
        client_id: &str,
        request: &v1::CredentialRequest,
    ) -> Result<
        (
            VenueConfig,
            Arc<AccountRuntime>,
            v1::CredentialVenueStatement,
        ),
        CredentialError,
    > {
        let venue = v1::ExiVenue::try_from(request.venue)
            .map_err(|_| CredentialError::Refused("the request names no venue"))?;
        let fields = credential_form(venue).ok_or(CredentialError::Refused(
            "EXI serves no account on this venue",
        ))?;
        let material = request
            .material
            .as_ref()
            .ok_or(CredentialError::Refused("the request carries no key"))?;
        check_form(&fields, material)?;
        let config = self.venue_config(venue, &request.account_uid, Some(material))?;
        if config.credentials.is_none() || config.account.is_none() {
            return Err(CredentialError::Refused(
                "the key does not complete the venue's form",
            ));
        }
        let runtime = self.execution.build_account(&config)?;
        let statement = runtime
            .key_statement(client_id, Instant::now() + KEY_READ_DEADLINE)
            .await
            .map_err(|failure| CredentialError::Venue(failure_problem(failure)))?;
        // Where the operator types the account's UID, the venue must state
        // the same account for the key.
        if fields.contains(&v1::CredentialField::AccountUid)
            && statement.venue_account_id.as_deref()
                != material.account_uid.as_deref().map(str::trim)
        {
            return Err(CredentialError::Refused(
                "the venue states another account for the key than the typed account UID",
            ));
        }
        let statement = v1::CredentialVenueStatement {
            account: Some(runtime.account().clone()),
            permissions: statement.permissions,
            expires_at: statement.expires_at_ms.map(producer_timestamp_ms),
            ip_restricted: statement.ip_restricted,
            withdrawals_enabled: statement.withdrawals_enabled,
            observed_at: Some(producer_timestamp_now()?),
            venue_account_id: statement.venue_account_id,
        };
        Ok((config, runtime, statement))
    }

    async fn apply_key(
        &self,
        client_id: &str,
        request: &v1::CredentialRequest,
    ) -> Result<v1::CredentialGeneration, CredentialError> {
        let _change = self.changes.lock().await;
        // A key served before the stored ones would run before its account's
        // registrations are loaded.
        if self.execution.waiting().is_some() {
            self.load_stored_locked().await?;
        }
        let (config, runtime, statement) = self.read_key(client_id, request).await?;
        let venue = config.venue;
        // The account the key serves: the named UID, or, when the request
        // names none, the venue's account as contract 23 defines it.
        let account_uid = runtime.account().account_uid.clone();
        if let Some(current) = self.execution.current_account(venue, &account_uid) {
            if Some(&current) != statement.account.as_ref() {
                return Err(CredentialError::Refused(
                    "the key names another account than the venue's current key",
                ));
            }
        }
        let stored = self.fact_store.credentials().await?;
        let venue_rows = stored
            .iter()
            .filter(|stored| stored.generation.venue == venue as i32);
        let replaced = venue_rows
            .clone()
            .find(|stored| {
                stored.generation.retired_at.is_none()
                    && stored
                        .generation
                        .venue_statement
                        .as_ref()
                        .and_then(|statement| statement.account.as_ref())
                        .is_some_and(|account| account.account_uid == account_uid)
            })
            .map(|stored| stored.generation.clone());
        for stored in venue_rows
            .clone()
            .filter(|stored| stored.generation.retired_at.is_none())
        {
            let Some(bound) = stored.generation.venue_statement.as_ref() else {
                continue;
            };
            let Some(account) = bound.account.as_ref() else {
                continue;
            };
            if account.account_uid == account_uid {
                continue;
            }
            let same_key = request.material.as_ref().is_some_and(|candidate| {
                stored
                    .material
                    .as_ref()
                    .is_some_and(|current| candidate.api_key == current.api_key)
            });
            let same_native_account = statement
                .venue_account_id
                .as_ref()
                .is_some_and(|id| bound.venue_account_id.as_ref() == Some(id));
            if same_key || same_native_account {
                return Err(CredentialError::Refused(
                    "this key or venue account is already bound to another EXI account UID",
                ));
            }
        }
        // Retirement does not free an identity to name a different venue
        // account: its financial history keeps the same account binding.
        let previous_binding = venue_rows.clone().find(|stored| {
            stored
                .generation
                .venue_statement
                .as_ref()
                .and_then(|s| s.account.as_ref())
                .is_some_and(|a| a.account_uid == account_uid)
        });
        let current_venue_account = previous_binding
            .and_then(|stored| stored.generation.venue_statement.as_ref())
            .and_then(|statement| statement.venue_account_id.as_deref());
        if let Some(current) = current_venue_account {
            match statement.venue_account_id.as_deref() {
                Some(stated) if stated == current => {}
                Some(_) => {
                    return Err(CredentialError::Refused(
                        "the venue states another account for the key than for the current key",
                    ))
                }
                None => {
                    return Err(CredentialError::Refused(
                        "the venue states no account for the key, so it cannot be matched to the current key",
                    ))
                }
            }
        }
        if previous_binding.is_some() && current_venue_account.is_none() {
            let previous = previous_binding.expect("binding is present");
            let same_key = previous
                .material
                .as_ref()
                .zip(request.material.as_ref())
                .is_some_and(|(old, new)| old.api_key == new.api_key);
            if !same_key {
                let material = previous.material.as_ref().ok_or(CredentialError::Refused("the retired account's native identity was not recorded, so a replacement cannot be verified"))?;
                let previous_request = v1::CredentialRequest {
                    venue: request.venue,
                    material: Some(material.clone()),
                    label: previous.generation.label.clone(),
                    operator_expires_at: previous.generation.operator_expires_at.clone(),
                    account_uid: account_uid.clone(),
                };
                let (_, _, old_statement) = self.read_key(client_id, &previous_request).await?;
                if old_statement.venue_account_id.is_none()
                    || old_statement.venue_account_id != statement.venue_account_id
                {
                    return Err(CredentialError::Refused(
                        "the previous and replacement keys do not prove the same venue account",
                    ));
                }
            }
        }
        let administration = self.prepare_administration(&config)?;
        let next = venue_rows
            .map(|stored| stored.generation.generation)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(CredentialError::Refused("credential generation exhausted"))?;
        let material = request
            .material
            .clone()
            .ok_or(CredentialError::Refused("the request carries no key"))?;
        let loaded_at = producer_timestamp_now()?;
        let generation = v1::CredentialGeneration {
            venue: venue as i32,
            generation: next,
            label: request.label.clone(),
            key_hint: key_hint(&material.api_key),
            venue_statement: Some(statement),
            operator_expires_at: request.operator_expires_at.clone(),
            loaded_at: Some(loaded_at.clone()),
            retired_at: None,
        };
        self.fact_store
            .activate_credential(
                &generation,
                &material,
                replaced.as_ref().map(|replaced| replaced.generation),
            )
            .await?;
        self.install(config, administration, Some(runtime), Some(next))?;
        if let Some(mut replaced) = replaced {
            replaced.retired_at = Some(loaded_at);
            self.publish(replaced);
        }
        self.publish(generation.clone());
        tracing::info!(
            venue = exi_contract::venue_label(venue),
            generation = next,
            account_uid = %account_uid,
            "EXI serves a new account key"
        );
        Ok(generation)
    }

    async fn retire_key(
        &self,
        request: &v1::RetireCredentialRequest,
    ) -> Result<v1::CredentialGeneration, CredentialError> {
        let _change = self.changes.lock().await;
        let venue = v1::ExiVenue::try_from(request.venue)
            .map_err(|_| CredentialError::Refused("the request names no venue"))?;
        let retired = self
            .fact_store
            .retire_credential(venue, request.generation, &producer_timestamp_now()?)
            .await?;
        let account = retired
            .generation
            .venue_statement
            .as_ref()
            .and_then(|statement| statement.account.as_ref())
            .ok_or(CredentialError::Refused(
                "retired generation names no account",
            ))?;
        self.execution.install(venue, &account.account_uid, None)?;
        self.administration.retire(account);
        self.installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(venue as i32, account.account_uid.clone()));
        self.publish(retired.generation.clone());
        tracing::info!(
            venue = exi_contract::venue_label(venue),
            generation = request.generation,
            account_uid = %account.account_uid,
            "EXI retired an account key; other accounts remain served"
        );
        Ok(retired.generation)
    }

    fn venue_config(
        &self,
        venue: v1::ExiVenue,
        account_uid: &str,
        material: Option<&v1::CredentialMaterial>,
    ) -> Result<VenueConfig, CredentialError> {
        if account_uid.trim() != account_uid {
            return Err(CredentialError::Refused(
                "a credential's account UID has surrounding whitespace",
            ));
        }
        let mut config = self
            .config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .venue_with_material(venue, material)?;
        // An empty UID keeps the account the venue's form defines.
        if let Some(account) = config.account.as_mut().filter(|_| !account_uid.is_empty()) {
            account.account_uid = account_uid.to_owned();
        }
        Ok(config)
    }

    fn prepare_administration(
        &self,
        config: &VenueConfig,
    ) -> Result<Option<PreparedAdministration>, CredentialError> {
        Ok(AdministrationRuntime::prepare_venue(
            config,
            self.rest_authority.clone(),
        )?)
    }

    /// Serve `config` for its account. Every part is built before this runs, so
    /// nothing here fails part way.
    fn install(
        &self,
        config: VenueConfig,
        administration: Option<PreparedAdministration>,
        runtime: Option<Arc<AccountRuntime>>,
        generation: Option<u64>,
    ) -> Result<(), CredentialError> {
        let venue = config.venue;
        let account_uid = config
            .account
            .as_ref()
            .map(|account| account.account_uid.clone())
            .ok_or(CredentialError::Refused("configured key names no account"))?;
        self.execution.install(venue, &account_uid, runtime)?;
        if let Some(administration) = administration {
            self.administration.install(administration);
        }
        let mut installed = self
            .installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        match generation {
            Some(generation) => installed.insert((venue as i32, account_uid.clone()), generation),
            None => installed.remove(&(venue as i32, account_uid)),
        };
        Ok(())
    }

    fn installed_generation(&self, venue: i32, account_uid: &str) -> Option<u64> {
        self.installed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(venue, account_uid.to_owned()))
            .copied()
    }

    fn publish(&self, generation: v1::CredentialGeneration) {
        self.rest_authority
            .transport_facts()
            .publish(v1::transport_fact_item::Item::Credential(Box::new(
                generation,
            )));
    }
}

/// A key carries exactly the fields its venue's form lists.
fn check_form(
    fields: &[v1::CredentialField],
    material: &v1::CredentialMaterial,
) -> Result<(), CredentialError> {
    for (field, present) in [
        (
            v1::CredentialField::ApiPassphrase,
            material.api_passphrase.is_some(),
        ),
        (
            v1::CredentialField::AccountUid,
            material.account_uid.is_some(),
        ),
        (
            v1::CredentialField::FuturesApiKey,
            material.futures_api_key.is_some(),
        ),
        (
            v1::CredentialField::FuturesApiSecret,
            material.futures_api_secret.is_some(),
        ),
    ] {
        match (fields.contains(&field), present) {
            (true, false) => {
                return Err(CredentialError::Refused(
                    "the key is missing a field of the venue's form",
                ))
            }
            (false, true) => {
                return Err(CredentialError::Refused(
                    "the key carries a field the venue's form does not have",
                ))
            }
            _ => {}
        }
    }
    Ok(())
}

/// The key's first four and last four characters, or its last four when it
/// is too short to show both without showing most of it.
fn key_hint(api_key: &str) -> String {
    let characters = api_key.chars().collect::<Vec<_>>();
    let tail = characters[characters.len().saturating_sub(4)..]
        .iter()
        .collect::<String>();
    if characters.len() < 16 {
        return format!("…{tail}");
    }
    let head = characters[..4].iter().collect::<String>();
    format!("{head}…{tail}")
}

/// Serves the stored keys once the store answers, when boot could not read
/// them. It then stays idle until shutdown.
pub struct StoredCredentialLoad {
    authority: Arc<CredentialAuthority>,
}

impl StoredCredentialLoad {
    #[must_use]
    pub fn new(authority: Arc<CredentialAuthority>) -> Self {
        Self { authority }
    }
}

impl SupervisedWorker for StoredCredentialLoad {
    fn run(&self, mut shutdown: watch::Receiver<bool>) -> WorkerFuture {
        let authority = Arc::clone(&self.authority);
        Box::pin(async move {
            authority.load_stored().await.map_err(|error| {
                WorkerFailure::Retryable(format!("stored venue keys are unreadable: {error}"))
            })?;
            tracing::info!("EXI serves its stored venue keys");
            let _ = shutdown.wait_for(|stopping| *stopping).await;
            Ok(())
        })
    }
}
