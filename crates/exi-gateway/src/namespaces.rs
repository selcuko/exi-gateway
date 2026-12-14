//! The namespaces consumers register. EXI keeps them in its store and in
//! memory, loads them before it serves an account, and changes them one call
//! at a time.

use crate::execution::{invalid_problem, terminal_failure};
use crate::fact_store::{
    unavailable_problem, FactStore, FactStoreError, PrefixChange, PrefixWrite, StoredPrefix,
};
use exi_contract::{parse_venue_name, v1, venue_label};
use exi_venues::namespaces::{Namespaces, Registrations};
use exi_venues::venue::dispatch::client_order_id_problem;
use exi_venues::venue_registry;
use std::sync::{Arc, PoisonError, RwLock};
use tokio::sync::MutexGuard;

pub(crate) struct NamespaceRegistry {
    store: Arc<FactStore>,
    namespaces: Namespaces,
    /// Held for each load or change, so memory follows the store's commit
    /// order. True once the stored registrations are loaded.
    changes: tokio::sync::Mutex<bool>,
    /// While a store is configured, the problem an account call answers with
    /// until EXI has loaded the stored registrations and keys.
    waiting: RwLock<Option<v1::Problem>>,
}

/// The registrations held unchanged, and loaded.
pub(crate) type Held<'a> = MutexGuard<'a, bool>;

impl NamespaceRegistry {
    pub(crate) fn new(store: Arc<FactStore>) -> Self {
        let waiting = store.configured().then(|| {
            unavailable_problem(
                "EXI has not loaded the registered namespaces and stored keys from its durable store yet",
            )
        });
        Self {
            namespaces: store.namespaces().clone(),
            store,
            changes: tokio::sync::Mutex::new(false),
            waiting: RwLock::new(waiting),
        }
    }

    /// The problem an account call answers with while EXI waits for its
    /// store; `None` once it serves accounts, or when no store is configured.
    pub(crate) fn waiting(&self) -> Option<v1::Problem> {
        self.waiting
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Serve accounts: the stored registrations and keys are loaded.
    pub(crate) fn open(&self) {
        *self.waiting.write().unwrap_or_else(PoisonError::into_inner) = None;
    }

    /// Keep account calls waiting, answering with this store failure. An EXI
    /// with no store serves no account and keeps its not-declared refusals.
    pub(crate) fn wait(&self, error: &FactStoreError) {
        if self.store.configured() {
            *self.waiting.write().unwrap_or_else(PoisonError::into_inner) =
                Some(unavailable_problem(&error.to_string()));
        }
    }

    /// Hold the registrations unchanged, loading them first when they are not
    /// loaded. A failed load keeps account calls waiting on its reason.
    pub(crate) async fn hold(&self) -> Result<Held<'_>, FactStoreError> {
        let mut loaded = self.changes.lock().await;
        if !*loaded {
            let registrations = match self.store.namespace_prefixes().await {
                Ok(rows) => registrations(&rows),
                Err(error) => Err(error),
            };
            match registrations {
                Ok(registrations) => self.namespaces.replace(registrations),
                Err(error) => {
                    self.wait(&error);
                    return Err(error);
                }
            }
            *loaded = true;
        }
        Ok(loaded)
    }

    pub(crate) async fn register(
        &self,
        request: &v1::RegisterNamespaceRequest,
    ) -> Result<v1::NamespaceRegistration, Box<v1::OperationFailure>> {
        let namespace = request.namespace.as_str();
        let mut pairs: Vec<(v1::ExiVenue, String)> = Vec::new();
        for (index, item) in request.prefixes.iter().enumerate() {
            let venue = venue_rule(
                item,
                &format!("register_namespace_request.prefixes[{index}].prefix"),
            )?;
            if !pairs.contains(&(venue, item.prefix.clone())) {
                pairs.push((venue, item.prefix.clone()));
            }
        }
        let _held = self.hold().await.map_err(|error| error.refusal())?;
        let current = self.namespaces.current();
        // A repeat is answered from this process's copy without touching the
        // store, and nothing reloads that copy, so the answer is exact while
        // this process is the only one changing these registrations. A second
        // EXI on the same store keeps answering from the copy it loaded.
        if pairs
            .iter()
            .all(|(venue, prefix)| current.holder(*venue, prefix) == Some(namespace))
        {
            return Ok(registration(namespace, &current));
        }
        let labelled: Vec<(String, String)> = pairs
            .iter()
            .map(|(venue, prefix)| (venue_label(*venue).to_owned(), prefix.clone()))
            .collect();
        let write = self
            .store
            .change_namespace_prefixes(
                PrefixChange::Register {
                    namespace,
                    pairs: &labelled,
                },
                |rows| {
                    let table = match registrations(rows) {
                        Ok(table) => table,
                        Err(error) => return Some(error.refusal()),
                    };
                    pairs
                        .iter()
                        .find_map(|(venue, prefix)| table.overlap(*venue, prefix, namespace))
                        .map(|overlap| {
                            refused(&format!(
                                "{overlap}; two namespaces' prefixes on one venue may not overlap"
                            ))
                        })
                },
            )
            .await
            .map_err(|error| error.refusal())?;
        match write {
            PrefixWrite::Written(rows) => self.replace(namespace, &rows),
            PrefixWrite::Refused(failure) => Err(Box::new(failure)),
            PrefixWrite::Attributed {
                venue,
                prefix,
                client_order_id,
                namespace: owner,
            } => Err(Box::new(refused(&format!(
                "EXI's record attributes client order ID {client_order_id:?} at {venue} to namespace {owner}, so prefix {prefix:?} cannot be registered to another namespace"
            )))),
        }
    }

    /// Remove one prefix. `open_order` answers whether EXI holds an open order
    /// under it; it runs while the registrations are held.
    pub(crate) async fn remove(
        &self,
        request: &v1::RemoveNamespacePrefixRequest,
        open_order: impl FnOnce(v1::ExiVenue, &str) -> Result<(), Box<v1::OperationFailure>>,
    ) -> Result<v1::NamespaceRegistration, Box<v1::OperationFailure>> {
        let namespace = request.namespace.as_str();
        let item = request
            .prefix
            .as_ref()
            .expect("validated removal names a prefix");
        let venue = venue_rule(item, "remove_namespace_prefix_request.prefix.prefix")?;
        let prefix = item.prefix.as_str();
        let _held = self.hold().await.map_err(|error| error.refusal())?;
        if let Some(problem) = self.waiting() {
            return Err(Box::new(crate::execution::retryable_failure(problem)));
        }
        let current = self.namespaces.current();
        // The holder and the covering prefix below come from the same copy as
        // a repeat registration: exact while this process is the only one
        // changing the registrations, because another EXI's removal does not
        // reach this copy.
        match current.holder(venue, prefix) {
            None => return Ok(registration(namespace, &current)),
            Some(holder) if holder != namespace => {
                return Err(Box::new(held_by_another(venue, prefix, holder)));
            }
            Some(_) => {}
        }
        if !current.covers_without(venue, prefix, namespace) {
            open_order(venue, prefix)?;
        }
        let label = venue_label(venue);
        let write = self
            .store
            .change_namespace_prefixes(
                PrefixChange::Remove {
                    namespace,
                    venue: label,
                    prefix,
                },
                |rows| {
                    rows.iter()
                        .find(|row| {
                            row.venue == label && row.prefix == prefix && row.namespace != namespace
                        })
                        .map(|row| held_by_another(venue, prefix, &row.namespace))
                },
            )
            .await
            .map_err(|error| error.refusal())?;
        match write {
            PrefixWrite::Written(rows) => self.replace(namespace, &rows),
            PrefixWrite::Refused(failure) => Err(Box::new(failure)),
            PrefixWrite::Attributed { .. } => unreachable!("a removal adds no prefix"),
        }
    }

    /// Take the committed rows as the registrations and answer with the
    /// namespace's prefixes.
    fn replace(
        &self,
        namespace: &str,
        rows: &[StoredPrefix],
    ) -> Result<v1::NamespaceRegistration, Box<v1::OperationFailure>> {
        let table = registrations(rows).map_err(|error| error.refusal())?;
        let answer = registration(namespace, &table);
        self.namespaces.replace(table);
        Ok(answer)
    }
}

/// The table stored rows describe. A row for a venue this build does not
/// implement is logged and left out, as after a rollback to a build without
/// it; two namespaces' overlapping prefixes fail the table.
fn registrations(rows: &[StoredPrefix]) -> Result<Registrations, FactStoreError> {
    Registrations::from_rows(rows.iter().filter_map(|row| {
        let venue =
            parse_venue_name(&row.venue).filter(|venue| venue_registry::venue(*venue).is_some());
        if venue.is_none() {
            tracing::warn!(
                venue = %row.venue,
                prefix = %row.prefix,
                namespace = %row.namespace,
                "a registered prefix names a venue this EXI does not implement; it is left out"
            );
        }
        venue.map(|venue| (venue, row.prefix.clone(), row.namespace.clone()))
    }))
    .map_err(|overlap| FactStoreError::Invalid {
        detail: format!("the stored namespace registrations overlap: {overlap}"),
    })
}

/// The prefix's venue, once the prefix satisfies the venue's own client
/// order ID rule.
fn venue_rule(
    item: &v1::NamespacePrefix,
    field: &str,
) -> Result<v1::ExiVenue, Box<v1::OperationFailure>> {
    let declaration = v1::ExiVenue::try_from(item.venue)
        .ok()
        .and_then(venue_registry::find_declaration)
        .ok_or_else(|| {
            refused(&format!(
                "{field} names a venue this EXI does not implement"
            ))
        })?;
    declaration
        .client_order_id
        .validate(&item.prefix)
        .map_err(|violation| {
            terminal_failure(client_order_id_problem(field, &item.prefix, violation))
        })?;
    Ok(declaration.venue)
}

fn registration(namespace: &str, table: &Registrations) -> v1::NamespaceRegistration {
    v1::NamespaceRegistration {
        namespace: namespace.to_owned(),
        prefixes: table
            .of(namespace)
            .into_iter()
            .map(|(venue, prefix)| v1::NamespacePrefix {
                venue: venue as i32,
                prefix,
            })
            .collect(),
    }
}

fn held_by_another(venue: v1::ExiVenue, prefix: &str, holder: &str) -> v1::OperationFailure {
    refused(&format!(
        "prefix {prefix:?} at {} is held by namespace {holder}; a namespace removes only its own prefixes",
        venue_label(venue)
    ))
}

fn refused(detail: &str) -> v1::OperationFailure {
    terminal_failure(invalid_problem(detail))
}
