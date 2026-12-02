//! EXI's open transport facts and their changes, for an operator's display.
//!
//! Every part of EXI that observes a transport fact publishes it here. The set
//! keeps what is open now so a new subscriber starts from it; each change is
//! also broadcast. Nothing here derives a venue-wide or EXI-wide state, and no
//! consumer path reads it.

use exi_contract::v1;
use exi_contract::v1::transport_fact_item::Item;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use tokio::sync::broadcast;

/// How many changes one subscriber may fall behind before its stream ends.
const CHANGE_CAPACITY: usize = 4096;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum FactKey {
    PublicSession {
        venue: i32,
        session_id: u64,
    },
    PrivateSource {
        venue: i32,
        account_uid: String,
        scopes: Vec<(i32, i32)>,
    },
    Containment {
        origin: String,
    },
    Deferral {
        venue: i32,
        market_type: i32,
        scope: i32,
        origin: Option<String>,
        account_uid: Option<String>,
    },
    ConsumerStream {
        stream_id: u64,
    },
    Credential {
        venue: i32,
        account_uid: String,
    },
}

pub struct TransportFacts {
    open: Mutex<BTreeMap<FactKey, v1::TransportFactItem>>,
    changes: broadcast::Sender<v1::TransportFactItem>,
    next_stream_id: AtomicU64,
}

impl Default for TransportFacts {
    fn default() -> Self {
        let (changes, _) = broadcast::channel(CHANGE_CAPACITY);
        Self {
            open: Mutex::new(BTreeMap::new()),
            changes,
            next_stream_id: AtomicU64::new(1),
        }
    }
}

impl TransportFacts {
    /// Record one fact and tell every subscriber.
    pub fn publish(&self, item: Item) {
        // A poisoned lock only means another publisher panicked; the set it
        // guards is still a set of whole facts.
        let mut open = self
            .open
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Item::PrivateSourcesStopped(stopped) = &item {
            let Some(account) = &stopped.account else {
                return;
            };
            open.retain(|key, _| {
                !matches!(key, FactKey::PrivateSource { venue, account_uid, .. }
                    if *venue == account.venue && *account_uid == account.account_uid)
            });
        } else {
            let Some(key) = fact_key(&item) else {
                return;
            };
            if fact_ended(&item) {
                open.remove(&key);
            } else {
                open.insert(
                    key,
                    v1::TransportFactItem {
                        item: Some(item.clone()),
                    },
                );
            }
        }
        // No subscriber is not an error: the fact is kept in the open set.
        let _ = self
            .changes
            .send(v1::TransportFactItem { item: Some(item) });
    }

    /// The facts open now, then every change after them. Taken under the same
    /// lock as `publish`, so no change falls between the two.
    pub fn subscribe(
        &self,
        now_epoch_ms: i64,
    ) -> (
        Vec<v1::TransportFactItem>,
        broadcast::Receiver<v1::TransportFactItem>,
    ) {
        let mut open = self
            .open
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        open.retain(|_, item| !deferral_expired(item, now_epoch_ms));
        let receiver = self.changes.subscribe();
        (open.values().cloned().collect(), receiver)
    }

    /// A process-unique identity for one consumer stream.
    pub fn next_stream_id(&self) -> u64 {
        self.next_stream_id.fetch_add(1, Ordering::Relaxed)
    }
}

fn fact_key(item: &Item) -> Option<FactKey> {
    Some(match item {
        Item::PublicSession(fact) => FactKey::PublicSession {
            venue: fact.venue,
            session_id: fact.session_id,
        },
        Item::PrivateSource(status) => {
            let account = status.account.as_ref()?;
            FactKey::PrivateSource {
                venue: account.venue,
                account_uid: account.account_uid.clone(),
                scopes: status
                    .scopes
                    .iter()
                    .map(|scope| (scope.wallet, scope.market_type))
                    .collect(),
            }
        }
        Item::Containment(fact) => FactKey::Containment {
            origin: fact.origin.clone(),
        },
        Item::Deferral(fact) => FactKey::Deferral {
            venue: fact.venue,
            market_type: fact.market_type,
            scope: fact.scope,
            origin: fact.origin.clone(),
            account_uid: fact
                .account
                .as_ref()
                .map(|account| account.account_uid.clone()),
        },
        Item::ConsumerStream(fact) => FactKey::ConsumerStream {
            stream_id: fact.stream_id,
        },
        Item::Credential(generation) => FactKey::Credential {
            venue: generation.venue,
            account_uid: generation
                .venue_statement
                .as_ref()
                .and_then(|s| s.account.as_ref())
                .expect("credential fact is contract validated")
                .account_uid
                .clone(),
        },
        Item::CurrentFactsSent(_) | Item::PrivateSourcesStopped(_) => return None,
    })
}

/// A fact that is sent once and then leaves the open set.
fn fact_ended(item: &Item) -> bool {
    match item {
        Item::PublicSession(fact) => fact.state == v1::PublicSessionState::Closed as i32,
        Item::Containment(fact) => fact.state == v1::TransportContainmentState::Recovered as i32,
        Item::ConsumerStream(fact) => fact.closed_at.is_some(),
        Item::Credential(generation) => generation.retired_at.is_some(),
        Item::PrivateSource(_)
        | Item::Deferral(_)
        | Item::CurrentFactsSent(_)
        | Item::PrivateSourcesStopped(_) => false,
    }
}

fn deferral_expired(item: &v1::TransportFactItem, now_epoch_ms: i64) -> bool {
    let Some(Item::Deferral(fact)) = &item.item else {
        return false;
    };
    fact.expires_at
        .as_ref()
        .is_some_and(|expires_at| expires_at.epoch_value <= now_epoch_ms)
}
