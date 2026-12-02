use crate::{DemandError, DemandManager};
use exi_contract::v1;
use std::collections::HashSet;
use std::error::Error;
use std::sync::{Arc, Mutex};
use thiserror::Error;

pub trait PhysicalSubscriptionDriver: Send + Sync + 'static {
    type Error: Error + Send + Sync + 'static;

    fn subscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error>;
    fn unsubscribe(&self, feed_key: &v1::FeedKey) -> Result<(), Self::Error>;

    /// Defer a temporary prerequisite failure while reconciling the other feeds.
    fn is_pending_error(_error: &Self::Error) -> bool {
        false
    }

    /// A failure that belongs to the one feed, not to the driver.
    fn is_feed_error(_error: &Self::Error) -> bool {
        false
    }

    fn operation_budget(&self) -> usize {
        usize::MAX
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubscriptionOperation {
    Subscribe,
    Unsubscribe,
}

impl std::fmt::Display for SubscriptionOperation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Subscribe => formatter.write_str("subscribe"),
            Self::Unsubscribe => formatter.write_str("unsubscribe"),
        }
    }
}

#[derive(Debug, Error)]
pub enum SubscriptionManagerError<E>
where
    E: Error + Send + Sync + 'static,
{
    #[error(transparent)]
    Demand(#[from] DemandError),
    #[error("physical-subscription state lock was poisoned")]
    LockPoisoned,
    #[error("physical {operation} failed for {feed_key:?}: {source}")]
    Driver {
        operation: SubscriptionOperation,
        feed_key: Box<v1::FeedKey>,
        #[source]
        source: E,
    },
}

pub struct SubscriptionReconcileReport<E> {
    pub demand_generation: u64,
    pub desired_count: usize,
    pub complete: bool,
    pub subscribed: Vec<v1::FeedKey>,
    pub unsubscribed: Vec<v1::FeedKey>,
    pub pending: Vec<v1::FeedKey>,
    /// Feeds whose subscription failed for a reason of their own. They stay
    /// out of acquisition until they leave demand and are asked for again.
    pub failed: Vec<(v1::FeedKey, E)>,
}

#[derive(Default)]
struct SubscriptionState {
    active: Vec<v1::FeedKey>,
    failed: HashSet<v1::FeedKey>,
}

pub struct PhysicalSubscriptionManager<D>
where
    D: PhysicalSubscriptionDriver,
{
    demand: Arc<DemandManager>,
    driver: Arc<D>,
    state: Mutex<SubscriptionState>,
    /// A venue acquisition lane owns one manager, so its transport work is
    /// driven only by its own venue's demand.
    venue: v1::ExiVenue,
}

impl<D> PhysicalSubscriptionManager<D>
where
    D: PhysicalSubscriptionDriver,
{
    #[must_use]
    pub fn for_venue(demand: Arc<DemandManager>, driver: Arc<D>, venue: v1::ExiVenue) -> Self {
        Self {
            demand,
            driver,
            state: Mutex::new(SubscriptionState::default()),
            venue,
        }
    }

    pub fn reconcile(
        &self,
    ) -> Result<SubscriptionReconcileReport<D::Error>, SubscriptionManagerError<D::Error>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| SubscriptionManagerError::LockPoisoned)?;
        let mut subscribed = Vec::new();
        let mut unsubscribed = Vec::new();
        let mut pending = Vec::new();
        let mut failed = Vec::new();
        let mut remaining_operations = self.driver.operation_budget();
        loop {
            let desired = self.demand.effective_snapshot_for_venue(self.venue)?;
            let desired_keys = desired.feed_keys.iter().cloned().collect::<HashSet<_>>();
            state.failed.retain(|key| desired_keys.contains(key));
            let mut active_keys = state.active.iter().cloned().collect::<HashSet<_>>();
            let removals = state
                .active
                .iter()
                .filter(|feed_key| !desired_keys.contains(*feed_key))
                .take(remaining_operations)
                .cloned()
                .collect::<Vec<_>>();
            let mut removed_keys = HashSet::with_capacity(removals.len());
            for feed_key in removals {
                if let Err(source) = self.driver.unsubscribe(&feed_key) {
                    state.active.retain(|active| !removed_keys.contains(active));
                    return Err(SubscriptionManagerError::Driver {
                        operation: SubscriptionOperation::Unsubscribe,
                        feed_key: Box::new(feed_key),
                        source,
                    });
                }
                active_keys.remove(&feed_key);
                removed_keys.insert(feed_key.clone());
                unsubscribed.push(feed_key);
                remaining_operations -= 1;
            }
            if !removed_keys.is_empty() {
                state.active.retain(|active| !removed_keys.contains(active));
            }

            let additions = desired
                .feed_keys
                .iter()
                .filter(|feed_key| {
                    !active_keys.contains(*feed_key) && !state.failed.contains(*feed_key)
                })
                .take(remaining_operations)
                .cloned()
                .collect::<Vec<_>>();
            for feed_key in additions {
                remaining_operations -= 1;
                if let Err(source) = self.driver.subscribe(&feed_key) {
                    if D::is_pending_error(&source) {
                        pending.push(feed_key);
                        continue;
                    }
                    if D::is_feed_error(&source) {
                        state.failed.insert(feed_key.clone());
                        failed.push((feed_key, source));
                        continue;
                    }
                    return Err(SubscriptionManagerError::Driver {
                        operation: SubscriptionOperation::Subscribe,
                        feed_key: Box::new(feed_key),
                        source,
                    });
                }
                active_keys.insert(feed_key.clone());
                state.active.push(feed_key.clone());
                subscribed.push(feed_key);
            }

            let latest = self.demand.effective_snapshot_for_venue(self.venue)?;
            let complete =
                latest.feed_keys.iter().all(|feed_key| {
                    active_keys.contains(feed_key) || state.failed.contains(feed_key)
                }) && state.active.len() + state.failed.len() == latest.feed_keys.len();
            if complete || remaining_operations == 0 || !pending.is_empty() {
                return Ok(SubscriptionReconcileReport {
                    demand_generation: latest.generation,
                    desired_count: latest.feed_keys.len(),
                    complete,
                    subscribed,
                    unsubscribed,
                    pending,
                    failed,
                });
            }
        }
    }

    pub fn active_subscriptions(
        &self,
    ) -> Result<Vec<v1::FeedKey>, SubscriptionManagerError<D::Error>> {
        Ok(self
            .state
            .lock()
            .map_err(|_| SubscriptionManagerError::LockPoisoned)?
            .active
            .clone())
    }
}
