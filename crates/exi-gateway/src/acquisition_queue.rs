use crate::demand::DemandClass;
use std::num::NonZeroU32;
use std::sync::Arc;
use tokio::sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore};

/// Both classes share one FIFO. Ordinary work can occupy only the unreserved
/// slots.
pub(crate) struct LaneQueueItem<T> {
    value: T,
    _ordinary_slot: Option<OwnedSemaphorePermit>,
}

impl<T> LaneQueueItem<T> {
    pub(crate) fn into_value(self) -> T {
        self.value
    }
}

pub(crate) struct LaneQueueSender<T> {
    sender: mpsc::Sender<LaneQueueItem<T>>,
    ordinary_slots: Arc<Semaphore>,
    trading_active: watch::Sender<bool>,
    reserved_records: u32,
    /// The class this sender's items take. A session's sender follows its
    /// session, whose class can change while it runs.
    class: watch::Receiver<DemandClass>,
}

impl<T> Clone for LaneQueueSender<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            ordinary_slots: Arc::clone(&self.ordinary_slots),
            trading_active: self.trading_active.clone(),
            reserved_records: self.reserved_records,
            class: self.class.clone(),
        }
    }
}

/// A queue of `records` that keeps `1 / trading_headroom_divisor` of them for
/// trading while trading demand exists.
pub(crate) fn lane_queue<T>(
    records: usize,
    trading_headroom_divisor: NonZeroU32,
) -> (LaneQueueSender<T>, mpsc::Receiver<LaneQueueItem<T>>) {
    let (sender, receiver) = mpsc::channel(records);
    let reserved_records = u32::try_from(records / trading_headroom_divisor.get() as usize)
        .expect("lane queue capacity fits the semaphore permit count");
    (
        LaneQueueSender {
            sender,
            ordinary_slots: Arc::new(Semaphore::new(records)),
            trading_active: watch::channel(false).0,
            reserved_records,
            class: watch::channel(DemandClass::Ordinary).1,
        },
        receiver,
    )
}

impl<T> LaneQueueSender<T> {
    pub(crate) fn set_trading_active(&self, active: bool) {
        self.trading_active.send_if_modified(|current| {
            if *current == active {
                false
            } else {
                *current = active;
                true
            }
        });
    }

    fn ordinary_threshold(&self) -> u32 {
        if *self.trading_active.borrow() {
            self.reserved_records + 1
        } else {
            1
        }
    }

    pub(crate) fn for_class(&self, class: DemandClass) -> Self {
        self.following(watch::channel(class).1)
    }

    /// A sender whose class follows `class`, such as one session's.
    pub(crate) fn following(&self, class: watch::Receiver<DemandClass>) -> Self {
        Self {
            class,
            ..self.clone()
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        match *self.class.borrow() {
            DemandClass::Trading => self.sender.capacity(),
            DemandClass::Ordinary => self.sender.capacity().min(
                self.ordinary_slots
                    .available_permits()
                    .saturating_sub((self.ordinary_threshold() - 1) as usize),
            ),
        }
    }

    pub(crate) fn try_send(&self, value: T) -> Result<(), mpsc::error::TrySendError<T>> {
        if self.sender.is_closed() {
            return Err(mpsc::error::TrySendError::Closed(value));
        }
        let slot = if *self.class.borrow() == DemandClass::Ordinary {
            match Arc::clone(&self.ordinary_slots).try_acquire_many_owned(self.ordinary_threshold())
            {
                Ok(mut slots) => Some(
                    slots
                        .split(1)
                        .expect("ordinary admission acquired at least one slot"),
                ),
                Err(_) => return Err(mpsc::error::TrySendError::Full(value)),
            }
        } else {
            None
        };
        self.sender
            .try_send(LaneQueueItem {
                value,
                _ordinary_slot: slot,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(item) => {
                    mpsc::error::TrySendError::Full(item.into_value())
                }
                mpsc::error::TrySendError::Closed(item) => {
                    mpsc::error::TrySendError::Closed(item.into_value())
                }
            })
    }

    /// Queue one item. An ordinary item waits for an unreserved slot, and
    /// stops waiting when its sender becomes trading.
    pub(crate) async fn send(&self, value: T) -> Result<(), mpsc::error::SendError<T>> {
        let mut class = self.class.clone();
        let mut active = self.trading_active.subscribe();
        let slot = loop {
            if *class.borrow_and_update() == DemandClass::Trading {
                break None;
            }
            let trading_active = *active.borrow_and_update();
            let threshold = if trading_active {
                self.reserved_records + 1
            } else {
                1
            };
            tokio::select! {
                result = Arc::clone(&self.ordinary_slots).acquire_many_owned(threshold) => {
                    match result {
                        Ok(mut slots) => {
                            if *active.borrow() != trading_active
                                || *class.borrow() == DemandClass::Trading
                            {
                                continue;
                            }
                            break Some(slots.split(1).expect("ordinary admission acquired at least one slot"));
                        }
                        Err(_) => return Err(mpsc::error::SendError(value)),
                    }
                }
                _ = active.changed() => {}
                Ok(()) = class.changed() => {}
            }
        };
        self.sender
            .send(LaneQueueItem {
                value,
                _ordinary_slot: slot,
            })
            .await
            .map_err(|error| mpsc::error::SendError(error.0.into_value()))
    }
}
