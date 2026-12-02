use exi_contract::{v1, ContractValidationError, ValidateContract};
use prost::Message;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub use exi_venues::{MarketStreamError, UnsequencedMarketEvent};

/// One market event with its EXI identity.
///
/// The validated feed key is held beside the contract message and shared
/// through an `Arc`, so the sequencer, the hub's sequence map and every
/// subscriber queue point at one key and no step clones it. The message's
/// `feed_key` field is empty while the event lives; [`Self::into_contract`]
/// writes the key back when the event leaves as a consumer item, which
/// reproduces the contract's wire bytes exactly.
#[derive(Debug, Clone, PartialEq)]
pub struct SequencedMarketEvent {
    inner: Arc<EventParts>,
}

#[derive(Debug, PartialEq)]
struct EventParts {
    /// The contract event without its feed key.
    message: v1::NormalizedMarketEvent,
    /// The event's validated feed key, shared with every map that tracks it.
    feed_key: Arc<v1::FeedKey>,
    /// The message's encoded length with the feed key in place.
    encoded_len: usize,
}

impl SequencedMarketEvent {
    /// Combine a validated message without its key with that key.
    fn shared(message: v1::NormalizedMarketEvent, feed_key: Arc<v1::FeedKey>) -> Self {
        // The contract always encodes `feed_key` under field two. Adding its
        // length to the key-less message gives the event's full wire length.
        let encoded_len =
            message.encoded_len() + prost::encoding::message::encoded_len(2, feed_key.as_ref());
        Self {
            inner: Arc::new(EventParts {
                message,
                feed_key,
                encoded_len,
            }),
        }
    }

    fn take_feed_key(event: &mut v1::NormalizedMarketEvent) -> Arc<v1::FeedKey> {
        Arc::new(
            event
                .feed_key
                .take()
                .expect("sequenced event always has a validated feed key"),
        )
    }

    /// An event another EXI sequenced, relayed unchanged by its successor.
    pub(crate) fn relayed(
        mut event: v1::NormalizedMarketEvent,
    ) -> Result<Self, ContractValidationError> {
        event.validate_contract()?;
        let feed_key = Self::take_feed_key(&mut event);
        Ok(Self::shared(event, feed_key))
    }

    /// The event without its feed key.
    pub(crate) fn message(&self) -> &v1::NormalizedMarketEvent {
        &self.inner.message
    }

    /// The shared feed key, for a map that tracks this event's feed.
    pub(crate) fn feed_key_arc(&self) -> &Arc<v1::FeedKey> {
        &self.inner.feed_key
    }

    /// The contract event's encoded length, feed key included, so a queue's
    /// byte accounting matches the bytes the event occupies on the wire.
    pub(crate) fn encoded_len(&self) -> usize {
        self.inner.encoded_len
    }

    /// The contract event with its feed key written back in.
    pub fn into_contract(self) -> v1::NormalizedMarketEvent {
        let (mut message, feed_key) = match Arc::try_unwrap(self.inner) {
            Ok(parts) => (parts.message, parts.feed_key),
            Err(shared) => (shared.message.clone(), Arc::clone(&shared.feed_key)),
        };
        message.feed_key =
            Some(Arc::try_unwrap(feed_key).unwrap_or_else(|shared| (*shared).clone()));
        message
    }

    #[must_use]
    pub fn feed_key(&self) -> &v1::FeedKey {
        &self.inner.feed_key
    }

    #[must_use]
    pub fn identity(&self) -> &v1::EventIdentity {
        self.inner
            .message
            .identity
            .as_ref()
            .expect("sequenced event always has a validated identity")
    }

    #[must_use]
    pub fn producer(&self) -> &v1::ProducerIdentity {
        self.identity()
            .producer
            .as_ref()
            .expect("sequenced event always has a validated producer")
    }

    #[must_use]
    pub fn feed_sequence(&self) -> u64 {
        self.identity().feed_sequence
    }

    #[must_use]
    pub fn namespace(&self) -> v1::FeedSequenceNamespace {
        v1::FeedSequenceNamespace {
            producer: Some(self.producer().clone()),
            feed_key: Some(self.feed_key().clone()),
        }
    }
}

#[derive(Default)]
struct SequencerState {
    sequence_by_feed: HashMap<Arc<v1::FeedKey>, FeedSequenceState>,
}

struct FeedSequenceState {
    /// The feed's key, shared with every event it sequences.
    key: Arc<v1::FeedKey>,
    last_sequence: u64,
    retired: bool,
}

pub struct MarketEventSequencer {
    producer: v1::ProducerIdentity,
    state: Mutex<SequencerState>,
}

impl MarketEventSequencer {
    pub fn new(producer: v1::ProducerIdentity) -> Result<Self, MarketStreamError> {
        producer.validate_contract()?;
        Ok(Self {
            producer,
            state: Mutex::new(SequencerState::default()),
        })
    }

    pub fn sequence(
        &self,
        draft: UnsequencedMarketEvent,
    ) -> Result<SequencedMarketEvent, MarketStreamError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| MarketStreamError::LockPoisoned)?;
        let feed_key = draft
            .contract()
            .feed_key
            .as_ref()
            .expect("unsequenced event always has a validated feed key");
        let last_sequence = state
            .sequence_by_feed
            .get(feed_key)
            .map_or(0, |sequence| sequence.last_sequence);
        let feed_sequence = last_sequence.checked_add(1).ok_or_else(|| {
            MarketStreamError::FeedSequenceExhausted {
                feed_key: Box::new(feed_key.clone()),
            }
        })?;

        let mut event = draft.into_contract();
        event.identity = Some(v1::EventIdentity {
            producer: Some(self.producer.clone()),
            feed_sequence,
        });
        event.validate_contract()?;

        let feed_key = event
            .feed_key
            .as_ref()
            .expect("sequenced event always has a validated feed key");
        let shared = if let Some(sequence) = state.sequence_by_feed.get_mut(feed_key) {
            sequence.last_sequence = feed_sequence;
            sequence.retired = false;
            Arc::clone(&sequence.key)
        } else {
            // Only a feed's first event creates its shared key. Its own map
            // entry and every later event's are references to that one key.
            let key = SequencedMarketEvent::take_feed_key(&mut event);
            state.sequence_by_feed.insert(
                Arc::clone(&key),
                FeedSequenceState {
                    key: Arc::clone(&key),
                    last_sequence: feed_sequence,
                    retired: false,
                },
            );
            key
        };
        event.feed_key = None;
        Ok(SequencedMarketEvent::shared(event, shared))
    }

    pub(crate) fn retire_feed_if_fully_published(
        &self,
        feed_key: &v1::FeedKey,
        published_sequence: Option<u64>,
    ) -> Result<bool, MarketStreamError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| MarketStreamError::LockPoisoned)?;
        let Some(sequence) = state.sequence_by_feed.get_mut(feed_key) else {
            return Ok(true);
        };
        if !sequence.retired && published_sequence != Some(sequence.last_sequence) {
            return Ok(false);
        }
        // Keep identity across inactivity; another feed's counter is not this feed's history.
        sequence.retired = true;
        Ok(true)
    }
}

/// Venue code of one feed key. A validated feed key always carries an
/// instrument identity; an unvalidated or unspecified one reports
/// `ExiVenue::Unspecified`, which matches no configured venue.
pub(crate) fn feed_venue(feed_key: &v1::FeedKey) -> i32 {
    feed_key
        .instrument
        .as_ref()
        .map_or(v1::ExiVenue::Unspecified as i32, |instrument| {
            instrument.venue
        })
}

/// This feed's key under another event family. Only a depth snapshot and the
/// delta feed it anchors pair, so each caller names the family it pairs with.
pub(crate) fn feed_key_in_family(feed_key: &v1::FeedKey, family: v1::EventFamily) -> v1::FeedKey {
    let mut key = feed_key.clone();
    key.family = family as i32;
    key
}

/// The newest value in place of an unread older value of the same feed. The
/// replacement records every sequence it supersedes, which must directly
/// precede it.
pub(crate) fn replace_conflated_event(
    pending: &SequencedMarketEvent,
    newest: &SequencedMarketEvent,
) -> Result<SequencedMarketEvent, MarketStreamError> {
    // Compare the namespace by reference. Building two namespaces here would
    // clone both the producer and the full feed key on every conflated value.
    if pending.producer() != newest.producer() || pending.feed_key() != newest.feed_key() {
        return Err(MarketStreamError::SequenceNamespaceMismatch);
    }
    let first = match &pending.inner.message.conflation {
        Some(v1::FeedConflation {
            superseded_feed_sequences: Some(range),
        }) => {
            if range.last.checked_add(1) != Some(pending.feed_sequence()) {
                return Err(MarketStreamError::CursorConflationMismatch);
            }
            range.first
        }
        _ => pending.feed_sequence(),
    };
    let expected = pending.feed_sequence().checked_add(1).ok_or_else(|| {
        MarketStreamError::FeedSequenceExhausted {
            feed_key: Box::new(newest.feed_key().clone()),
        }
    })?;
    if newest.feed_sequence() != expected {
        return Err(MarketStreamError::NonContiguousSequence {
            expected,
            received: newest.feed_sequence(),
        });
    }
    let mut message = newest.inner.message.clone();
    message.conflation = Some(v1::FeedConflation {
        superseded_feed_sequences: Some(v1::FeedSequenceRange {
            first,
            last: pending.feed_sequence(),
        }),
    });
    // The rest of the message was validated when it was sequenced, and the
    // replacement's sequence follows the covered range by construction, so
    // only the conflation field needs the contract's check. Validating the
    // whole event would need the owned key, and the shared event never does.
    message
        .conflation
        .as_ref()
        .expect("the replacement sets its conflation")
        .validate_contract()?;
    Ok(SequencedMarketEvent::shared(
        message,
        Arc::clone(newest.feed_key_arc()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn contract() -> v1::NormalizedMarketEvent {
        v1::NormalizedMarketEvent {
            identity: Some(v1::EventIdentity {
                producer: Some(v1::ProducerIdentity {
                    instance_id: "exi-market-stream-test".to_owned(),
                }),
                feed_sequence: 3,
            }),
            feed_key: Some(v1::FeedKey {
                instrument: Some(v1::InstrumentIdentity {
                    instrument_id: "instrument://binance/spot/BTCUSDT".to_owned(),
                    venue_symbol: "BTCUSDT".to_owned(),
                    venue: v1::ExiVenue::Binance as i32,
                    market_type: v1::MarketType::Spot as i32,
                }),
                family: v1::EventFamily::Bbo as i32,
                parameters: Some(v1::FeedParameters::default()),
            }),
            conflation: None,
            source_kind: v1::SourceKind::Websocket as i32,
            source_channel: Some(v1::SourceChannel::BookTicker as i32),
            connection_epoch: 1,
            source_sequence_first: Some(1),
            source_sequence_last: Some(2),
            source_sequence_previous: None,
            source_timestamps: Vec::new(),
            receive_timestamp: Some(v1::Timestamp {
                epoch_value: 1,
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::Receive as i32,
            }),
            payload: Some(v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                    bid_price: Some(v1::ExactDecimal {
                        unscaled: vec![1],
                        scale: 0,
                    }),
                    bid_quantity: Some(v1::ExactDecimal {
                        unscaled: vec![2],
                        scale: 0,
                    }),
                    ask_price: Some(v1::ExactDecimal {
                        unscaled: vec![3],
                        scale: 0,
                    }),
                    ask_quantity: Some(v1::ExactDecimal {
                        unscaled: vec![4],
                        scale: 0,
                    }),
                })),
            }),
        }
    }

    /// A replacement covers the queued value and any range it already
    /// covered, and validates its conflation without an owned key.
    #[test]
    fn a_conflation_replacement_covers_the_queued_range() {
        let sequenced = |sequence| {
            let mut contract = contract();
            contract.identity.as_mut().expect("identity").feed_sequence = sequence;
            SequencedMarketEvent::relayed(contract).expect("the contract validates")
        };
        let replacement = replace_conflated_event(&sequenced(1), &sequenced(2))
            .expect("the replacement validates");
        assert_eq!(replacement.feed_sequence(), 2);
        assert_eq!(
            replacement.message().conflation,
            Some(v1::FeedConflation {
                superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 1, last: 1 }),
            })
        );
        let extended = replace_conflated_event(&replacement, &sequenced(3))
            .expect("the replacement validates");
        assert_eq!(
            extended.message().conflation,
            Some(v1::FeedConflation {
                superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 1, last: 2 }),
            })
        );
    }

    /// A shared event carries its feed key beside the message. Restoring it
    /// must reproduce the contract's bytes and its queue byte length exactly.
    #[test]
    fn a_shared_event_restores_the_contract_bytes() {
        let contract = contract();
        let wire = contract.encode_to_vec();
        let event = SequencedMarketEvent::relayed(contract).expect("the contract validates");
        assert_eq!(event.encoded_len(), wire.len());
        assert_eq!(event.into_contract().encode_to_vec(), wire);
    }
}
