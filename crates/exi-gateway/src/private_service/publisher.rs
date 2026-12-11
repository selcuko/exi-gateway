//! Publisher for private service.

use super::*;

/// What publishing on a source needs from the account.
#[derive(Clone)]
pub(super) struct Publisher {
    pub(super) account: v1::AccountIdentity,
    pub(super) store: Arc<FactStore>,
    pub(super) sender: broadcast::Sender<Broadcast>,
    pub(super) pending: Arc<SyncMutex<AccountPending>>,
    pub(super) transport_facts: Arc<exi_venues::TransportFacts>,
}

impl Publisher {
    /// Record one venue fact from a command or a read, then apply and publish
    /// it on its source. The work is spawned because a consumer can cancel the
    /// caller, and it runs to completion after the caller goes away; the
    /// record's answer never suppresses the venue fact. A source's worker
    /// calls `record_and_publish` inline, because only a shutdown abort
    /// cancels it.
    pub(super) async fn publish_fact(
        &self,
        shared: &Arc<SourceShared>,
        fact: SourceFact,
    ) -> Option<FactRecordProblem> {
        let publisher = self.clone();
        let shared = Arc::clone(shared);
        let work =
            tokio::spawn(async move { publisher.record_and_publish(&shared, fact, false).await });
        work.await.unwrap_or_else(|error| {
            tracing::error!(%error, "a venue fact task failed");
            Some(FactRecordProblem::Unavailable(dependency_problem(
                "a venue fact task failed",
            )))
        })
    }

    /// Record one venue fact, then apply and publish it on its source. A write
    /// from the source's worker is queued without contacting the store while
    /// the store has not answered that source.
    pub(super) async fn record_and_publish(
        &self,
        shared: &SourceShared,
        mut fact: SourceFact,
        from_worker: bool,
    ) -> Option<FactRecordProblem> {
        let unanswered = if from_worker {
            shared.state.lock().store_unanswered.clone()
        } else {
            None
        };
        let (namespace, written, identity) = self.record(&mut fact, unanswered.as_ref()).await;
        if let (Some(identity), Some(payload)) = (&identity, fact.payload.payload.as_ref()) {
            let mut state = shared.state.lock();
            let was_empty = state.pending.is_empty();
            state.settle(identity, &fact.scope, payload, written.as_ref().err());
            note_store_answer(&mut state, identity, &written);
            if was_empty && !state.pending.is_empty() {
                shared.queued.notify_one();
            }
        }
        let kept_terminal = matches!(
            written,
            Ok(Recorded {
                kept_terminal: true,
                ..
            })
        );
        let problem = match written {
            // The record already held this fact, so its event was published
            // when the record took it.
            Ok(Recorded { new: false, .. }) => return None,
            Ok(_) => None,
            Err(problem) => Some(problem),
        };
        let record_scope = RecordScope {
            instrument_id: identity
                .as_ref()
                .and_then(|identity| identity.instrument_id.as_deref()),
            kind: identity.as_ref().map(|identity| identity.kind),
        };
        let mut state = shared.state.lock();
        // A live order the picture has forgotten stays forgotten: a
        // correction's own open-order read of it is not applied, and neither
        // is a live update the record kept terminal for an order the picture
        // does not hold. The event is still published either way.
        let forgotten = match fact.payload.payload.as_ref() {
            Some(v1::private_event_payload::Payload::Order(record))
                if record.state != v1::OrderState::Terminal as i32 =>
            {
                state.picture.forgot_order(record)
                    || (kept_terminal && !state.picture.holds_order(record))
            }
            _ => false,
        };
        let observed_at = match producer_timestamp_now() {
            Ok(observed_at) => observed_at,
            Err(error) => {
                state.picture.gap = true;
                tracing::error!(source = ?shared.source, %error, "a private event has no observation time");
                return problem;
            }
        };
        let Some(stream) = state.stream.as_mut() else {
            return problem;
        };
        let mut envelope = match stream.envelope(fact) {
            Ok(envelope) => envelope,
            Err(error) => {
                tracing::error!(source = ?shared.source, %error, "a private event could not be sequenced");
                return problem;
            }
        };
        envelope.namespace = namespace;
        if !forgotten {
            if let Err(detail) =
                state
                    .picture
                    .observe(self.store.namespaces(), &envelope, &observed_at)
            {
                state.picture.gap = true;
                tracing::warn!(source = ?shared.source, detail, "a private event could not be applied to the picture");
            }
        }
        // The event is routed by the owner of the order it names, which the
        // picture derives from the client ID it already holds. A fact that
        // states no client ID is not foreign when its order is known.
        let owner = match envelope
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref())
        {
            Some(v1::private_event_payload::Payload::Order(record)) => {
                state.picture.order_namespace(record)
            }
            _ => None,
        };
        if let Some(owner) = owner {
            envelope.namespace = Some(owner);
        }
        envelope.freshness = Some(state.freshness(&observed_at, record_scope));
        let _ = self.sender.send(Broadcast {
            item: v1::PrivateStreamItem {
                item: Some(v1::private_stream_item::Item::Event(Box::new(envelope))),
            },
            markets: Arc::clone(&shared.markets),
        });
        problem
    }

    /// Record a fact of a wallet no source carries. It is never published: no
    /// stream carries its scope. A write the store did not answer is retried
    /// like any pending fact.
    pub(super) async fn record_uncarried(&self, mut fact: SourceFact) -> Option<FactRecordProblem> {
        let publisher = self.clone();
        let work = tokio::spawn(async move {
            let (_, written, identity) = publisher.record(&mut fact, None).await;
            if let (Some(identity), Some(payload)) = (&identity, fact.payload.payload.as_ref()) {
                settle_pending(
                    &mut publisher
                        .pending
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .facts,
                    identity,
                    &fact.scope,
                    payload,
                    written.as_ref().err(),
                );
            }
            written.err()
        });
        work.await.unwrap_or_else(|error| {
            tracing::error!(%error, "a venue fact task failed");
            Some(FactRecordProblem::Unavailable(dependency_problem(
                "a venue fact task failed",
            )))
        })
    }

    /// Attribute one fact to its namespace and write it to the durable record.
    /// With `unanswered`, the store did not answer an earlier write and this
    /// one is not attempted.
    pub(super) async fn record(
        &self,
        fact: &mut SourceFact,
        unanswered: Option<&v1::Problem>,
    ) -> (
        Option<String>,
        Result<Recorded, FactRecordProblem>,
        Option<FactIdentity>,
    ) {
        if let Some(v1::private_event_payload::Payload::Fill(fill)) = fact.payload.payload.as_mut()
        {
            if fill.position_side.is_none()
                && fill.instrument.as_ref().is_some_and(|instrument| {
                    instrument.market_type == v1::MarketType::Futures as i32
                })
            {
                if let Some(instrument) = fill.instrument.as_ref() {
                    match self
                        .store
                        .order_by_exchange_id(&fact.scope, instrument, &fill.exchange_order_id)
                        .await
                    {
                        Ok(Some(order))
                            if order.instrument == *instrument
                                && order.position_side_origin == Some(v1::ValueOrigin::Venue) =>
                        {
                            fill.position_side = order.position_side.map(|side| side as i32)
                        }
                        Ok(_) => {}
                        Err(error) => {
                            tracing::debug!(%error, "execution position side was not read from the same-order record")
                        }
                    }
                }
            }
        }
        let attribution =
            attribute_payload(&self.account, &mut fact.payload, self.store.namespaces());
        let Some(payload) = fact.payload.payload.as_ref() else {
            return (None, Ok(Recorded::NEW), None);
        };
        let identity = fact_identity(payload);
        let name = || fact_name(&fact.scope, payload);
        let mut written = match &identity {
            Some(identity) if !identity.keyed => Err(FactRecordProblem::Refused(named_problem(
                &name(),
                invalid_problem("the venue fact carries no identity the record can key"),
            ))),
            Some(_) => match unanswered {
                Some(problem) => Err(FactRecordProblem::Unavailable(named_problem(
                    &name(),
                    problem.clone(),
                ))),
                None => record_fact(&self.store, &self.account, &fact.scope, payload).await,
            },
            None => Ok(Recorded::NEW),
        };
        let namespace = match attribution {
            Ok(namespace) => namespace,
            Err(problem) => {
                if written.is_ok() {
                    written = Err(FactRecordProblem::Refused(named_problem(&name(), problem)));
                }
                None
            }
        };
        match &written {
            Err(FactRecordProblem::Refused(problem)) => {
                tracing::error!(detail = %problem.detail, "the record refuses a venue fact; it is reported and not retried");
            }
            Err(FactRecordProblem::Unavailable(problem)) => {
                tracing::warn!(detail = %problem.detail, "a venue fact was not recorded; it is written again at the next correction");
            }
            Ok(_) => {}
        }
        (namespace, written, identity)
    }

    /// Publish a venue observation that is not a durable fact and is already
    /// applied, such as the account a correction settled.
    pub(super) fn announce(&self, shared: &SourceShared, fact: SourceFact) {
        let mut state = shared.state.lock();
        let Ok(observed_at) = producer_timestamp_now() else {
            tracing::error!(source = ?shared.source, "a corrected account has no observation time");
            return;
        };
        let freshness = state.freshness(&observed_at, RecordScope::default());
        let Some(stream) = state.stream.as_mut() else {
            return;
        };
        match stream.envelope(fact) {
            Ok(mut envelope) => {
                envelope.freshness = Some(freshness);
                let _ = self.sender.send(Broadcast {
                    item: v1::PrivateStreamItem {
                        item: Some(v1::private_stream_item::Item::Event(Box::new(envelope))),
                    },
                    markets: Arc::clone(&shared.markets),
                });
            }
            Err(error) => {
                tracing::error!(source = ?shared.source, %error, "a corrected account could not be sequenced");
            }
        }
    }

    /// Move a source's stream state and publish the status it moved to.
    pub(super) fn publish_status<F>(&self, shared: &SourceShared, transition: F)
    where
        F: FnOnce(
            &mut SourceState,
            &mut PrivateStreamCoordinator,
            i64,
        ) -> Result<v1::PrivateStreamStatus, PrivateStreamError>,
    {
        let mut state = shared.state.lock();
        let Some(mut stream) = state.stream.take() else {
            return;
        };
        let status = transition(&mut state, &mut stream, epoch_ms());
        state.stream = Some(stream);
        match status {
            Ok(mut status) => {
                status.freshness = producer_timestamp_now()
                    .ok()
                    .map(|observed_at| state.freshness(&observed_at, RecordScope::default()));
                self.transport_facts
                    .publish(v1::transport_fact_item::Item::PrivateSource(Box::new(
                        status.clone(),
                    )));
                let _ = self.sender.send(Broadcast {
                    item: status_item(status),
                    markets: Arc::clone(&shared.markets),
                });
            }
            Err(error) => {
                tracing::error!(source = ?shared.source, %error, "a private source status could not be built");
            }
        }
    }

    /// Write again the account-level records the store did not answer for, in
    /// the order they arrived. Each leaves its queue only after its own write
    /// succeeds or is refused. The flush stops at the first write the store
    /// does not answer and returns its problem; the rest wait for the next
    /// round.
    pub(super) async fn flush_account_pending(&self) -> Option<v1::Problem> {
        let (loans, transfers, facts) = {
            let pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            (
                pending.loans.clone(),
                pending.transfers.clone(),
                pending.facts.clone(),
            )
        };
        let observed_at = match producer_timestamp_now() {
            Ok(observed_at) => observed_at,
            Err(error) => return Some(dependency_problem(&error.to_string())),
        };
        for loan in loans {
            let written = self
                .store
                .upsert_observed_loan(&loan.0, &loan.1, &observed_at)
                .await;
            if let Err(error) = &written {
                if !error.is_deterministic() {
                    return Some(error.problem());
                }
                tracing::error!(%error, "the record refuses a loan movement; it is not retried");
            }
            self.pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .loans
                .retain(|candidate| *candidate != loan);
        }
        for transfer in transfers {
            let written = self
                .store
                .upsert_observed_transfer(&transfer, &observed_at)
                .await;
            if let Err(error) = &written {
                if !error.is_deterministic() {
                    return Some(error.problem());
                }
                tracing::error!(%error, "the record refuses a transfer; it is not retried");
            }
            self.pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .transfers
                .retain(|candidate| *candidate != transfer);
        }
        for fact in facts {
            let written = record_fact(&self.store, &self.account, &fact.scope, &fact.payload).await;
            if let Err(FactRecordProblem::Refused(problem)) = &written {
                tracing::error!(detail = %problem.detail, "the record refuses a venue fact; it is reported and not retried");
            }
            settle_pending(
                &mut self
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .facts,
                &fact.identity,
                &fact.scope,
                &fact.payload,
                written.as_ref().err(),
            );
            if let Err(FactRecordProblem::Unavailable(problem)) = written {
                return Some(problem);
            }
        }
        None
    }
}
