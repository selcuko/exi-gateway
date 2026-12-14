//! Source for private service.

use super::*;

/// The session generation a source accepts frames from.
#[derive(Default)]
pub(super) struct SessionGeneration {
    pub(super) generation: u64,
    pub(super) ready: bool,
}

impl SessionGeneration {
    pub(super) fn observe_ready(&mut self, generation: u64) -> bool {
        if generation == 0
            || generation < self.generation
            || (generation == self.generation && self.ready)
        {
            return false;
        }
        self.generation = generation;
        self.ready = true;
        true
    }

    pub(super) fn observe_lost(&mut self, generation: u64) -> bool {
        if self.generation != generation || !self.ready {
            return false;
        }
        self.ready = false;
        true
    }

    pub(super) const fn accepts(&self, generation: u64) -> bool {
        self.ready && self.generation == generation
    }
}

/// What one source's correction reads need. The read is the only part of a
/// round that runs in its own, abortable task.
pub(super) struct RoundSource {
    pub(super) shared: Arc<SourceShared>,
    pub(super) backend: Arc<NativeVenueExecution>,
    pub(super) account: v1::AccountIdentity,
    pub(super) client_id: String,
    pub(super) commands: mpsc::Sender<SourceCommand>,
}

pub(super) struct SourceTask {
    pub(super) shared: Arc<SourceShared>,
    pub(super) commands: mpsc::Receiver<SourceCommand>,
    pub(super) round: RoundSource,
    pub(super) publisher: Publisher,
    pub(super) venue: v1::ExiVenue,
    pub(super) producer: v1::ProducerIdentity,
    pub(super) connector: Arc<dyn PrivateConnector>,
    pub(super) transport_recovery: PrivateTransportRecovery,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) failures: u32,
}

/// Run one source's loop once, reporting a panic as its failure.
pub(super) async fn run_source_once(index: usize, task: SourceTask) -> SourceExit {
    let started = Instant::now();
    let failures = task.failures;
    let result = match AssertUnwindSafe(run_source(task)).catch_unwind().await {
        Ok(result) => result,
        Err(_) => {
            tracing::error!(index, "a private source loop panicked");
            Err(PrivateServiceError::WorkerExited)
        }
    };
    SourceExit {
        index,
        healthy: session_proved_healthy(true, started),
        result,
        failures,
    }
}

/// The next scheduled round and what it reads. When the picture holds a refused
/// open-order row, the scheduled round comes within the prompt floor and reads
/// only the wallets' open orders.
pub(super) fn scheduled_round_at(
    next_correction: tokio::time::Instant,
    now: tokio::time::Instant,
    refused_order: bool,
) -> (tokio::time::Instant, RoundRead) {
    if !refused_order {
        return (next_correction, RoundRead::Projection);
    }
    // The floor caps the wait to the next correction; it never pulls a round
    // forward. A round the fills or problem backoff already scheduled sooner
    // still starts sooner, and reads the projection.
    let prompt = now + Duration::from_millis(PROMPT_CORRECTION_MS.unsigned_abs());
    if prompt < next_correction {
        (prompt, RoundRead::OpenOrders)
    } else {
        (next_correction, RoundRead::Projection)
    }
}

/// One source's worker: it owns the source's venue session and decoder,
/// applies its events, and applies and records its correction rounds, which
/// run on startup, a reconnect, a rejected frame, a source-sequence gap, a
/// venue-fresh read, a fact going into the source's empty queue, and after an
/// hour with none of these. Only a round's venue read runs in a separate task;
/// recording and publishing never do.
pub(super) async fn run_source(task: SourceTask) -> Result<(), PrivateServiceError> {
    let SourceTask {
        shared,
        mut commands,
        round: round_source,
        publisher,
        venue,
        producer,
        connector,
        transport_recovery,
        mut shutdown,
        failures: _,
    } = task;
    let source = shared.source;
    let account = publisher.account.clone();
    {
        let mut state = shared.state.lock();
        if state.stream.is_none() {
            state.stream = Some(PrivateStreamCoordinator::new(
                venue,
                account.clone(),
                producer,
                shared.scopes.clone(),
            )?);
        }
        state.connected = false;
        state.authentication = None;
        state.picture.gap = true;
        state.repair_round = None;
        state.picture.end_correction();
    }
    publisher.publish_status(&shared, |_, stream, observed_ms| stream.start(observed_ms));
    seed_retained_orders(&shared, &publisher).await;
    let (events_sender, mut events) = mpsc::channel(PRIVATE_SOURCE_CAPACITY);
    let mut decoder = connector.decoder(&account);
    let mut workers = connector.spawn(
        &[source],
        account.clone(),
        round_source.client_id.clone(),
        events_sender,
        shutdown.clone(),
    );
    tracing::info!(source = ?source, "private source worker started");
    let mut session = SessionGeneration::default();
    let mut round: Option<RoundTask> = None;
    let mut refused = false;
    let mut events_open = true;
    let mut unexpected_exit = false;
    // The next scheduled round, on the monotonic clock: a wall-clock step does
    // not move it. Ready, a correction demand and a frame that needs a
    // correction start a round at once instead.
    let mut next_correction = tokio::time::Instant::now();
    let mut correction_retry = Duration::from_secs(1);
    let mut fills_retry = Duration::from_secs(1);
    let correction_fallback = Duration::from_millis(CORRECTION_FALLBACK_MS.unsigned_abs());
    loop {
        // A refused order row is replaced only by a correction whose open-order
        // read refuses nothing, and the stream event that ends the order starts
        // no round; while one rests, the next round comes within the prompt
        // floor and reads only the wallets' open orders.
        let (ready_at, read_kind) = scheduled_round_at(
            next_correction,
            tokio::time::Instant::now(),
            shared.state.lock().picture.holds_refused_orders(),
        );
        tokio::select! {
            () = tokio::time::sleep_until(ready_at), if !refused && round.is_none() => {
                start_round(
                    &mut round,
                    &round_source,
                    &publisher,
                    AuthenticatedTransportCallOrigin::ExiRecovery,
                    read_kind,
                )
                .await;
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            () = shared.queued.notified() => {
                // A fact that went into the empty queue brings the next round
                // forward to the retry delay of a round that met the store, so
                // queued facts do not wait for the hourly round. That round
                // flushes the queue once the store answers again, and until
                // then rounds retry on that delay. A round in flight flushes
                // the queue itself.
                if round.is_none() && !shared.state.lock().pending.is_empty() {
                    next_correction =
                        next_correction.min(tokio::time::Instant::now() + correction_retry);
                }
            }
            command = commands.recv() => {
                let Some(command) = command else {
                    break;
                };
                match command {
                    SourceCommand::CorrectionDemand => {
                        if refused {
                            continue;
                        }
                        // A consumer's venue-fresh read is always sent, so a
                        // round EXI's estimate paces is replaced by one it does not.
                        if round.as_ref().is_some_and(|task| !task.origin.is_consumer()) {
                            restart_round_as(
                                &mut round,
                                &round_source,
                                &publisher,
                                AuthenticatedTransportCallOrigin::Consumer,
                            )
                            .await;
                        } else {
                            start_round(
                                &mut round,
                                &round_source,
                                &publisher,
                                AuthenticatedTransportCallOrigin::Consumer,
                                RoundRead::Projection,
                            )
                            .await;
                        }
                    }
                    SourceCommand::RoundRead { round_id, order_only, read } => {
                        if shared.state.lock().repair_round != Some(round_id) {
                            continue;
                        }
                        round = None;
                        // Recording and publishing run here, in the source's
                        // own worker, so no consumer cancels them halfway; a
                        // shutdown abort can still interrupt one at an await.
                        // The store is asked again before the read is applied:
                        // it may have recovered while the venue was read.
                        shared.state.lock().store_unanswered = None;
                        flush_pending(&shared, &publisher).await;
                        if order_only {
                            // The round reads only the wallets' open orders and
                            // applies them without moving the source's status,
                            // gap flag, last correction time or round counter.
                            // The schedule it was due before stands; the prompt
                            // floor brings the next round forward while a
                            // refused row rests.
                            match *read {
                                Ok(read) => {
                                    if let Err(problem) =
                                        apply_order_correction(&shared, &publisher, read).await
                                    {
                                        tracing::warn!(
                                            source = ?source,
                                            detail = %problem.detail,
                                            "an order-only correction was not applied"
                                        );
                                    }
                                }
                                Err(problem) => {
                                    tracing::warn!(
                                        source = ?source,
                                        detail = %problem.detail,
                                        "an order-only correction read failed"
                                    );
                                }
                            }
                            finish_order_round(&shared);
                            continue;
                        }
                        let outcome = match *read {
                            Ok(read) => apply_correction(&shared, &publisher, read).await,
                            Err(problem) => match postponed_retry_ms(&problem) {
                                // EXI's own estimate postponed the read; the venue
                                // was not called, so the source keeps its status.
                                Some(retry_after_ms) => {
                                    next_correction = tokio::time::Instant::now()
                                        + Duration::from_millis(retry_after_ms.unsigned_abs());
                                    tracing::info!(
                                        source = ?source,
                                        retry_after_ms,
                                        "private source correction postponed by EXI's rate estimate"
                                    );
                                    postpone_round(&shared, problem);
                                    continue;
                                }
                                None => RoundOutcome::failed(problem),
                            },
                        };
                        let now = tokio::time::Instant::now();
                        if outcome.problem.is_some() {
                            next_correction = now + correction_retry;
                            correction_retry = (correction_retry * 2).min(Duration::from_secs(30));
                        } else if outcome.fills_pending {
                            correction_retry = Duration::from_secs(1);
                            next_correction = now + fills_retry;
                            fills_retry = (fills_retry * 2).min(correction_fallback);
                        } else {
                            correction_retry = Duration::from_secs(1);
                            fills_retry = Duration::from_secs(1);
                            next_correction = now + correction_fallback;
                        }
                        finish_round(&shared, &publisher, outcome);
                    }
                }
            }
            event = events.recv(), if events_open => {
                let Some(event) = event else {
                    events_open = false;
                    if !refused && !*shutdown.borrow() {
                        unexpected_exit = true;
                        break;
                    }
                    continue;
                };
                match event {
                    PrivateSourceEvent::Ready { generation, .. } => {
                        if !session.observe_ready(generation) {
                            continue;
                        }
                        tracing::info!(source = ?source, generation, "private session ready");
                        transport_recovery.accelerate(source);
                        decoder.reset_connection(source);
                        refused = false;
                        {
                            let mut state = shared.state.lock();
                            state.connected = true;
                            state.source_problem = None;
                        }
                        // Events between the in-flight read and this session
                        // were not observed; the round reads again.
                        restart_round(&mut round, &round_source, &publisher).await;
                    }
                    PrivateSourceEvent::Frame {
                        generation,
                        payload,
                        authoritative_fill,
                        received_at_ms,
                        ..
                    } => {
                        if !session.accepts(generation) {
                            continue;
                        }
                        let scope = v1::ExecutionAccountScope {
                            account: Some(account.clone()),
                            wallet: source.wallet as i32,
                        };
                        let (markets, kind) = decoder.input_cell(source, &payload);
                        let decoded = decoder.decode(&scope, source, &payload, authoritative_fill.as_deref());
                        let accepted = match &decoded {
                            Ok(PrivateFrameOutcome::Data(frame)) => frame.rejected.is_empty(),
                            Ok(PrivateFrameOutcome::SessionInvalidated { .. }) => true,
                            Err(_) => false,
                        };
                        let outcome = if accepted {
                            exi_venues::venue_inputs::Outcome::Decoded
                        } else {
                            exi_venues::venue_inputs::Outcome::Refused
                        };
                        for market in markets {
                            round_source.backend.inputs.record(exi_venues::venue_inputs::Cell {
                                venue: venue as i32, market: market as i32, surface: "private", item: kind.to_owned(),
                            }, outcome, 1);
                        }
                        match decoded {
                            Err(error) => {
                                reject_frame(&shared, &publisher, kind, &error.to_string());
                                restart_round(&mut round, &round_source, &publisher).await;
                            }
                            Ok(PrivateFrameOutcome::SessionInvalidated { .. }) => {
                                tracing::warn!(source = ?source, generation, "the venue invalidated the private session");
                                shared.state.lock().picture.gap = true;
                                publisher.publish_status(&shared, |_, stream, observed_ms| {
                                    stream.reconnect(observed_ms)
                                });
                                restart_round(&mut round, &round_source, &publisher).await;
                            }
                            Ok(PrivateFrameOutcome::Data(frame)) => {
                                for event in frame.events {
                                    publisher
                                        .record_and_publish(
                                            &shared,
                                            SourceFact {
                                                scope: scope.clone(),
                                                market_type: event.market_type as i32,
                                                payload: event.payload,
                                                source_timestamp: Some(event.source_timestamp),
                                                source_sequence: event.source_sequence,
                                                venue_event_id: Some(event.venue_event_id),
                                                received_at_ms,
                                            },
                                            true,
                                        )
                                        .await;
                                }
                                if let Some(reason) = frame.rejected.first() {
                                    reject_frame(
                                        &shared,
                                        &publisher,
                                        kind,
                                        &format!(
                                            "{} event(s) of the frame were rejected; the others applied; first: {reason}",
                                            frame.rejected.len()
                                        ),
                                    );
                                    restart_round(&mut round, &round_source, &publisher).await;
                                } else if frame.requires_snapshot_reconciliation {
                                    shared.state.lock().picture.gap = true;
                                    publisher.publish_status(&shared, |_, stream, observed_ms| {
                                        stream.begin_repair(
                                            v1::PrivateStreamRepairReason::SourceSequenceGap,
                                            None,
                                            observed_ms,
                                        )
                                    });
                                    restart_round(&mut round, &round_source, &publisher).await;
                                }
                            }
                        }
                    }
                    PrivateSourceEvent::ConnectionLost { generation, .. } => {
                        if !session.observe_lost(generation) {
                            continue;
                        }
                        tracing::info!(source = ?source, generation, "private session connection lost");
                        publisher.publish_status(&shared, |state, stream, observed_ms| {
                            state.connected = false;
                            state.picture.gap = true;
                            stream.reconnect(observed_ms)
                        });
                    }
                    PrivateSourceEvent::SourceUnavailable { problem, .. } => {
                        refused = true;
                        if let Some(task) = round.take() { task.handle.abort(); }
                        publisher.publish_status(&shared, |state, stream, observed_ms| {
                            state.connected = false;
                            state.picture.gap = true;
                            state.repair_round = None;
                            state.picture.end_correction();
                            state.source_problem = Some(problem.clone());
                            state.correction_problem = Some(problem.clone());
                            stream.fail_repair(problem, observed_ms)
                        });
                        shared.rounds.send_modify(|rounds| *rounds = rounds.wrapping_add(1));
                    }
                    PrivateSourceEvent::AuthenticationRefused { problem, .. } => {
                        refused = true;
                        if let Some(task) = round.take() {
                            task.handle.abort();
                        }
                        publisher.publish_status(&shared, |state, stream, observed_ms| {
                            state.connected = false;
                            state.picture.gap = true;
                            state.repair_round = None;
                            state.picture.end_correction();
                            state.authentication = Some(problem.clone());
                            stream.closed(problem, observed_ms)
                        });
                        // A read waiting on a correction answers the refusal.
                        shared.rounds.send_modify(|rounds| *rounds = rounds.wrapping_add(1));
                    }
                }
            }
            // A session task that ends drops its event sender; the event
            // branch sees the channel close after the task's last event.
            worker = workers.join_next(), if !workers.is_empty() => {
                if let Some(Err(error)) = worker {
                    tracing::error!(source = ?source, %error, "private source session task failed");
                }
            }
        }
    }
    if let Some(task) = round.take() {
        task.handle.abort();
    }
    workers.abort_all();
    while workers.join_next().await.is_some() {}
    if !refused {
        let problem = if unexpected_exit {
            dependency_problem("the private source session stopped before shutdown")
        } else {
            dependency_problem("private account worker stopped")
        };
        publisher.publish_status(&shared, |state, stream, observed_ms| {
            state.connected = false;
            state.picture.gap = true;
            state.repair_round = None;
            state.picture.end_correction();
            stream.closed(problem, observed_ms)
        });
        shared
            .rounds
            .send_modify(|rounds| *rounds = rounds.wrapping_add(1));
    }
    tracing::info!(source = ?source, unexpected_exit, "private source worker stopped");
    if unexpected_exit {
        Err(PrivateServiceError::WorkerExited)
    } else {
        Ok(())
    }
}

/// A frame, or events of it, the decoder rejected: the frame is skipped and
/// the rejection is charged to its source, which repairs in the same epoch.
/// The log names the frame's native event type, a closed venue label, so a
/// rejection can be named without the frame's text.
pub(super) fn reject_frame(
    shared: &SourceShared,
    publisher: &Publisher,
    event: &str,
    reason: &str,
) {
    tracing::warn!(source = ?shared.source, event, reason, "a private frame was rejected");
    let problem = problem(
        PRIVATE_FRAME_REJECTED_ERROR_ID,
        v1::ProblemCategory::Upstream,
        "private frame rejected",
        &format!("{:?}: {reason}", shared.source),
        v1::RetryDisposition::Retryable,
    );
    publisher.publish_status(shared, |state, stream, observed_ms| {
        state.picture.gap = true;
        stream.begin_repair(
            v1::PrivateStreamRepairReason::DecoderRejection,
            Some(problem),
            observed_ms,
        )
    });
}

/// Retained venue orders seed identity checks after a process restart. Their
/// presence does not make the picture current before correction.
pub(super) async fn seed_retained_orders(shared: &SourceShared, publisher: &Publisher) {
    for wallet in &shared.wallets {
        let scope = v1::ExecutionAccountScope {
            account: Some(publisher.account.clone()),
            wallet: *wallet as i32,
        };
        let orders = match publisher.store.open_orders(&scope, None).await {
            Ok(orders) => orders,
            Err(error) => {
                tracing::warn!(source = ?shared.source, wallet = ?wallet, %error, "retained open orders could not be read");
                continue;
            }
        };
        for stored in orders {
            if !shared.carries_fact(stored.account_scope.wallet, stored.instrument.market_type) {
                continue;
            }
            if let Ok(mut order) = publisher.store.order_record(&stored, None).await {
                if attribute_order(&mut order, publisher.store.namespaces()).is_ok() {
                    shared.state.lock().picture.observe_order(&order);
                }
            }
        }
    }
}
