//! Round for private service.

use super::*;

/// One round's venue read in flight, and whose work it is: EXI's scheduled
/// round, or the round a consumer's venue-fresh read asked for.
pub(super) struct RoundTask {
    pub(super) handle: JoinHandle<()>,
    pub(super) origin: AuthenticatedTransportCallOrigin,
}

/// What a scheduled round reads. A refused open-order row is not fills
/// evidence and starts no round of its own, so while one rests the round reads
/// only the wallets' open orders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RoundRead {
    Projection,
    OpenOrders,
}

/// Start one round's venue read in its own task. A restart tears down this read
/// alone; the source's worker records and publishes what it returns inline, so
/// a shutdown abort can interrupt that work too.
///
/// The source's queue goes to the store first, so the round reads the venue
/// with every queued order recorded and writes each fill it reads in this
/// round. A store that does not answer leaves the queue as it was, and the
/// round reads the venue anyway.
pub(super) async fn start_round(
    round: &mut Option<RoundTask>,
    source: &RoundSource,
    publisher: &Publisher,
    origin: AuthenticatedTransportCallOrigin,
    read_kind: RoundRead,
) {
    if round.is_some() {
        return;
    }
    // Each round asks the store again: an earlier mark would hold a quiet
    // source degraded after Postgres recovered.
    source.shared.state.lock().store_unanswered = None;
    flush_pending(&source.shared, publisher).await;
    let (round_id, known_orders, order_wallets) = {
        let mut state = source.shared.state.lock();
        // Queue evidence a fact leaving the queue made stale is rebuilt here,
        // so the file names the oldest fact the queue still holds.
        state.refresh_queue_evidence();
        // Overflow evidence a failed write left out of the file is written
        // again at each round until a write succeeds.
        if state.overflow.unwritten.is_some() {
            state.write_overflow(&[]);
        }
        state.picture.begin_correction();
        state.repair_generation = state.repair_generation.wrapping_add(1);
        state.repair_round = Some(state.repair_generation);
        state.round_started_ms = epoch_ms();
        let order_wallets = match read_kind {
            RoundRead::Projection => None,
            // The refused rows name the wallets whose open orders this round
            // reads; a row names no instrument yet.
            RoundRead::OpenOrders => Some(state.picture.refused_order_wallets()),
        };
        let known_orders = match &order_wallets {
            None => state.picture.open_orders(None, None, None),
            Some(wallets) => wallets
                .iter()
                .flat_map(|wallet| state.picture.open_orders(Some(*wallet as i32), None, None))
                .collect(),
        };
        (state.repair_generation, known_orders, order_wallets)
    };
    let shared = Arc::clone(&source.shared);
    let backend = Arc::clone(&source.backend);
    let account = source.account.clone();
    let client_id = source.client_id.clone();
    let commands = source.commands.clone();
    let order_only = order_wallets.is_some();
    let handle = tokio::spawn(async move {
        let caller = crate::ExiClient::new(&client_id).with_deadline(Some(
            tokio::time::Instant::now() + CORRECTION_ROUND_DEADLINE,
        ));
        let scope = if origin.is_consumer() {
            caller.scope()
        } else {
            caller.scope().recovery()
        };
        let evidence = |snapshots: &[v1::AccountSnapshot], orders: &[&v1::OrderRecord]| {
            let (prior, pending, earliest) = {
                let state = shared.state.lock();
                let earliest: Vec<(CorrectionInstrument, v1::Timestamp)> = state
                    .overflow
                    .instruments
                    .iter()
                    .filter_map(|instrument| {
                        Some((instrument.selection.clone(), instrument.earliest.clone()?))
                    })
                    .collect();
                (
                    state.picture.accounts.clone(),
                    state.fills_pending.clone(),
                    earliest,
                )
            };
            let found = picture::fills_evidence(&prior, snapshots, orders)?;
            let mut selected = found.instruments;
            selected.extend(pending.instruments);
            let mut moved = pending.assets;
            for (wallet, assets) in found.moved_assets {
                moved.entry(wallet).or_default().extend(assets);
            }
            let mut unresolved_assets = BTreeMap::new();
            let mut problem = None;
            for (wallet, assets) in moved {
                if assets.len() < 2 || !shared.carries_fact(wallet, v1::MarketType::Spot as i32) {
                    continue;
                }
                match backend.spot_pairs(account.venue, &assets) {
                    Ok(pairs) => {
                        selected.extend(pairs.into_iter().map(|instrument| CorrectionInstrument {
                            scope: v1::ExecutionAccountScope {
                                account: Some(account.clone()),
                                wallet,
                            },
                            instrument,
                        }))
                    }
                    Err(failure) => {
                        problem.get_or_insert(failure);
                        unresolved_assets.insert(wallet, assets);
                    }
                }
            }
            let mut distinct: Vec<CorrectionInstrument> = Vec::new();
            for selection in selected {
                if shared.covers(&selection) && !distinct.contains(&selection) {
                    distinct.push(selection);
                }
            }
            Ok(crate::venue_execution::RoundEvidence {
                selected: distinct,
                earliest,
                unresolved_assets,
                problem,
            })
        };
        let read = match order_wallets {
            Some(wallets) => {
                backend
                    .open_orders_projection(scope, &account, &wallets, &known_orders, None)
                    .await
            }
            None => {
                backend
                    .account_projection(
                        scope,
                        &account,
                        shared.source.wallet,
                        &evidence,
                        &known_orders,
                    )
                    .await
            }
        };
        let _ = commands
            .send(SourceCommand::RoundRead {
                round_id,
                order_only,
                read: Box::new(read),
            })
            .await;
    });
    *round = Some(RoundTask { handle, origin });
}

/// Read again for the round in flight, keeping whose work it is.
pub(super) async fn restart_round(
    round: &mut Option<RoundTask>,
    source: &RoundSource,
    publisher: &Publisher,
) {
    let origin = round
        .as_ref()
        .map_or(AuthenticatedTransportCallOrigin::ExiRecovery, |task| {
            task.origin
        });
    restart_round_as(round, source, publisher, origin).await;
}

pub(super) async fn restart_round_as(
    round: &mut Option<RoundTask>,
    source: &RoundSource,
    publisher: &Publisher,
    origin: AuthenticatedTransportCallOrigin,
) {
    if let Some(task) = round.take() {
        task.handle.abort();
    }
    start_round(round, source, publisher, origin, RoundRead::Projection).await;
}

/// The delay EXI's own rate estimate set when it postponed a round's read.
pub(super) fn postponed_retry_ms(problem: &v1::Problem) -> Option<i64> {
    if problem.error_id != EXI_POSTPONED_ERROR_ID {
        return None;
    }
    let retry_after = problem.retry_after.as_ref()?;
    if v1::TimeUnit::try_from(retry_after.unit).ok()? != v1::TimeUnit::Seconds {
        return None;
    }
    i64::try_from(retry_after.duration_value.checked_mul(1_000)?).ok()
}

/// End a postponed round without touching the source's status. Only EXI's own
/// round is postponed, so a venue-fresh read keeps waiting for its own round.
pub(super) fn postpone_round(shared: &SourceShared, problem: v1::Problem) {
    let mut state = shared.state.lock();
    state.repair_round = None;
    state.picture.end_correction();
    state.correction_problem = Some(problem);
}

/// Settle a finished round on its source's state and status.
pub(super) fn finish_round(shared: &SourceShared, publisher: &Publisher, outcome: RoundOutcome) {
    publisher.publish_status(shared, |state, stream, observed_ms| {
        state.repair_round = None;
        state.picture.end_correction();
        state.correction_problem = outcome.problem.clone();
        let settled = outcome.problem.is_none()
            && state.pending.is_empty()
            && state.overflow.instruments.is_empty();
        state.picture.gap = !settled || !state.connected;
        if settled {
            state.picture.last_corrected_at = producer_timestamp_now().ok();
        }
        match outcome.problem {
            Some(problem) => stream.fail_repair(problem, observed_ms),
            None if state.connected => {
                stream.complete_repair(outcome.coverage_problem.clone(), observed_ms)
            }
            None => stream.status(observed_ms),
        }
    });
    shared
        .rounds
        .send_modify(|rounds| *rounds = rounds.wrapping_add(1));
}

/// Settle a finished order-only round: end the correction in flight and leave
/// the source's status, gap flag and last correction time as they were. It
/// moves no round counter, so a consumer's venue-fresh read still waits for a
/// whole-account correction.
pub(super) fn finish_order_round(shared: &SourceShared) {
    let mut state = shared.state.lock();
    state.repair_round = None;
    state.picture.end_correction();
}

/// One problem naming what a completed round could not cover: a fills read
/// that stopped, a fill row the record will never express, and a correction
/// row it refused. Each part keeps its own reason; the source stays current.
fn round_problem(
    fills: Option<v1::Problem>,
    retention: &[(CorrectionInstrument, v1::Problem)],
    failed: &[(CorrectionInstrument, v1::Problem)],
    inexpressible: &[(CorrectionInstrument, usize, v1::Problem)],
    refused_rows: &[(i32, &'static str, v1::Problem)],
) -> Option<v1::Problem> {
    let mut problem = fills
        .as_ref()
        .or_else(|| retention.first().map(|(_, problem)| problem))
        .or_else(|| failed.first().map(|(_, problem)| problem))
        .or_else(|| inexpressible.first().map(|(_, _, problem)| problem))
        .or_else(|| refused_rows.first().map(|(_, _, problem)| problem))?
        .clone();
    let mut details = Vec::new();
    if let Some(fills) = fills {
        details.push(fills.detail);
    }
    if !retention.is_empty() {
        let refused = retention
            .iter()
            .map(|(selection, problem)| {
                format!(
                    "{} in wallet {}: {}",
                    selection.instrument.instrument_id,
                    wallet_name(selection.scope.wallet),
                    problem.detail
                )
            })
            .collect::<Vec<_>>();
        details.push(format!(
            "fills history starts at the venue's boundary for {}; coverage begins there",
            refused.join("; ")
        ));
    }
    if !failed.is_empty() {
        let stopped = failed
            .iter()
            .map(|(selection, problem)| {
                format!(
                    "{} in wallet {}: {}",
                    selection.instrument.instrument_id,
                    wallet_name(selection.scope.wallet),
                    problem.detail
                )
            })
            .collect::<Vec<_>>();
        details.push(format!(
            "fills correction stopped for {}; other instruments advanced",
            stopped.join("; ")
        ));
    }
    if !inexpressible.is_empty() {
        let refused = inexpressible
            .iter()
            .map(|(selection, count, problem)| {
                format!(
                    "{} in wallet {}: {count} row(s) the record will never express: {}",
                    selection.instrument.instrument_id,
                    wallet_name(selection.scope.wallet),
                    problem.detail
                )
            })
            .collect::<Vec<_>>();
        details.push(format!(
            "the venue refused fill rows for {}; coverage advanced past them",
            refused.join("; ")
        ));
    }
    if !refused_rows.is_empty() {
        let refused = refused_rows
            .iter()
            .map(|(wallet, kind, problem)| {
                format!(
                    "{kind} row in wallet {}: {}",
                    wallet_name(*wallet),
                    problem.detail
                )
            })
            .collect::<Vec<_>>();
        details.push(format!(
            "the correction refused {} row(s) it could not express; reads of their scope carry them: {}",
            refused_rows.len(),
            refused.join("; ")
        ));
    }
    problem.detail = details.join("; ");
    Some(problem)
}

/// Write again the facts of this source, then the account-level records, the
/// store did not answer for, in the order they arrived. A run of fills goes
/// out together on one connection, each its own statement, so their round
/// trips overlap; every other fact goes out on its own. The queue stays in the
/// source's state, and each fact leaves it only when its own write succeeds or
/// is refused, so a flush that is interrupted loses none. The flush stops at
/// the first fact the store does not answer: that fact and every later one the
/// store did not take keep their place, ahead of any fact queued meanwhile, so
/// an unreachable store holds the source's worker for one connect timeout at
/// most.
pub(super) async fn flush_pending(shared: &SourceShared, publisher: &Publisher) {
    use v1::private_event_payload::Payload;
    loop {
        let run: Vec<PendingFact> = {
            let state = shared.state.lock();
            let fills = state
                .pending
                .iter()
                .take_while(|fact| matches!(fact.payload, Payload::Fill(_)))
                .count();
            state.pending.iter().take(fills.max(1)).cloned().collect()
        };
        let Some(fact) = run.first() else {
            break;
        };
        let answers = if matches!(fact.payload, Payload::Fill(_)) {
            let facts: Vec<_> = run
                .iter()
                .map(|fact| (&fact.scope, &fact.payload))
                .collect();
            record_fills(&publisher.store, &publisher.account, &facts).await
        } else {
            vec![record_fact(
                &publisher.store,
                &publisher.account,
                &fact.scope,
                &fact.payload,
            )
            .await
            .map(|recorded| recorded.new)]
        };
        {
            let mut state = shared.state.lock();
            // The run's facts still queued lead the queue in their order:
            // facts queued meanwhile join its end, and a fact another write
            // settled meanwhile has left it.
            let mut kept = 0;
            let mut removed = false;
            for (fact, answer) in run
                .iter()
                .zip(answers.iter().map(Some).chain(std::iter::repeat(None)))
            {
                let queued = state.queued_at(kept, &fact.payload);
                match answer {
                    // The run was not sent past its first fact.
                    None => kept += usize::from(queued),
                    Some(written @ Err(FactRecordProblem::Unavailable(problem))) => {
                        note_store_answer(&mut state, &fact.identity, written);
                        if queued {
                            state.pending[kept].problem = problem.clone();
                            kept += 1;
                        }
                    }
                    Some(written) => {
                        if let Err(FactRecordProblem::Refused(problem)) = written {
                            tracing::error!(detail = %problem.detail, "the record refuses a venue fact; it is reported and not retried");
                        }
                        if queued {
                            removed |= state.dequeue(kept);
                        }
                        state.settle_refused(
                            &fact.identity,
                            &fact.scope,
                            &fact.payload,
                            written.as_ref().err(),
                        );
                        note_store_answer(&mut state, &fact.identity, written);
                    }
                }
            }
            // The queue's evidence follows the facts the flush wrote before
            // the next round starts; until then it names an older fact, which
            // only makes a restart read more.
            if removed {
                state.refresh_queue_evidence();
            }
            if answers.len() < run.len()
                || answers
                    .iter()
                    .any(|answer| matches!(answer, Err(FactRecordProblem::Unavailable(_))))
            {
                return;
            }
        }
        // An older order update written late must not leave the durable order
        // behind a newer venue state the picture holds: write that state after
        // it. A newer state the store does not answer for is queued itself.
        let newest = match &fact.payload {
            Payload::Order(record) => shared.state.lock().picture.newer_order(record).cloned(),
            _ => None,
        };
        if let Some(newest) = newest {
            let payload = Payload::Order(Box::new(newest));
            let written =
                record_fact(&publisher.store, &publisher.account, &fact.scope, &payload).await;
            if let Err(FactRecordProblem::Refused(problem)) = &written {
                tracing::error!(detail = %problem.detail, "the record refuses a venue fact; it is reported and not retried");
            }
            let mut state = shared.state.lock();
            state.settle(
                &fact.identity,
                &fact.scope,
                &payload,
                written.as_ref().err(),
            );
            note_store_answer(&mut state, &fact.identity, &written);
            if matches!(written, Err(FactRecordProblem::Unavailable(_))) {
                return;
            }
        }
    }
    if let Some(problem) = publisher.flush_account_pending().await {
        shared.state.lock().store_unanswered.get_or_insert(problem);
    }
}

/// Whether the window from `start` to `end` of `candidate` carries the read
/// start of `instrument`'s past-cap evidence to its end. An ordinary answered
/// window carries evidence of either kind. A native-entry-only window answers
/// only evidence whose every fact is a native entry: it cannot certify that
/// the ordinary fills of the window were read.
fn window_carries_evidence(
    instrument: &OverflowInstrument,
    candidate: &CorrectionInstrument,
    start: &v1::Timestamp,
    end: &v1::Timestamp,
    native_entries_only: bool,
) -> bool {
    if native_entries_only && !instrument.native_entries_only {
        return false;
    }
    let from = instrument.earliest.as_ref().and_then(picture::nanos);
    candidate == &instrument.selection
        && matches!(
            (picture::nanos(start), from, picture::nanos(end)),
            (Some(start), Some(from), Some(end)) if start <= from && from < end
        )
}

pub(super) async fn apply_correction(
    shared: &Arc<SourceShared>,
    publisher: &Publisher,
    mut read: AccountProjectionRead,
) -> RoundOutcome {
    let store = &publisher.store;
    let observed_at = match producer_timestamp_now() {
        Ok(time) => time,
        Err(error) => return RoundOutcome::failed(dependency_problem(&error.to_string())),
    };
    for order in &mut read.open_orders {
        if let Err(problem) = attribute_order(order, store.namespaces()) {
            tracing::error!(source = ?shared.source, detail = %problem.detail, "a corrected order has no attributable namespace");
        }
    }
    let corrections = {
        let mut state = shared.state.lock();
        match state.picture.correct(
            &read.snapshots,
            &read.open_orders,
            &read.refused_orders,
            &read.refused_positions,
            &read.absences,
            &observed_at,
        ) {
            Ok(corrections) => corrections,
            Err(detail) => return RoundOutcome::failed(dependency_problem(&detail)),
        }
    };
    for correction in corrections {
        let _ = publisher.sender.send(Broadcast {
            item: v1::PrivateStreamItem {
                item: Some(v1::private_stream_item::Item::Correction(Box::new(
                    correction,
                ))),
            },
            markets: Arc::clone(&shared.markets),
        });
    }
    // A correction notice is bookkeeping. Publish the resulting account fact
    // once per wallet so subscribers receive changed balances and positions
    // too. The correction already applied each field with its own clock, so
    // the combined snapshot is published, not applied again.
    for snapshot in &read.snapshots {
        let Some(scope) = &snapshot.account_scope else {
            return RoundOutcome::failed(dependency_problem("corrected account lacks scope"));
        };
        let Some(current) = shared
            .state
            .lock()
            .picture
            .account(scope.wallet, &observed_at)
        else {
            return RoundOutcome::failed(dependency_problem(
                "corrected account picture is missing",
            ));
        };
        let Some(market_type) = shared.markets.first().copied() else {
            continue;
        };
        publisher.announce(
            shared,
            SourceFact {
                scope: scope.clone(),
                market_type,
                payload: v1::PrivateEventPayload {
                    payload: Some(v1::private_event_payload::Payload::AccountUpdate(
                        v1::PrivateAccountUpdate {
                            snapshot: Some(current.clone()),
                        },
                    )),
                },
                source_timestamp: current.source_update_time.clone(),
                source_sequence: None,
                venue_event_id: None,
                received_at_ms: epoch_ms(),
            },
        );
    }
    if let Err(problem) =
        record_order_read(shared, publisher, &read.open_orders, &read.absences).await
    {
        return RoundOutcome::failed(problem);
    }
    // An instrument whose venue read stopped still records the complete pages
    // it read before; one with an unrecorded fact records nothing after it.
    let stopped: Vec<CorrectionInstrument> = read
        .fills
        .failed
        .iter()
        .map(|(selection, _)| selection.clone())
        .collect();
    let mut failed = read.fills.failed;
    // Instruments whose window started before the venue's fills history. The
    // retained range answered them, so their pre-boundary evidence retires
    // with the reported refusal instead of waiting for a window that can
    // never cover it, and no backoff retries a boundary that does not move.
    let retention = read.fills.retention;
    let retention_answered: Vec<CorrectionInstrument> = retention
        .iter()
        .map(|(selection, _)| selection.clone())
        .collect();
    let mut unrecorded_instruments: Vec<CorrectionInstrument> = Vec::new();
    let mut covered: Vec<(CorrectionInstrument, v1::Timestamp, v1::Timestamp)> = Vec::new();
    // The complete windows with no refusal a later read may still express,
    // and whose every fact the store answered, recorded or refused, and the
    // instruments with a window that is not such. A fact the store refuses is
    // reported where its instrument is read and is never retried, so it does
    // not keep a fact no queue kept unread.
    let mut answered: Vec<(CorrectionInstrument, v1::Timestamp, v1::Timestamp)> = Vec::new();
    // Native-entry-only windows whose every entry the store answered. They
    // answer a native entry's past-cap evidence but record no ordinary fills
    // coverage, so only that evidence may read them as answered.
    let mut native_answered: Vec<(CorrectionInstrument, v1::Timestamp, v1::Timestamp)> = Vec::new();
    let mut unanswered: Vec<CorrectionInstrument> = Vec::new();
    // Per instrument, the rows the venue refused that the record will never
    // express and their reasons, reported on this round's fills problem.
    let mut inexpressible: Vec<(CorrectionInstrument, usize, v1::Problem)> = Vec::new();
    // Where each instrument's read ended: the end of its last window.
    let mut read_ends: Vec<(CorrectionInstrument, v1::Timestamp)> = Vec::new();
    for window in &read.fills.windows {
        let (Some(scope), Some(instrument), Some(start), Some(end)) = (
            &window.account_scope,
            &window.instrument,
            &window.start_time,
            &window.end_time_exclusive,
        ) else {
            return RoundOutcome::failed(dependency_problem(
                "fills correction window lacks bounds",
            ));
        };
        let selection = CorrectionInstrument {
            scope: scope.clone(),
            instrument: instrument.clone(),
        };
        match read_ends
            .iter_mut()
            .find(|(candidate, _)| *candidate == selection)
        {
            Some((_, read_end)) => {
                if picture::nanos(end) > picture::nanos(read_end) {
                    *read_end = end.clone();
                }
            }
            None => read_ends.push((selection.clone(), end.clone())),
        }
        let mut unrecorded = None;
        let mut window_unanswered = false;
        for fill in &window.fills {
            let problem = publisher
                .record_and_publish(
                    shared,
                    correction_fact(
                        scope.clone(),
                        instrument.market_type,
                        v1::private_event_payload::Payload::Fill(Box::new(fill.clone())),
                        fill.transact_time.clone(),
                    ),
                    true,
                )
                .await;
            if let Some(problem) = problem {
                window_unanswered |= matches!(problem, FactRecordProblem::Unavailable(_));
                unrecorded.get_or_insert(problem.into_problem());
            }
        }
        for entry in &window.native_entries {
            let problem = publisher
                .record_and_publish(
                    shared,
                    correction_fact(
                        scope.clone(),
                        instrument.market_type,
                        v1::private_event_payload::Payload::NativeExecutionEntry(Box::new(
                            entry.clone(),
                        )),
                        entry.trade_time.clone().or(entry.sequence_time.clone()),
                    ),
                    true,
                )
                .await;
            if let Some(problem) = problem {
                window_unanswered |= matches!(problem, FactRecordProblem::Unavailable(_));
                unrecorded.get_or_insert(problem.into_problem());
            }
        }
        if window.native_entries_only {
            let window_stopped = window
                .freshness
                .as_ref()
                .is_some_and(|freshness| freshness.gap);
            {
                let mut state = shared.state.lock();
                state.picture.native_entries_only = true;
                state.picture.gap = true;
                // A complete native-entry-only history answers for the entries it
                // returned without recording ordinary fills coverage. An
                // incomplete read or one whose store did not answer, or with a row
                // EXI could not express, holds no answer.
                if !window_stopped && !window_unanswered && window.refused_rows.is_empty() {
                    native_answered.push((selection.clone(), start.clone(), end.clone()));
                } else if !unanswered.contains(&selection) {
                    unanswered.push(selection.clone());
                }
            }
            failed.push((
                selection,
                dependency_problem("native source-entry correction coverage is not established"),
            ));
            // Source rows are retained; their unresolved correction algebra and
            // posting-window coverage cannot certify ordinary account recovery.
            continue;
        }
        // A refused row is a source fact the record does not hold. One a
        // dependency may still resolve, such as an unread catalog, may be
        // expressed on the next read, so its window does not count. One the
        // record will never express, because re-reading the row gives the
        // same refusal, is reported and does not hold the window's coverage.
        let retryable = window
            .refused_rows
            .iter()
            .filter(|refused| refusal_holds_coverage(refused))
            .count();
        let never = window.refused_rows.len() - retryable;
        if window_unanswered || !window.refused_rows.is_empty() {
            if !unanswered.contains(&selection) {
                unanswered.push(selection.clone());
            }
        } else if window.freshness.is_none() {
            answered.push((selection.clone(), start.clone(), end.clone()));
        }
        if retryable > 0 {
            unrecorded.get_or_insert_with(|| {
                dependency_problem(&format!(
                    "the venue returned {retryable} fill rows EXI cannot express yet"
                ))
            });
        }
        if never > 0 {
            let problem = window
                .refused_rows
                .iter()
                .filter(|refused| !refusal_holds_coverage(refused))
                .find_map(|refused| refused.problem.clone())
                .unwrap_or_else(|| {
                    dependency_problem(&format!(
                        "the venue returned {never} fill rows EXI cannot express"
                    ))
                });
            match inexpressible
                .iter_mut()
                .find(|(candidate, _, _)| *candidate == selection)
            {
                Some((_, count, _)) => *count += never,
                None => inexpressible.push((selection.clone(), never, problem)),
            }
        }
        // Coverage never advances past a fact the store did not answer for or
        // a refusal a later read may express.
        if unrecorded_instruments.contains(&selection) {
            continue;
        }
        let problem = match unrecorded {
            Some(problem) => Some(problem),
            None if window.freshness.is_some() => continue,
            None => match store_unanswered(shared) {
                Some(problem) => Some(problem),
                None => store
                    .record_correction(&selection, start, end, &observed_at)
                    .await
                    .err()
                    .map(|error| note_store_error(shared, &error)),
            },
        };
        match problem {
            Some(problem) => {
                if !failed.iter().any(|(candidate, _)| *candidate == selection) {
                    failed.push((selection.clone(), problem));
                }
                unrecorded_instruments.push(selection);
            }
            None => covered.push((selection, start.clone(), end.clone())),
        }
    }
    let mut coverage = Vec::new();
    for (selection, start, end) in covered {
        if failed.iter().any(|(candidate, _)| *candidate == selection) {
            continue;
        }
        let request = v1::GetFillsWindowRequest {
            context: None,
            account_scope: Some(selection.scope.clone()),
            instrument: Some(selection.instrument.clone()),
            start_time: Some(start),
            end_time_exclusive: Some(end),
        };
        let problem = match store_unanswered(shared) {
            Some(problem) => problem,
            None => match store.fills_coverage(&request).await {
                Ok(Some((start, end))) => {
                    coverage.push((selection, start, end));
                    continue;
                }
                Ok(None) => {
                    dependency_problem("a completed correction has no durable coverage record")
                }
                Err(error) => note_store_error(shared, &error),
            },
        };
        failed.push((selection, problem));
    }
    // Only instruments whose every page recorded are reported covered.
    coverage
        .retain(|(selection, _, _)| !failed.iter().any(|(candidate, _)| candidate == selection));
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut scopes: Vec<v1::FillsCorrectionScope> = Vec::new();
    for (selection, start, end) in coverage {
        starts.push(start);
        ends.push(end);
        let scope = v1::FillsCorrectionScope {
            account_scope: Some(selection.scope),
            instrument: Some(selection.instrument),
        };
        if !scopes.contains(&scope) {
            scopes.push(scope);
        }
    }
    // The declared set names every instrument the round's evidence selected,
    // including one whose read failed; the scopes name only those actually
    // covered. A round that read no instrument, such as one whose evidence
    // could not be read, leaves both as they were.
    if read.fills.problem.is_none() {
        let mut declared: Vec<v1::InstrumentIdentity> = Vec::new();
        for selection in read.fills.declared {
            if !declared.contains(&selection.instrument) {
                declared.push(selection.instrument);
            }
        }
        let mut state = shared.state.lock();
        state.picture.correction_instruments = declared;
        state.picture.correction_scopes = scopes;
        state.picture.correction_start = starts.into_iter().max_by_key(picture::nanos);
        state.picture.correction_end = ends.into_iter().min_by_key(picture::nanos);
    }
    // A store that did not answer this round is the round's problem; the
    // facts it did not take wait in the source's pending queue.
    // What this round could not read waits for the next one; a round that
    // read no instrument leaves the pending evidence as it was.
    // Only a round that started after the last fact no queue kept overflowed
    // counts for those facts: coverage read before a fact arrived does not
    // stand for it. Each answered window such a round read that covers the
    // instrument's read start moves that start to the window's end. A
    // native-entry-only window answers the same way for evidence whose every
    // fact is a native entry, although it records no ordinary coverage. The
    // evidence leaves once this round has carried the start to the end of the
    // instrument's read and that read did not stop; a fact with no venue time
    // leaves it once such a read answered every fact. Each move and each
    // removal is written to the file before the round ends, with any evidence
    // an earlier failed write left out.
    let fills_pending = {
        let mut state = shared.state.lock();
        // Facts this round recorded left the queue; the file's queue evidence
        // follows them before the round ends.
        state.refresh_queue_evidence();
        let round_started_ms = state.round_started_ms;
        let mut moved = false;
        let mut cleared = Vec::new();
        state.overflow.instruments.retain_mut(|instrument| {
            let selection = &instrument.selection;
            let Some((_, read_end)) = read_ends
                .iter()
                .find(|(candidate, _)| candidate == selection)
            else {
                return true;
            };
            if instrument.last_ms >= round_started_ms {
                return true;
            }
            let mut carried = false;
            for (candidate, start, end) in &answered {
                if window_carries_evidence(instrument, candidate, start, end, false) {
                    instrument.earliest = Some(end.clone());
                    carried = true;
                }
            }
            for (candidate, start, end) in &native_answered {
                if window_carries_evidence(instrument, candidate, start, end, true) {
                    instrument.earliest = Some(end.clone());
                    carried = true;
                }
            }
            let answered_here = answered
                .iter()
                .any(|(candidate, _, _)| candidate == selection)
                || (instrument.native_entries_only
                    && native_answered
                        .iter()
                        .any(|(candidate, _, _)| candidate == selection));
            let read_through = match &instrument.earliest {
                Some(from) => {
                    carried
                        && matches!(
                            (picture::nanos(from), picture::nanos(read_end)),
                            (Some(from), Some(end)) if from >= end
                        )
                }
                None => answered_here && !unanswered.contains(selection),
            };
            let retired = retention_answered.contains(selection);
            let kept = stopped.contains(selection) || (!read_through && !retired);
            if !kept {
                cleared.push(selection.clone());
            }
            moved |= carried;
            kept
        });
        if moved || !cleared.is_empty() || state.overflow.unwritten.is_some() {
            state.write_overflow(&cleared);
        }
        if state.overflow.instruments.is_empty() {
            state.overflow.unqueued = 0;
        }
        if read.fills.problem.is_none() {
            state.fills_pending = FillsPending {
                instruments: failed
                    .iter()
                    .map(|(selection, _)| selection.clone())
                    .collect(),
                assets: read.unresolved_assets,
            };
        }
        let overflowed: Vec<CorrectionInstrument> = state
            .overflow
            .instruments
            .iter()
            .map(|instrument| instrument.selection.clone())
            .collect();
        for selection in overflowed {
            if !state.fills_pending.instruments.contains(&selection) {
                state.fills_pending.instruments.push(selection);
            }
        }
        !state.fills_pending.is_empty()
    };
    // The rows this round's own reads refused: its open-order rows, and the
    // account rows its snapshots carry. Each stays in the picture and a read
    // of its scope answers it in `refused_rows`; the source's status names
    // them, so a completed repair does not read as having expressed them.
    let reason = |row: &v1::RowRefusal| {
        row.problem
            .clone()
            .unwrap_or_else(|| dependency_problem("the refused row states no reason"))
    };
    let mut refused_rows: Vec<(i32, &'static str, v1::Problem)> = read
        .refused_orders
        .iter()
        .map(|row| (row.wallet, "open-order", reason(&row.refusal)))
        .collect();
    for snapshot in &read.snapshots {
        let Some(wallet) = snapshot.account_scope.as_ref().map(|scope| scope.wallet) else {
            continue;
        };
        refused_rows.extend(
            snapshot
                .refused_rows
                .iter()
                .map(|row| (wallet, "account", reason(row))),
        );
    }
    RoundOutcome {
        problem: store_unanswered(shared),
        coverage_problem: round_problem(
            read.fills.problem.or(read.evidence_problem),
            &retention,
            &failed,
            &inexpressible,
            &refused_rows,
        ),
        fills_pending,
    }
}

/// Record and publish the orders one read returned and the known orders it
/// found absent. A row without its scope fails the read's application.
async fn record_order_read(
    shared: &Arc<SourceShared>,
    publisher: &Publisher,
    open_orders: &[v1::OrderRecord],
    absences: &[v1::OrderAbsent],
) -> Result<(), v1::Problem> {
    for record in open_orders {
        let Some((scope, market_type)) = record.order.as_ref().and_then(|reference| {
            Some((
                reference.account_scope.clone()?,
                reference.instrument.as_ref()?.market_type,
            ))
        }) else {
            return Err(dependency_problem("corrected order lacks scope"));
        };
        publisher
            .record_and_publish(
                shared,
                correction_fact(
                    scope,
                    market_type,
                    v1::private_event_payload::Payload::Order(Box::new(record.clone())),
                    record.source_time.clone(),
                ),
                true,
            )
            .await;
    }
    for absent in absences {
        let Some((scope, market_type)) = absent.order.as_ref().and_then(|selector| {
            Some((
                selector.account_scope.clone()?,
                selector.instrument.as_ref()?.market_type,
            ))
        }) else {
            return Err(dependency_problem("venue absence lacks scope"));
        };
        publisher
            .record_and_publish(
                shared,
                correction_fact(
                    scope,
                    market_type,
                    v1::private_event_payload::Payload::OrderAbsent(absent.clone()),
                    None,
                ),
                true,
            )
            .await;
    }
    Ok(())
}

/// Apply one order-only round's read: its orders, the rows its open-order reads
/// refused, and the absences it found. Balances, positions, position refusals,
/// correction scopes, the last correction time and the gap flag stay as they
/// were, no balance update is published, and the round feeds no fills evidence.
pub(super) async fn apply_order_correction(
    shared: &Arc<SourceShared>,
    publisher: &Publisher,
    mut read: AccountProjectionRead,
) -> Result<(), v1::Problem> {
    let observed_at =
        producer_timestamp_now().map_err(|error| dependency_problem(&error.to_string()))?;
    for order in &mut read.open_orders {
        if let Err(problem) = attribute_order(order, publisher.store.namespaces()) {
            tracing::error!(source = ?shared.source, detail = %problem.detail, "a corrected order has no attributable namespace");
        }
    }
    let corrections = {
        let mut state = shared.state.lock();
        state
            .picture
            .correct_orders(
                &read.open_orders,
                &read.refused_orders,
                &read.absences,
                &observed_at,
            )
            .map_err(|detail| dependency_problem(&detail))?
    };
    for correction in corrections {
        let _ = publisher.sender.send(Broadcast {
            item: v1::PrivateStreamItem {
                item: Some(v1::private_stream_item::Item::Correction(Box::new(
                    correction,
                ))),
            },
            markets: Arc::clone(&shared.markets),
        });
    }
    record_order_read(shared, publisher, &read.open_orders, &read.absences).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue_execution::{FillsCorrection, RefusedOrderRow};

    fn selection(instrument_id: &str) -> CorrectionInstrument {
        CorrectionInstrument {
            scope: v1::ExecutionAccountScope {
                account: Some(v1::AccountIdentity {
                    venue: v1::ExiVenue::Coinbase as i32,
                    account_uid: "round-evidence".into(),
                }),
                wallet: v1::WalletKind::Spot as i32,
            },
            instrument: v1::InstrumentIdentity {
                venue: v1::ExiVenue::Coinbase as i32,
                market_type: v1::MarketType::Spot as i32,
                venue_symbol: "BTC-USD".into(),
                instrument_id: instrument_id.into(),
            },
        }
    }

    fn kraken_selection() -> CorrectionInstrument {
        CorrectionInstrument {
            scope: v1::ExecutionAccountScope {
                account: Some(v1::AccountIdentity {
                    venue: v1::ExiVenue::Kraken as i32,
                    account_uid: "kraken-account".into(),
                }),
                wallet: v1::WalletKind::Futures as i32,
            },
            instrument: v1::InstrumentIdentity {
                venue: v1::ExiVenue::Kraken as i32,
                market_type: v1::MarketType::Futures as i32,
                venue_symbol: "PF_XBTUSD".into(),
                instrument_id: "instrument://kraken/futures/PF_XBTUSD".into(),
            },
        }
    }

    fn time(ms: i64) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceTransaction as i32,
        }
    }

    fn evidence(
        selection: CorrectionInstrument,
        earliest: Option<v1::Timestamp>,
        native_entries_only: bool,
    ) -> OverflowInstrument {
        OverflowInstrument {
            selection,
            last_ms: 1,
            oldest_time: earliest.clone(),
            oldest: "native execution entry entry-1".into(),
            earliest,
            native_entries_only,
            restored: false,
            from_queue: false,
        }
    }

    // Rule: a native-entry-only fills read answers a native entry's past-cap
    // evidence, which is the only evidence it can carry; a fill's evidence
    // waits for a window that proves ordinary fills coverage
    // (implementation/streams.md). Control: the same window carries native
    // evidence and the same native evidence is not carried by a window that
    // ends before its read start.
    #[test]
    fn a_native_entry_only_window_carries_native_evidence_only() {
        let native = selection("instrument://coinbase/spot/BTC-USD");
        let fill = native.clone();
        let (start, end) = (time(1_000), time(2_000));
        let native_evidence = evidence(native.clone(), Some(time(1_500)), true);
        let fill_evidence = evidence(fill.clone(), Some(time(1_500)), false);

        assert!(
            window_carries_evidence(&native_evidence, &native, &start, &end, true),
            "the answered native-entry-only window carries native evidence"
        );
        assert!(
            !window_carries_evidence(&fill_evidence, &fill, &start, &end, true),
            "a native-entry-only window does not certify a fill was read"
        );
        assert!(
            window_carries_evidence(&fill_evidence, &fill, &start, &end, false),
            "an ordinary answered window carries fill evidence"
        );
        assert!(
            !window_carries_evidence(&native_evidence, &native, &time(0), &time(1_200), true),
            "a window that ends before the read start does not carry it"
        );
        assert!(
            !window_carries_evidence(
                &native_evidence,
                &selection("instrument://coinbase/spot/ETH-USD"),
                &start,
                &end,
                true
            ),
            "another instrument's window does not carry it"
        );
    }

    // Rule: only a window that covers where the evidence's read starts carries
    // it. Control: the same evidence is carried by a window that starts before
    // its read start and ends after it.
    #[test]
    fn only_a_window_covering_the_read_start_carries_evidence() {
        let native = selection("instrument://coinbase/spot/BTC-USD");
        assert!(
            window_carries_evidence(
                &evidence(native.clone(), Some(time(1_000)), true),
                &native,
                &time(1_000),
                &time(2_000),
                true
            ),
            "a window that starts at the read start carries it"
        );
        assert!(
            !window_carries_evidence(
                &evidence(native.clone(), Some(time(2_000)), true),
                &native,
                &time(1_000),
                &time(2_000),
                true
            ),
            "the half-open window does not cover its end"
        );
    }

    fn round_shared(root: &std::path::Path) -> Arc<SourceShared> {
        let scopes = vec![v1::PrivateStreamScope {
            wallet: v1::WalletKind::Spot as i32,
            market_type: v1::MarketType::Spot as i32,
        }];
        let file = Arc::new(
            OverflowFile::load(root).expect("an empty directory loads empty overflow evidence"),
        );
        let state = SourceState::new(false, file);
        Arc::new(SourceShared {
            source: PrivateSource {
                label: "test",
                wallet: v1::WalletKind::Spot,
                markets: &[v1::MarketType::Spot],
                rest_scopes: &[],
            },
            scopes,
            markets: vec![v1::MarketType::Spot as i32].into(),
            wallets: vec![v1::WalletKind::Spot],
            state: TrackedMutex::new(state),
            rounds: watch::channel(0).0,
            queued: tokio::sync::Notify::new(),
        })
    }

    fn round_publisher(account: v1::AccountIdentity) -> Publisher {
        let (sender, _) = tokio::sync::broadcast::channel(8);
        Publisher {
            account,
            store: Arc::new(FactStore::from_env(1)),
            sender,
            pending: Arc::new(SyncMutex::new(AccountPending::default())),
            transport_facts: Arc::new(exi_venues::TransportFacts::default()),
        }
    }

    fn native_window(
        selection: &CorrectionInstrument,
        start_ms: i64,
        end_ms: i64,
        stopped: bool,
    ) -> v1::FillsWindowBatch {
        v1::FillsWindowBatch {
            account_scope: Some(selection.scope.clone()),
            instrument: Some(selection.instrument.clone()),
            start_time: Some(time(start_ms)),
            end_time_exclusive: Some(time(end_ms)),
            native_entries_only: true,
            freshness: Some(Box::new(v1::AccountFreshness {
                gap: stopped,
                native_entries_only: true,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn refused_order_row(wallet: i32) -> RefusedOrderRow {
        RefusedOrderRow {
            wallet,
            instrument_id: None,
            refusal: v1::RowRefusal {
                row: r#"{"orderId":31,"type":"TRAILING_STOP"}"#.into(),
                problem: Some(dependency_problem("the venue row cannot be expressed")),
                instrument: None,
            },
        }
    }

    fn empty_order_read() -> AccountProjectionRead {
        AccountProjectionRead {
            snapshots: Vec::new(),
            open_orders: Vec::new(),
            refused_orders: Vec::new(),
            refused_positions: BTreeMap::new(),
            absences: Vec::new(),
            fills: FillsCorrection {
                declared: Vec::new(),
                windows: Vec::new(),
                problem: None,
                failed: Vec::new(),
                retention: Vec::new(),
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        }
    }

    // Rule: an order-only round replaces the refused rows and applies the
    // read's orders and absences, while balances, positions, position refusals,
    // correction scopes, the last correction time and the gap flag stay as they
    // were (implementation/streams.md). Control: the same picture's refused row
    // is gone, so the apply reached the rows it owns.
    #[tokio::test]
    async fn an_order_only_round_touches_only_its_rows_and_orders() {
        let root = std::env::temp_dir().join(format!(
            "exi-round-order-only-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let selection = kraken_selection();
        let account = selection.scope.account.clone().unwrap();
        let publisher = round_publisher(account);
        let shared = round_shared(&root);
        let mut broadcasts = publisher.sender.subscribe();
        let wallet = selection.scope.wallet;
        let balance = v1::BalanceRecord {
            asset: "XBT".into(),
            balance: Some(v1::balance_record::Balance::Futures(v1::FuturesBalance {
                wallet_balance: Some(
                    exi_contract::exact_decimal::parse_venue_decimal(b"1")
                        .expect("a synthetic decimal"),
                ),
                available_balance: Some(
                    exi_contract::exact_decimal::parse_venue_decimal(b"1")
                        .expect("a synthetic decimal"),
                ),
                ..Default::default()
            })),
            freshness: None,
        };
        let position = v1::PositionRecord {
            instrument: Some(selection.instrument.clone()),
            position_side: v1::PositionSide::Long as i32,
            quantity: Some(
                exi_contract::exact_decimal::parse_venue_decimal(b"2")
                    .expect("a synthetic decimal"),
            ),
            ..Default::default()
        };
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(selection.scope.clone()),
            observed_at: Some(producer_time(6_000)),
            source_update_time: Some(time(6_000)),
            balances: vec![balance],
            positions: vec![position],
            permissions: Some(v1::AccountPermissions::default()),
            ..Default::default()
        };
        let scope = v1::FillsCorrectionScope {
            account_scope: Some(selection.scope.clone()),
            instrument: Some(selection.instrument.clone()),
        };
        shared
            .state
            .lock()
            .picture
            .correct(
                &[snapshot.clone()],
                &[],
                &[refused_order_row(wallet)],
                &BTreeMap::from([(
                    wallet,
                    vec![v1::RowRefusal {
                        row: "SIDEWAYS".into(),
                        problem: None,
                        instrument: None,
                    }],
                )]),
                &[],
                &time(6_000),
            )
            .expect("the refused row applies");
        {
            let mut state = shared.state.lock();
            let picture = &mut state.picture;
            picture.gap = false;
            picture.last_corrected_at = Some(time(7_000));
            picture.correction_scopes = vec![scope.clone()];
            picture.correction_instruments = vec![selection.instrument.clone()];
            picture.correction_start = Some(time(5_000));
            picture.correction_end = Some(time(6_000));
        }
        let (
            balances,
            positions,
            corrected_at,
            gap,
            scopes,
            instruments,
            start,
            end,
            refused_positions,
        ) = {
            let state = shared.state.lock();
            let picture = &state.picture;
            (
                picture.accounts.clone(),
                picture
                    .accounts
                    .get(&wallet)
                    .map(|snapshot| snapshot.positions.clone()),
                picture.last_corrected_at.clone(),
                picture.gap,
                picture.correction_scopes.clone(),
                picture.correction_instruments.clone(),
                picture.correction_start.clone(),
                picture.correction_end.clone(),
                picture.refused_positions(wallet).to_vec(),
            )
        };

        apply_order_correction(&shared, &publisher, empty_order_read())
            .await
            .expect("an order-only round applies");
        assert!(
            broadcasts.try_recv().is_err(),
            "an order-only round publishes no account update"
        );

        let state = shared.state.lock();
        let picture = &state.picture;
        assert!(
            picture.refused_orders(wallet, None).is_empty(),
            "an order-only round that refuses nothing clears the wallet's refused rows"
        );
        assert_eq!(
            picture.accounts, balances,
            "balances and positions stay bit-identical"
        );
        assert_eq!(
            picture
                .accounts
                .get(&wallet)
                .map(|snapshot| snapshot.positions.clone()),
            positions,
            "the wallet's positions stay bit-identical"
        );
        assert_eq!(
            picture.last_corrected_at, corrected_at,
            "the last correction time is untouched"
        );
        assert_eq!(picture.gap, gap, "the gap flag is untouched");
        assert_eq!(
            picture.correction_scopes, scopes,
            "correction scopes are untouched"
        );
        assert_eq!(
            picture.correction_instruments, instruments,
            "correction instruments are untouched"
        );
        assert_eq!(
            picture.correction_start, start,
            "the correction start is untouched"
        );
        assert_eq!(
            picture.correction_end, end,
            "the correction end is untouched"
        );
        assert_eq!(
            picture.refused_positions(wallet),
            refused_positions.as_slice(),
            "position refusals are untouched"
        );
        assert_eq!(
            picture.correction_scopes,
            vec![scope],
            "the planted scope stays"
        );
        drop(state);
        let _ = std::fs::remove_dir_all(&root);
    }

    // Rule: a complete native-entry-only correction round clears past-cap
    // evidence whose every fact is a native execution entry from memory and
    // from disk, while leaving mixed/fill evidence and incomplete (stopped)
    // native-only evidence intact without advancing earliest
    // (implementation/streams.md). Module/interface: `apply_correction` over
    // `OverflowFile` on disk. Control: a stopped (`gap: true`) native-only
    // window keeps the entry and its `earliest`, and mixed evidence is not
    // cleared by a complete native-only window.
    #[tokio::test]
    async fn apply_correction_clears_only_complete_native_only_overflow_evidence() {
        let root = std::env::temp_dir().join(format!(
            "exi-round-native-clear-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let native_sel = selection("instrument://coinbase/spot/BTC-USD");
        let mixed_sel = selection("instrument://coinbase/spot/ETH-USD");
        let account = native_sel.scope.account.clone().unwrap();
        let publisher = round_publisher(account);
        let shared = round_shared(&root);

        {
            let mut state = shared.state.lock();
            state.round_started_ms = 5_000;
            state.overflow.instruments = vec![
                evidence(native_sel.clone(), Some(time(1_500)), true),
                OverflowInstrument {
                    oldest: "fill fill-1".into(),
                    ..evidence(mixed_sel.clone(), Some(time(1_500)), false)
                },
            ];
            state.write_overflow(&[]);
        }

        // Stopped native-only read (`gap: true` + `failed`) must neither advance
        // `earliest` nor remove the entry.
        let stopped_read = AccountProjectionRead {
            snapshots: Vec::new(),
            open_orders: Vec::new(),
            refused_orders: Vec::new(),
            refused_positions: BTreeMap::new(),
            absences: Vec::new(),
            fills: FillsCorrection {
                declared: vec![native_sel.clone()],
                windows: vec![native_window(&native_sel, 1_000, 2_000, true)],
                problem: None,
                failed: vec![(
                    native_sel.clone(),
                    dependency_problem("native entry acquisition did not establish bounded source-window exhaustion"),
                )],
                retention: Vec::new(),
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        };
        apply_correction(&shared, &publisher, stopped_read).await;
        {
            let state = shared.state.lock();
            let kept = state
                .overflow
                .instruments
                .iter()
                .find(|candidate| candidate.selection == native_sel)
                .expect("stopped native-only read keeps its entry");
            assert_eq!(kept.earliest, Some(time(1_500)));
        }

        // Complete native-only read (`gap: false`, not in `failed`) clears the
        // native-only entry on disk and leaves the mixed entry untouched.
        let complete_read = AccountProjectionRead {
            snapshots: Vec::new(),
            open_orders: Vec::new(),
            refused_orders: Vec::new(),
            refused_positions: BTreeMap::new(),
            absences: Vec::new(),
            fills: FillsCorrection {
                declared: vec![native_sel.clone(), mixed_sel.clone()],
                windows: vec![
                    native_window(&native_sel, 1_000, 2_000, false),
                    native_window(&mixed_sel, 1_000, 2_000, false),
                ],
                problem: None,
                failed: Vec::new(),
                retention: Vec::new(),
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        };
        apply_correction(&shared, &publisher, complete_read).await;
        {
            let state = shared.state.lock();
            assert!(
                !state
                    .overflow
                    .instruments
                    .iter()
                    .any(|candidate| candidate.selection == native_sel),
                "complete native-only correction removes native-only overflow evidence"
            );
            let mixed = state
                .overflow
                .instruments
                .iter()
                .find(|candidate| candidate.selection == mixed_sel)
                .expect("complete native-only correction retains mixed/fill overflow evidence");
            assert_eq!(mixed.earliest, Some(time(1_500)));
        }
        let reloaded = OverflowFile::load(&root)
            .expect("reloading persisted overflow file succeeds")
            .restore(|_| true);
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded[0].selection, mixed_sel);

        let _ = std::fs::remove_dir_all(&root);
    }

    fn refusal(disposition: v1::RetryDisposition) -> v1::RowRefusal {
        v1::RowRefusal {
            row: "{}".into(),
            instrument: None,
            problem: Some(v1::Problem {
                error_id: 7_333,
                category: v1::ProblemCategory::Contract as i32,
                title: "venue row cannot be expressed in the contract".into(),
                detail: "Missing(execution.orderData)".into(),
                retry_disposition: disposition as i32,
                ..Default::default()
            }),
        }
    }

    // Rule: a refusal a dependency owns may be expressed on a later read, so
    // it holds the instrument's coverage; a contract refusal cannot be, so it
    // does not. Module/interface: `refusal_holds_coverage` over the row's
    // problem. Control: a refusal with no problem is a contract refusal.
    #[test]
    fn only_a_refusal_a_later_read_may_express_holds_coverage() {
        assert!(refusal_holds_coverage(&refusal(
            v1::RetryDisposition::Retryable
        )));
        assert!(!refusal_holds_coverage(&refusal(
            v1::RetryDisposition::Terminal
        )));
        assert!(!refusal_holds_coverage(&v1::RowRefusal {
            row: "{}".into(),
            instrument: None,
            problem: None,
        }));
    }

    // Rule: a window that starts before the venue's fills history answers the
    // retained range only; the pre-boundary fact the queue dropped retires
    // with the typed refusal that names the boundary, even though no window
    // this round read can cover the fact it names
    // (implementation/streams.md). Module/interface: `apply_correction` over
    // `OverflowFile` on disk. Control: the refusal is the round's coverage
    // problem, typed with the instrument and the boundary; the stopped
    // backoff is the store-backed tier's proof.
    #[tokio::test]
    async fn a_retention_refusal_retires_pre_boundary_overflow_evidence() {
        let root = std::env::temp_dir().join(format!(
            "exi-round-retention-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let retired_sel = selection("instrument://coinbase/spot/BTC-USD");
        let account = retired_sel.scope.account.clone().unwrap();
        let publisher = round_publisher(account);
        let shared = round_shared(&root);
        {
            let mut state = shared.state.lock();
            state.round_started_ms = 5_000;
            state.overflow.instruments = vec![OverflowInstrument {
                oldest: "fill fill-1".into(),
                ..evidence(retired_sel.clone(), Some(time(1_000)), false)
            }];
            state.write_overflow(&[]);
        }
        // The venue's fills history starts at 1_500: the window reads the
        // retained range and reports the refusal beside it.
        let read = AccountProjectionRead {
            snapshots: Vec::new(),
            open_orders: Vec::new(),
            refused_orders: Vec::new(),
            refused_positions: BTreeMap::new(),
            absences: Vec::new(),
            fills: FillsCorrection {
                declared: vec![retired_sel.clone()],
                windows: vec![v1::FillsWindowBatch {
                    account_scope: Some(retired_sel.scope.clone()),
                    instrument: Some(retired_sel.instrument.clone()),
                    start_time: Some(time(1_500)),
                    end_time_exclusive: Some(time(2_000)),
                    native_entries_only: false,
                    freshness: None,
                    ..Default::default()
                }],
                problem: None,
                failed: Vec::new(),
                retention: vec![(
                    retired_sel.clone(),
                    exi_venues::venue::language::fills_history_refusal_problem(
                        retired_sel.instrument.clone(),
                        time(1_500),
                        "the venue's fills history starts at the reported boundary",
                    ),
                )],
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        };
        let outcome = apply_correction(&shared, &publisher, read).await;
        {
            let state = shared.state.lock();
            assert!(
                state.overflow.instruments.is_empty(),
                "the pre-boundary evidence retires with the refusal"
            );
        }
        let reported = outcome
            .coverage_problem
            .expect("the refusal is the round's coverage problem");
        assert_eq!(reported.category, v1::ProblemCategory::Capability as i32);
        assert_eq!(
            reported.retry_disposition,
            v1::RetryDisposition::Terminal as i32
        );
        assert_eq!(
            reported.instrument.as_deref(),
            Some(&retired_sel.instrument)
        );
        assert_eq!(
            reported
                .fills_history_refusal
                .as_ref()
                .map(|refusal| refusal.reason),
            Some(v1::HistoricalRefusalReason::OutsideVenueRetention as i32)
        );
        assert!(
            reported.detail.contains("coverage begins there"),
            "the report names the retained range's start: {}",
            reported.detail
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    // Rule: a round reports a fill row the record will never express on its
    // coverage problem, naming the instrument and the row's reason, while the
    // instrument's coverage advances. Module/interface: `round_problem`.
    // Control: a round with neither a stopped instrument nor such a row
    // reports nothing.
    #[test]
    fn a_row_the_record_will_never_express_is_reported_without_stopping_coverage() {
        let selection = kraken_selection();
        assert!(round_problem(None, &[], &[], &[], &[]).is_none());
        let reported = round_problem(
            None,
            &[],
            &[],
            &[(
                selection.clone(),
                2,
                refusal(v1::RetryDisposition::Terminal)
                    .problem
                    .expect("the refusal names its reason"),
            )],
            &[],
        )
        .expect("the refusal is reported");
        assert_eq!(reported.category, v1::ProblemCategory::Contract as i32);
        assert!(
            reported
                .detail
                .contains(&selection.instrument.instrument_id)
                && reported.detail.contains("2 row(s)")
                && reported.detail.contains("Missing(execution.orderData)")
                && reported.detail.contains("coverage advanced past them"),
            "the report names the instrument, its count and reason: {}",
            reported.detail
        );
    }

    // Rule: a correction reports the open-order and account rows it refused on
    // its coverage problem, with each row's wallet and reason, even when no
    // fills read failed (governance Scope). Module/interface: `round_problem`.
    // Control: a round with no refused row reports nothing, and fills and
    // refused rows are named together when both occur.
    #[test]
    fn a_refused_correction_row_is_named_on_the_round_problem() {
        let stop = refusal(v1::RetryDisposition::Terminal)
            .problem
            .expect("the refusal names its reason");
        assert!(round_problem(None, &[], &[], &[], &[]).is_none());
        let reported = round_problem(
            None,
            &[],
            &[],
            &[],
            &[
                (v1::WalletKind::Spot as i32, "open-order", stop.clone()),
                (v1::WalletKind::Futures as i32, "account", stop.clone()),
            ],
        )
        .expect("the refusals are reported");
        assert!(
            reported.detail.contains("2 row(s)")
                && reported
                    .detail
                    .contains("open-order row in wallet WALLET_KIND_SPOT")
                && reported
                    .detail
                    .contains("account row in wallet WALLET_KIND_FUTURES")
                && reported.detail.contains("Missing(execution.orderData)")
                && reported.detail.contains("reads of their scope carry them"),
            "the report names both rows, their wallets and the reason: {}",
            reported.detail
        );
        let fills = v1::Problem {
            detail: "fills correction stopped".into(),
            ..stop.clone()
        };
        let both = round_problem(
            Some(fills),
            &[],
            &[],
            &[],
            &[(v1::WalletKind::Spot as i32, "account", stop)],
        )
        .expect("both the fills and the refused rows are reported");
        assert!(
            both.detail.contains("fills correction stopped")
                && both
                    .detail
                    .contains("account row in wallet WALLET_KIND_SPOT"),
            "a fills problem and a refused row are named together: {}",
            both.detail
        );
    }

    fn producer_time(ms: i64) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }
    }

    fn corrected_snapshot(
        selection: &CorrectionInstrument,
        refused_rows: Vec<v1::RowRefusal>,
    ) -> v1::AccountSnapshot {
        v1::AccountSnapshot {
            account_scope: Some(selection.scope.clone()),
            observed_at: Some(producer_time(1_000)),
            permissions: Some(v1::AccountPermissions::default()),
            refused_rows,
            ..Default::default()
        }
    }

    fn read_with_refused_rows(
        selection: &CorrectionInstrument,
        refused_orders: Vec<v1::RowRefusal>,
        refused_snapshot_rows: Vec<v1::RowRefusal>,
    ) -> AccountProjectionRead {
        AccountProjectionRead {
            snapshots: vec![corrected_snapshot(selection, refused_snapshot_rows)],
            open_orders: Vec::new(),
            refused_orders: refused_orders
                .into_iter()
                .map(|refusal| crate::venue_execution::RefusedOrderRow {
                    wallet: selection.scope.wallet,
                    instrument_id: Some(selection.instrument.instrument_id.clone()),
                    refusal,
                })
                .collect(),
            refused_positions: BTreeMap::new(),
            absences: Vec::new(),
            fills: FillsCorrection {
                declared: Vec::new(),
                windows: Vec::new(),
                problem: None,
                failed: Vec::new(),
                retention: Vec::new(),
            },
            unresolved_assets: BTreeMap::new(),
            evidence_problem: None,
        }
    }

    // Rule: a completed correction whose reads refused rows names them on the
    // source's status while the source stays current, and a later correction
    // that refuses nothing clears that problem. Module/interface:
    // `apply_correction` then `finish_round` over a synthetic read.
    // Control: the same round with no refused rows reports a current source
    // without a problem.
    #[tokio::test]
    async fn a_completed_round_names_the_rows_it_refused_on_its_status() {
        let root = std::env::temp_dir().join(format!(
            "exi-round-refused-status-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let selection = selection("instrument://coinbase/spot/BTC-USD");
        let account = selection.scope.account.clone().unwrap();
        let publisher = round_publisher(account.clone());
        let shared = round_shared(&root);
        {
            let mut state = shared.state.lock();
            state.connected = true;
            state.stream = Some(
                PrivateStreamCoordinator::new(
                    v1::ExiVenue::Coinbase,
                    account,
                    v1::ProducerIdentity {
                        instance_id: "round-refusal".into(),
                    },
                    shared.scopes.clone(),
                )
                .expect("the source's scopes match its account"),
            );
        }

        let refused = read_with_refused_rows(
            &selection,
            vec![refusal(v1::RetryDisposition::Terminal)],
            vec![refusal(v1::RetryDisposition::Terminal)],
        );
        let outcome = apply_correction(&shared, &publisher, refused).await;
        let reported = outcome
            .coverage_problem
            .clone()
            .expect("the refused rows are on the round's coverage problem");
        assert!(
            reported.detail.contains("2 row(s)")
                && reported
                    .detail
                    .contains("open-order row in wallet WALLET_KIND_SPOT")
                && reported
                    .detail
                    .contains("account row in wallet WALLET_KIND_SPOT"),
            "the round names both refused rows: {}",
            reported.detail
        );
        finish_round(&shared, &publisher, outcome);
        {
            let state = shared.state.lock();
            let status = state
                .stream
                .as_ref()
                .expect("the source has a stream")
                .status(2_000)
                .expect("the status carries valid timestamps");
            assert_eq!(
                status.state,
                v1::PrivateStreamState::Current as i32,
                "a refused row does not fail the correction"
            );
            assert!(
                status
                    .problem
                    .as_ref()
                    .is_some_and(|problem| problem.detail == reported.detail),
                "the current source's status names the rows it refused: {:?}",
                status.problem
            );
        }

        let clean = read_with_refused_rows(&selection, Vec::new(), Vec::new());
        let outcome = apply_correction(&shared, &publisher, clean).await;
        assert!(outcome.coverage_problem.is_none());
        finish_round(&shared, &publisher, outcome);
        {
            let state = shared.state.lock();
            let status = state
                .stream
                .as_ref()
                .expect("the source has a stream")
                .status(2_001)
                .expect("the status carries valid timestamps");
            assert_eq!(status.state, v1::PrivateStreamState::Current as i32);
            assert!(
                status.problem.is_none(),
                "a later correction that refuses nothing clears the problem"
            );
        }

        let _ = std::fs::remove_dir_all(&root);
    }
}
