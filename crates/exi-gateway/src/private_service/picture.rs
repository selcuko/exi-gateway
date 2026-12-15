use crate::execution::dependency_problem;
use crate::fact_store::CorrectionInstrument;
use crate::venue_execution::RefusedOrderRow;
use exi_contract::exact_decimal::{
    add_venue_decimals, compare_venue_decimals, format_venue_decimal, is_zero_decimal,
};
use exi_contract::{v1, ValidateContract};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

type OrderKey = (i32, String, String);
type ValueKey = (i32, String);

// The terminal orders one source's picture keeps, oldest forgotten first. A
// retained terminal order holds about 4.5 KiB, so the cap bounds them at about
// 54 MiB however many orders end.
const RETAINED_TERMINAL_ORDERS: usize = 12_288;

#[derive(Default, Clone)]
pub(super) struct AccountPicture {
    pub(super) accounts: BTreeMap<i32, v1::AccountSnapshot>,
    pub(super) orders: BTreeMap<OrderKey, v1::OrderRecord>,
    // The rows the last correction's open-order reads refused; the next
    // correction replaces them.
    refused_orders: Vec<RefusedOrderRow>,
    // Per wallet, the position rows its last correction refused. The wallet's
    // account carries them among its refused rows as well.
    refused_positions: BTreeMap<i32, Vec<v1::RowRefusal>>,
    // The venue message each order state came from, as received, without the
    // identities merged from earlier messages.
    received: BTreeMap<OrderKey, v1::OrderRecord>,
    absent: BTreeMap<OrderKey, v1::Timestamp>,
    revision: u64,
    value_times: BTreeMap<ValueKey, v1::ValueFreshness>,
    touched_values: BTreeSet<ValueKey>,
    touched_orders: BTreeSet<OrderKey>,
    // The orders that ended, oldest first; only `RETAINED_TERMINAL_ORDERS` stay.
    terminal_orders: VecDeque<OrderKey>,
    // A correction is in flight: its venue read may still list an order the
    // picture forgets meanwhile.
    correcting: bool,
    // The orders forgotten while this correction is in flight, which it does
    // not apply.
    forgotten: BTreeSet<OrderKey>,
    pub(super) gap: bool,
    pub(super) native_entries_only: bool,
    pub(super) correction_instruments: Vec<v1::InstrumentIdentity>,
    pub(super) correction_scopes: Vec<v1::FillsCorrectionScope>,
    pub(super) correction_start: Option<v1::Timestamp>,
    pub(super) correction_end: Option<v1::Timestamp>,
    pub(super) last_corrected_at: Option<v1::Timestamp>,
    pub(super) last_venue_time: Option<v1::Timestamp>,
    last_observed_at: Option<v1::Timestamp>,
}

pub(super) fn nanos(time: &v1::Timestamp) -> Option<i128> {
    let factor = match v1::TimeUnit::try_from(time.unit).ok()? {
        v1::TimeUnit::Nanoseconds => 1,
        v1::TimeUnit::Microseconds => 1_000,
        v1::TimeUnit::Milliseconds => 1_000_000,
        v1::TimeUnit::Seconds => 1_000_000_000,
        v1::TimeUnit::Unspecified => return None,
    };
    i128::from(time.epoch_value).checked_mul(factor)
}

pub(super) fn older(incoming: Option<&v1::Timestamp>, current: Option<&v1::Timestamp>) -> bool {
    match (incoming, current) {
        (Some(incoming), Some(current)) if incoming.kind == current.kind => {
            matches!((nanos(incoming), nanos(current)), (Some(left), Some(right)) if left < right)
        }
        _ => false,
    }
}

fn incomparable(incoming: Option<&v1::Timestamp>, current: Option<&v1::Timestamp>) -> bool {
    matches!((incoming, current), (Some(left), Some(right)) if left.kind != right.kind)
}

fn unique_client_id(instrument: &v1::InstrumentIdentity) -> bool {
    exi_venues::venue_registry::placement_identity_semantics(
        v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
        v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
    ) == v1::PlacementIdentitySemantics::UniqueClientId
}

fn order_key(reference: &v1::OrderReference) -> Option<OrderKey> {
    let scope = reference.account_scope.as_ref()?;
    let instrument = reference.instrument.as_ref()?;
    let identity = match (&reference.exchange_order_id, &reference.client_order_id) {
        (Some(id), _) => format!("venue:{id}"),
        (_, Some(id)) if unique_client_id(instrument) => format!("client:{id}"),
        _ => return None,
    };
    Some((scope.wallet, instrument.instrument_id.clone(), identity))
}

impl AccountPicture {
    pub(super) fn begin_correction(&mut self) {
        self.touched_values.clear();
        self.touched_orders.clear();
        self.correcting = true;
        self.forgotten.clear();
    }

    /// The correction in flight ended, applied or not.
    pub(super) fn end_correction(&mut self) {
        self.correcting = false;
        self.forgotten.clear();
    }

    /// Whether the picture holds `record`'s order.
    pub(super) fn holds_order(&self, record: &v1::OrderRecord) -> bool {
        record
            .order
            .as_ref()
            .and_then(order_key)
            .is_some_and(|key| self.orders.contains_key(&key))
    }

    /// The namespace of the picture's row for `record`'s order, when it holds
    /// one. A fact that states only one identity finds the row the picture
    /// keys by the other, so a fact without a client order ID still finds the
    /// namespace the order was recorded under.
    pub(super) fn order_namespace(&self, record: &v1::OrderRecord) -> Option<String> {
        let reference = record.order.as_ref()?;
        let key = order_key(reference)?;
        if let Some((_, held)) = self.orders.get_key_value(&key) {
            return held.namespace.clone();
        }
        if !unique_client_id(reference.instrument.as_ref()?) {
            return None;
        }
        let client_id = reference.client_order_id.as_ref()?;
        self.orders
            .iter()
            .find(|(candidate, held)| {
                candidate.0 == key.0
                    && candidate.1 == key.1
                    && held
                        .order
                        .as_ref()
                        .is_some_and(|held| held.client_order_id.as_ref() == Some(client_id))
            })
            .and_then(|(_, held)| held.namespace.clone())
    }

    /// Whether the picture forgot `record`'s order while the correction in
    /// flight ran, so that correction's own read of it is not applied.
    pub(super) fn forgot_order(&self, record: &v1::OrderRecord) -> bool {
        record
            .order
            .as_ref()
            .and_then(order_key)
            .is_some_and(|key| self.forgotten.contains(&key))
    }

    pub(super) fn freshness(&self, observed_at: &v1::Timestamp) -> v1::AccountFreshness {
        v1::AccountFreshness {
            last_applied_venue_time: self.last_venue_time.clone(),
            last_observed_at: self
                .last_observed_at
                .clone()
                .or_else(|| Some(observed_at.clone())),
            last_corrected_at: self.last_corrected_at.clone(),
            gap: self.gap,
            record_problem: None,
            // Correction bounds are EXI's own read window.
            correction_start_time: self.correction_start.clone().map(producer_kind),
            correction_end_time_exclusive: self.correction_end.clone().map(producer_kind),
            correction_instruments: self.correction_instruments.clone(),
            correction_scopes: self.correction_scopes.clone(),
            fills_account_wide: false,
            native_entries_only: self.native_entries_only,
            values: Vec::new(),
            // This picture holds no account identity: a caller that nests this
            // freshness inside one account's record names the account there.
            account: None,
        }
    }

    pub(super) fn account(
        &self,
        wallet: i32,
        observed_at: &v1::Timestamp,
    ) -> Option<v1::AccountSnapshot> {
        let mut account = self.accounts.get(&wallet)?.clone();
        let base = self.freshness(observed_at);
        account.freshness = Some(base.clone());
        for balance in &mut account.balances {
            let prefix = format!("balance.{}.", balance.asset);
            let mut freshness = base.clone();
            freshness.values = self
                .value_times
                .iter()
                .filter(|((candidate, field), _)| {
                    *candidate == wallet && field.starts_with(&prefix)
                })
                .map(|(_, value)| value.clone())
                .collect();
            balance.freshness = Some(freshness);
        }
        for position in &mut account.positions {
            if let Some(instrument) = &position.instrument {
                let prefix = format!(
                    "position.{}.{}.",
                    instrument.instrument_id, position.position_side
                );
                let mut freshness = base.clone();
                freshness.values = self
                    .value_times
                    .iter()
                    .filter(|((candidate, field), _)| {
                        *candidate == wallet && field.starts_with(&prefix)
                    })
                    .map(|(_, value)| value.clone())
                    .collect();
                position.freshness = Some(freshness);
            }
        }
        Some(account)
    }

    fn is_open(&self, key: &OrderKey, record: &v1::OrderRecord) -> bool {
        record.state == v1::OrderState::Live as i32 && !self.absent.contains_key(key)
    }

    pub(super) fn open_orders(
        &self,
        wallet: Option<i32>,
        instrument: Option<&v1::InstrumentIdentity>,
        namespace: Option<&str>,
    ) -> Vec<v1::OrderRecord> {
        self.orders
            .iter()
            .filter(|(key, record)| {
                self.is_open(key, record)
                    && wallet.is_none_or(|wallet| wallet == key.0)
                    && instrument.is_none_or(|instrument| instrument.instrument_id == key.1)
                    && namespace
                        .is_none_or(|namespace| record.namespace.as_deref() == Some(namespace))
            })
            .map(|(_, record)| record.clone())
            .collect()
    }

    /// An open order whose client order ID starts with `prefix`, whatever
    /// namespace its label names.
    pub(super) fn open_order_under(&self, prefix: &str) -> Option<&v1::OrderReference> {
        self.orders
            .iter()
            .filter(|(key, record)| self.is_open(key, record))
            .filter_map(|(_, record)| record.order.as_ref())
            .find(|order| {
                order
                    .client_order_id
                    .as_deref()
                    .is_some_and(|client_order_id| client_order_id.starts_with(prefix))
            })
    }

    /// The rows the last correction refused that a read of this wallet and
    /// instrument could hold: a row that states an instrument belongs to that
    /// instrument's reads and to a whole-wallet read, and a row that states
    /// none stays charged to every read of the wallet because EXI cannot
    /// attribute it. A refused row names no namespace, so every namespace's
    /// read of a charged instrument carries it.
    pub(super) fn refused_orders(
        &self,
        wallet: i32,
        instrument: Option<&v1::InstrumentIdentity>,
    ) -> Vec<v1::RowRefusal> {
        self.refused_orders
            .iter()
            .filter(|row| {
                row.wallet == wallet
                    && match (instrument, row.charged_instrument_id()) {
                        (Some(instrument), Some(charged)) => instrument.instrument_id == charged,
                        _ => true,
                    }
            })
            .map(|row| row.refusal.clone())
            .collect()
    }

    /// Whether the picture holds an open-order row its last correction refused.
    pub(super) fn holds_refused_orders(&self) -> bool {
        !self.refused_orders.is_empty()
    }

    /// The wallets whose last correction refused an open-order row.
    pub(super) fn refused_order_wallets(&self) -> Vec<v1::WalletKind> {
        let mut wallets = Vec::new();
        for row in &self.refused_orders {
            if let Ok(wallet) = v1::WalletKind::try_from(row.wallet) {
                if !wallets.contains(&wallet) {
                    wallets.push(wallet);
                }
            }
        }
        wallets
    }

    /// The position rows the wallet's last correction refused.
    pub(super) fn refused_positions(&self, wallet: i32) -> &[v1::RowRefusal] {
        self.refused_positions
            .get(&wallet)
            .map_or(&[], Vec::as_slice)
    }

    /// The venue message, as received, behind the picture's state of
    /// `record`'s order when that state is provably newer than `record`:
    /// terminal where `record` is not, or later on the same clock.
    pub(super) fn newer_order(&self, record: &v1::OrderRecord) -> Option<&v1::OrderRecord> {
        let reference = record.order.as_ref()?;
        let key = order_key(reference)?;
        let (key, current) = match self.orders.get_key_value(&key) {
            Some(found) => found,
            None => {
                if !unique_client_id(reference.instrument.as_ref()?) {
                    return None;
                }
                let client_id = reference.client_order_id.as_ref()?;
                self.orders.iter().find(|(candidate, known)| {
                    candidate.0 == key.0
                        && candidate.1 == key.1
                        && known
                            .order
                            .as_ref()
                            .is_some_and(|known| known.client_order_id.as_ref() == Some(client_id))
                })?
            }
        };
        let terminal = v1::OrderState::Terminal as i32;
        let newer = (current.state == terminal && record.state != terminal)
            || older(
                record.source_time.as_ref().or(record.terminal_at.as_ref()),
                current
                    .source_time
                    .as_ref()
                    .or(current.terminal_at.as_ref()),
            );
        if newer {
            self.received.get(key)
        } else {
            None
        }
    }

    fn account_mut(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        observed_at: &v1::Timestamp,
    ) -> &mut v1::AccountSnapshot {
        self.accounts
            .entry(scope.wallet)
            .or_insert_with(|| v1::AccountSnapshot {
                account_scope: Some(scope.clone()),
                observed_at: Some(observed_at.clone()),
                permissions: None,
                totals: None,
                balances: Vec::new(),
                positions: Vec::new(),
                source_update_time: None,
                freshness: None,
                snapshot_time: None,
                refused_rows: Vec::new(),
            })
    }

    pub(super) fn observe(
        &mut self,
        event: &v1::PrivateEventEnvelope,
        observed_at: &v1::Timestamp,
    ) -> Result<(), String> {
        let before = self.revision;
        let scope = event.scope.as_ref().ok_or("private event lacks scope")?;
        let payload = event
            .payload
            .as_ref()
            .and_then(|value| value.payload.as_ref())
            .ok_or("private event lacks payload")?;
        use v1::private_event_payload::Payload;
        match payload {
            Payload::Order(record) => self.observe_order(record),
            Payload::OrderAbsent(absent) => self.observe_absence(absent),
            Payload::BalanceUpdate(update) => {
                let patch = update
                    .patch
                    .as_ref()
                    .ok_or("private balance update lacks its native field patch")?;
                self.apply_balance(scope, &update.asset, patch, observed_at)?;
            }
            Payload::PositionUpdate(update) => {
                if let Some(position) = &update.position {
                    let patch = v1::PrivatePositionPatch {
                        notional_origin: position.notional_origin,
                        instrument: position.instrument.clone(),
                        position_side: position.position_side,
                        quantity: position.quantity.clone(),
                        entry_price: position.entry_price.clone(),
                        unrealized_pnl: position.unrealized_pnl.clone(),
                        margin_mode: position.margin_mode,
                        mark_price: position.mark_price.clone(),
                        notional: position.notional.clone(),
                        leverage: position.leverage,
                        leverage_value: position.leverage_value.clone(),
                        liquidation_price: position.liquidation_price.clone(),
                        update_time: position.update_time.clone(),
                    };
                    self.apply_position(scope, &patch, observed_at)?;
                }
            }
            Payload::PositionPatch(patch) => self.apply_position(scope, patch, observed_at)?,
            Payload::AccountUpdate(update) => {
                if let Some(account) = &update.snapshot {
                    // A private account update carries only the fields the venue supplied.
                    for balance in &account.balances {
                        let mut patch = v1::PrivateBalancePatch {
                            source_time: account
                                .source_update_time
                                .clone()
                                .or_else(|| event.source_timestamp.clone()),
                            ..Default::default()
                        };
                        for (field, value) in balance_values(balance) {
                            if let Some(target) = patch_value_mut(&mut patch, field) {
                                *target = value;
                            }
                        }
                        self.apply_balance(scope, &balance.asset, &patch, observed_at)?;
                    }
                    for position in &account.positions {
                        self.apply_position(
                            scope,
                            &v1::PrivatePositionPatch {
                                notional_origin: position.notional_origin,
                                instrument: position.instrument.clone(),
                                position_side: position.position_side,
                                quantity: position.quantity.clone(),
                                entry_price: position.entry_price.clone(),
                                unrealized_pnl: position.unrealized_pnl.clone(),
                                margin_mode: position.margin_mode,
                                mark_price: position.mark_price.clone(),
                                notional: position.notional.clone(),
                                leverage: position.leverage,
                                leverage_value: position.leverage_value.clone(),
                                liquidation_price: position.liquidation_price.clone(),
                                update_time: position.update_time.clone(),
                            },
                            observed_at,
                        )?;
                    }
                    let target = self.account_mut(scope, observed_at);
                    if account.permissions.is_some() {
                        target.permissions = account.permissions.clone();
                    }
                    if account.totals.is_some() {
                        target.totals = account.totals.clone();
                    }
                }
            }
            Payload::NativeExecutionEntry(entry) => {
                if entry.instrument.as_ref().is_some_and(|instrument| {
                    exi_contract::native_execution_entries_only(
                        v1::ExiVenue::try_from(instrument.venue).unwrap_or_default(),
                        v1::MarketType::try_from(instrument.market_type).unwrap_or_default(),
                    )
                }) {
                    self.native_entries_only = true;
                }
            }
            // Historical/conditional facts do not assert current balances,
            // ordinary open orders or positions. Their venue slices own recording.
            Payload::ConditionalOrder(_)
            | Payload::LedgerEntry(_)
            | Payload::PositionHistory(_) => {}
            Payload::Fill(_) | Payload::TransferUpdate(_) => {}
        }
        if self.revision != before {
            let account_time = match payload {
                Payload::BalanceUpdate(update) => update
                    .patch
                    .as_ref()
                    .and_then(|patch| patch.source_time.as_ref()),
                Payload::AccountUpdate(update) => update
                    .snapshot
                    .as_ref()
                    .and_then(|snapshot| snapshot.source_update_time.as_ref()),
                _ => None,
            };
            // The account's update time is a venue transaction time. A
            // balance event stamped with its event time keeps that time on its
            // own values only.
            if let Some(time) =
                account_time.filter(|time| time.kind == v1::TimestampKind::SourceTransaction as i32)
            {
                let account = self.account_mut(scope, observed_at);
                if account.source_update_time.as_ref().is_none_or(|current| {
                    current.kind == time.kind && !older(Some(time), Some(current))
                }) {
                    account.source_update_time = Some(time.clone());
                }
            }
            self.last_observed_at = Some(observed_at.clone());
            if let Some(time) = &event.source_timestamp {
                if self.last_venue_time.as_ref().is_none_or(|current| {
                    current.kind == time.kind && !older(Some(time), Some(current))
                }) {
                    self.last_venue_time = Some(time.clone());
                }
            }
        }
        Ok(())
    }

    pub(super) fn observe_order(&mut self, record: &v1::OrderRecord) {
        self.apply_order(record, false);
    }

    fn apply_order(&mut self, record: &v1::OrderRecord, from_correction: bool) {
        let Some(reference) = record.order.as_ref() else {
            return;
        };
        let Some(mut key) = order_key(reference) else {
            return;
        };
        let mut prior_key = key.clone();
        let client_unique = reference.instrument.as_ref().is_some_and(unique_client_id);
        if client_unique && !self.orders.contains_key(&key) {
            if let Some(client_id) = &reference.client_order_id {
                let provisional = (key.0, key.1.clone(), format!("client:{client_id}"));
                if reference.exchange_order_id.is_some() {
                    if self.orders.contains_key(&provisional) {
                        prior_key = provisional;
                    }
                } else {
                    let mut matches = self.orders.iter().filter(|(candidate, current)| {
                        candidate.0 == key.0
                            && candidate.1 == key.1
                            && current.order.as_ref().is_some_and(|current| {
                                current.client_order_id.as_ref() == Some(client_id)
                            })
                    });
                    if let Some((known, _)) = matches.next() {
                        if matches.next().is_some() {
                            self.gap = true;
                            return;
                        }
                        prior_key = known.clone();
                        key = known.clone();
                    }
                }
            }
        }
        if from_correction
            && (self.touched_orders.contains(&prior_key) || self.forgotten.contains(&prior_key))
        {
            return;
        }
        let current = self.orders.get(&prior_key);
        let was_terminal =
            current.is_some_and(|current| current.state == v1::OrderState::Terminal as i32);
        if let Some(current) = current {
            if current.state == v1::OrderState::Terminal as i32
                && record.state != v1::OrderState::Terminal as i32
            {
                return;
            }
            if !(current.state == v1::OrderState::Live as i32
                && record.state == v1::OrderState::Terminal as i32)
                && older(
                    record.source_time.as_ref().or(record.terminal_at.as_ref()),
                    current
                        .source_time
                        .as_ref()
                        .or(current.terminal_at.as_ref()),
                )
            {
                return;
            }
            if !from_correction
                && incomparable(
                    record.source_time.as_ref().or(record.terminal_at.as_ref()),
                    current
                        .source_time
                        .as_ref()
                        .or(current.terminal_at.as_ref()),
                )
                && !(current.state == v1::OrderState::Live as i32
                    && record.state == v1::OrderState::Terminal as i32)
            {
                self.gap = true;
                return;
            }
        }
        let mut applied = record.clone();
        if let Some(known) = current.and_then(|current| current.order.as_ref()) {
            if let Some(reference) = &mut applied.order {
                if reference.exchange_order_id.is_none() {
                    reference.exchange_order_id = known.exchange_order_id.clone();
                }
                if reference.client_order_id.is_none() {
                    reference.client_order_id = known.client_order_id.clone();
                }
            }
        }
        // The fact keeps the namespace it was recorded with. A fact that
        // states no client ID keeps the namespace the picture already holds
        // for the order instead of moving a known order to the foreign
        // namespace.
        let states_client_id = record
            .order
            .as_ref()
            .and_then(|reference| reference.client_order_id.as_deref())
            .is_some_and(|client_id| !client_id.is_empty());
        if !states_client_id {
            if let Some(held) = current.and_then(|current| current.namespace.clone()) {
                applied.namespace = Some(held);
            }
        }
        if let Some(client_id) = reference.client_order_id.as_ref().filter(|_| client_unique) {
            let provisional = (key.0, key.1.clone(), format!("client:{client_id}"));
            if provisional != key {
                self.orders.remove(&provisional);
                self.received.remove(&provisional);
                self.absent.remove(&provisional);
            }
        }
        self.absent.remove(&key);
        self.touched_orders.insert(key.clone());
        self.received.insert(key.clone(), record.clone());
        let ended =
            applied.state == v1::OrderState::Terminal as i32 && (!was_terminal || prior_key != key);
        if ended {
            self.terminal_orders.push_back(key.clone());
        }
        self.orders.insert(key, applied);
        self.revision = self.revision.wrapping_add(1);
        self.evict_terminal_orders();
    }

    /// Forget the oldest terminal orders past `RETAINED_TERMINAL_ORDERS`. A live
    /// order is never forgotten. A forgotten order's record keeps its terminal
    /// row: the store refuses a later live update of a terminal order.
    fn evict_terminal_orders(&mut self) {
        while self.terminal_orders.len() > RETAINED_TERMINAL_ORDERS {
            let Some(key) = self.terminal_orders.pop_front() else {
                return;
            };
            if self
                .orders
                .get(&key)
                .is_some_and(|record| record.state == v1::OrderState::Terminal as i32)
            {
                self.orders.remove(&key);
                self.received.remove(&key);
                self.absent.remove(&key);
                self.touched_orders.remove(&key);
                if self.correcting {
                    self.forgotten.insert(key);
                }
            }
        }
    }

    pub(super) fn observe_absence(&mut self, absent: &v1::OrderAbsent) {
        let (Some(selector), Some(observed_at)) = (&absent.order, &absent.observed_at) else {
            return;
        };
        let Some(scope) = &selector.account_scope else {
            return;
        };
        let Some(instrument) = &selector.instrument else {
            return;
        };
        if matches!(
            selector.order_id,
            Some(v1::order_selector::OrderId::ClientOrderId(_))
        ) && !unique_client_id(instrument)
        {
            return;
        }
        for (key, record) in &self.orders {
            let Some(reference) = &record.order else {
                continue;
            };
            let matched = match &selector.order_id {
                Some(v1::order_selector::OrderId::ClientOrderId(id)) => {
                    reference.client_order_id.as_ref() == Some(id)
                }
                Some(v1::order_selector::OrderId::ExchangeOrderId(id)) => {
                    reference.exchange_order_id.as_ref() == Some(id)
                }
                None => false,
            };
            if key.0 == scope.wallet && key.1 == instrument.instrument_id && matched {
                if older(Some(observed_at), self.absent.get(key)) {
                    continue;
                }
                self.absent.insert(key.clone(), observed_at.clone());
                self.revision = self.revision.wrapping_add(1);
                self.touched_orders.insert(key.clone());
            }
        }
    }

    fn stamp(
        &mut self,
        key: ValueKey,
        source_time: Option<&v1::Timestamp>,
        observed_at: &v1::Timestamp,
    ) {
        let corrected = self
            .value_times
            .get(&key)
            .and_then(|value| value.last_corrected_at.clone());
        self.value_times.insert(
            key.clone(),
            v1::ValueFreshness {
                field: key.1.clone(),
                last_applied_venue_time: source_time.cloned(),
                last_observed_at: Some(observed_at.clone()),
                last_corrected_at: corrected,
            },
        );
        self.touched_values.insert(key);
        self.revision = self.revision.wrapping_add(1);
    }

    fn apply_balance(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        asset: &str,
        patch: &v1::PrivateBalancePatch,
        observed_at: &v1::Timestamp,
    ) -> Result<(), String> {
        let existing = self.accounts.get(&scope.wallet).and_then(|account| {
            account
                .balances
                .iter()
                .find(|balance| balance.asset == asset)
        });
        let mut record = match existing {
            Some(record) => record.clone(),
            None => empty_balance(scope.wallet, asset)?,
        };
        let mut changed = Vec::new();
        for (field, value) in balance_patch_values(patch) {
            let Some(value) = value else {
                continue;
            };
            let key = (scope.wallet, format!("balance.{asset}.{field}"));
            let current_time = self
                .value_times
                .get(&key)
                .and_then(|value| value.last_applied_venue_time.as_ref());
            if older(patch.source_time.as_ref(), current_time) {
                continue;
            }
            if incomparable(patch.source_time.as_ref(), current_time) {
                self.gap = true;
                continue;
            }
            if patch.values_are_deltas
                && matches!((patch.source_time.as_ref(), current_time), (Some(a), Some(b)) if a.kind == b.kind && nanos(a) == nanos(b))
            {
                // A repeated delivery and a distinct delta at one venue time
                // cannot be distinguished here. Keep the value and correct it.
                self.gap = true;
                continue;
            }
            let target = balance_value_mut(&mut record, field)
                .ok_or_else(|| format!("balance field {field} does not belong to this wallet"))?;
            *target = Some(if patch.values_are_deltas {
                let previous = target
                    .as_ref()
                    .ok_or_else(|| format!("no baseline for balance delta {field}"))?;
                add_venue_decimals(previous, value).map_err(|error| error.to_string())?
            } else {
                value.clone()
            });
            changed.push(key);
        }
        let account = self.account_mut(scope, observed_at);
        if let Some(current) = account
            .balances
            .iter_mut()
            .find(|value| value.asset == asset)
        {
            *current = record;
        } else {
            account.balances.push(record);
        }
        for key in changed {
            self.stamp(key, patch.source_time.as_ref(), observed_at);
        }
        Ok(())
    }

    fn apply_position(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        patch: &v1::PrivatePositionPatch,
        observed_at: &v1::Timestamp,
    ) -> Result<(), String> {
        let instrument = patch
            .instrument
            .as_ref()
            .ok_or("position patch lacks instrument")?;
        let existing = self.accounts.get(&scope.wallet).and_then(|account| {
            account.positions.iter().find(|position| {
                position.instrument.as_ref() == Some(instrument)
                    && position.position_side == patch.position_side
            })
        });
        let mut position = existing.cloned().unwrap_or_else(|| v1::PositionRecord {
            notional_origin: None,
            instrument: Some(instrument.clone()),
            position_side: patch.position_side,
            quantity: None,
            entry_price: None,
            mark_price: None,
            notional: None,
            unrealized_pnl: None,
            leverage: None,
            leverage_value: None,
            liquidation_price: None,
            margin_mode: None,
            update_time: patch.update_time.clone(),
            freshness: None,
        });
        let prefix = format!(
            "position.{}.{}.",
            instrument.instrument_id, patch.position_side
        );
        let mut changed = Vec::new();
        for (field, value) in [
            ("quantity", &patch.quantity),
            ("entry_price", &patch.entry_price),
            ("mark_price", &patch.mark_price),
            ("notional", &patch.notional),
            ("unrealized_pnl", &patch.unrealized_pnl),
            ("leverage_value", &patch.leverage_value),
            ("liquidation_price", &patch.liquidation_price),
        ] {
            let Some(value) = value else {
                continue;
            };
            let key = (scope.wallet, format!("{prefix}{field}"));
            let current_time = self
                .value_times
                .get(&key)
                .and_then(|value| value.last_applied_venue_time.as_ref());
            if older(patch.update_time.as_ref(), current_time) {
                continue;
            }
            if incomparable(patch.update_time.as_ref(), current_time) {
                self.gap = true;
                continue;
            }
            *position_value_mut(&mut position, field).ok_or("unknown position field")? =
                Some(value.clone());
            if field == "notional" {
                position.notional_origin = patch.notional_origin;
            }
            if field == "leverage_value" {
                position.leverage = patch.leverage;
            }
            changed.push(key);
        }
        for (field, value) in [
            ("margin_mode", patch.margin_mode.map(i64::from)),
            ("leverage", patch.leverage.map(i64::from)),
        ] {
            let key = (scope.wallet, format!("{prefix}{field}"));
            let current_time = self
                .value_times
                .get(&key)
                .and_then(|value| value.last_applied_venue_time.as_ref());
            if older(patch.update_time.as_ref(), current_time) {
                continue;
            }
            if incomparable(patch.update_time.as_ref(), current_time) {
                self.gap = true;
                continue;
            }
            if value.is_some() {
                if field == "margin_mode" {
                    position.margin_mode = patch.margin_mode;
                } else {
                    position.leverage = patch.leverage;
                }
                changed.push(key);
            }
        }
        if changed.is_empty() {
            return Ok(());
        }
        position.update_time = patch.update_time.clone();
        let account = self.account_mut(scope, observed_at);
        if let Some(current) = account.positions.iter_mut().find(|value| {
            value.instrument.as_ref() == Some(instrument)
                && value.position_side == patch.position_side
        }) {
            *current = position;
        } else {
            account.positions.push(position);
        }
        for key in changed {
            self.stamp(key, patch.update_time.as_ref(), observed_at);
        }
        Ok(())
    }
}

fn empty_balance(wallet: i32, asset: &str) -> Result<v1::BalanceRecord, String> {
    use v1::balance_record::Balance;
    let balance = match v1::WalletKind::try_from(wallet) {
        Ok(v1::WalletKind::Spot) => Balance::Spot(v1::SpotBalance::default()),
        Ok(v1::WalletKind::CrossMargin) => Balance::CrossMargin(v1::CrossMarginBalance::default()),
        Ok(v1::WalletKind::Unified) => Balance::Unified(v1::UnifiedBalance::default()),
        Ok(v1::WalletKind::Funding) => Balance::Funding(v1::FundingBalance::default()),
        Ok(v1::WalletKind::Futures) => Balance::Futures(v1::FuturesBalance::default()),
        _ => return Err("balance shape is unavailable before an account snapshot".to_owned()),
    };
    Ok(v1::BalanceRecord {
        asset: asset.to_owned(),
        balance: Some(balance),
        freshness: None,
    })
}

fn balance_patch_values(
    patch: &v1::PrivateBalancePatch,
) -> [(&'static str, Option<&v1::ExactDecimal>); 13] {
    [
        ("free", patch.free.as_ref()),
        ("locked", patch.locked.as_ref()),
        ("total_balance", patch.total_balance.as_ref()),
        ("wallet_balance", patch.wallet_balance.as_ref()),
        ("available_balance", patch.available_balance.as_ref()),
        ("equity", patch.equity.as_ref()),
        ("margin_balance", patch.margin_balance.as_ref()),
        ("unrealized_profit", patch.unrealized_profit.as_ref()),
        ("borrowed", patch.borrowed.as_ref()),
        ("interest", patch.interest.as_ref()),
        ("net_asset", patch.net_asset.as_ref()),
        ("frozen_balance", patch.frozen_balance.as_ref()),
        ("spot_borrow", patch.spot_borrow.as_ref()),
    ]
}

fn balance_value_mut<'a>(
    record: &'a mut v1::BalanceRecord,
    field: &str,
) -> Option<&'a mut Option<v1::ExactDecimal>> {
    use v1::balance_record::Balance;
    match (record.balance.as_mut()?, field) {
        (Balance::Spot(value), "free") => Some(&mut value.free),
        (Balance::Spot(value), "locked") => Some(&mut value.locked),
        (Balance::Spot(value), "total_balance") => Some(&mut value.total_balance),
        (Balance::CrossMargin(value), "free") => Some(&mut value.free),
        (Balance::CrossMargin(value), "locked") => Some(&mut value.locked),
        (Balance::CrossMargin(value), "borrowed") => Some(&mut value.borrowed),
        (Balance::CrossMargin(value), "interest") => Some(&mut value.interest),
        (Balance::CrossMargin(value), "net_asset") => Some(&mut value.net_asset),
        (Balance::Unified(value), "wallet_balance") => Some(&mut value.wallet_balance),
        (Balance::Unified(value), "equity") => Some(&mut value.equity),
        (Balance::Unified(value), "available_balance") => Some(&mut value.available_balance),
        (Balance::Unified(value), "borrowed") => Some(&mut value.borrowed),
        (Balance::Unified(value), "unrealized_profit") => Some(&mut value.unrealized_profit),
        (Balance::Unified(value), "locked") => Some(&mut value.locked),
        (Balance::Unified(value), "interest") => Some(&mut value.interest),
        (Balance::Unified(value), "net_asset") => Some(&mut value.net_asset),
        (Balance::Unified(value), "spot_borrow") => Some(&mut value.spot_borrow),
        (Balance::Futures(value), "wallet_balance") => Some(&mut value.wallet_balance),
        (Balance::Futures(value), "available_balance") => Some(&mut value.available_balance),
        (Balance::Futures(value), "margin_balance") => Some(&mut value.margin_balance),
        (Balance::Futures(value), "unrealized_profit") => Some(&mut value.unrealized_profit),
        (Balance::Funding(value), "available_balance") => Some(&mut value.available_balance),
        (Balance::Funding(value), "frozen_balance") => Some(&mut value.frozen_balance),
        _ => None,
    }
}

fn position_value_mut<'a>(
    position: &'a mut v1::PositionRecord,
    field: &str,
) -> Option<&'a mut Option<v1::ExactDecimal>> {
    match field {
        "quantity" => Some(&mut position.quantity),
        "entry_price" => Some(&mut position.entry_price),
        "mark_price" => Some(&mut position.mark_price),
        "notional" => Some(&mut position.notional),
        "unrealized_pnl" => Some(&mut position.unrealized_pnl),
        "leverage_value" => Some(&mut position.leverage_value),
        "liquidation_price" => Some(&mut position.liquidation_price),
        _ => None,
    }
}

impl AccountPicture {
    pub(super) fn new() -> Self {
        Self {
            gap: true,
            ..Self::default()
        }
    }

    /// Apply one order-only correction's read: its orders, its absences, and
    /// the refused rows its open-order reads state. Balances, positions,
    /// position refusals, correction scopes, the last correction time and the
    /// gap flag are not part of this update.
    pub(super) fn correct_orders(
        &mut self,
        orders: &[v1::OrderRecord],
        refused_orders: &[RefusedOrderRow],
        absences: &[v1::OrderAbsent],
        observed_at: &v1::Timestamp,
    ) -> Result<Vec<v1::AccountCorrection>, String> {
        // Publish the complete application only after every field validates.
        let mut candidate = self.clone();
        let corrections = candidate.apply_order_read(orders, absences, observed_at)?;
        candidate.refused_orders = refused_orders.to_vec();
        *self = candidate;
        Ok(corrections)
    }

    /// Apply one correction's complete read: its snapshots, orders, refused
    /// rows, absences and observation time. The parts stay separate so one
    /// malformed part refuses the whole application before anything applies.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn correct(
        &mut self,
        snapshots: &[v1::AccountSnapshot],
        orders: &[v1::OrderRecord],
        refused_orders: &[RefusedOrderRow],
        refused_positions: &BTreeMap<i32, Vec<v1::RowRefusal>>,
        absences: &[v1::OrderAbsent],
        observed_at: &v1::Timestamp,
    ) -> Result<Vec<v1::AccountCorrection>, String> {
        // Publish the complete application only after every field validates.
        let mut candidate = self.clone();
        let corrections = candidate.correct_inner(snapshots, orders, absences, observed_at)?;
        candidate.refused_orders = refused_orders.to_vec();
        for wallet in snapshots
            .iter()
            .filter_map(|snapshot| snapshot.account_scope.as_ref())
            .map(|scope| scope.wallet)
        {
            candidate.refused_positions.insert(
                wallet,
                refused_positions.get(&wallet).cloned().unwrap_or_default(),
            );
        }
        *self = candidate;
        Ok(corrections)
    }

    fn correct_inner(
        &mut self,
        snapshots: &[v1::AccountSnapshot],
        orders: &[v1::OrderRecord],
        absences: &[v1::OrderAbsent],
        observed_at: &v1::Timestamp,
    ) -> Result<Vec<v1::AccountCorrection>, String> {
        let mut corrections = Vec::new();
        for snapshot in snapshots {
            snapshot
                .validate_contract()
                .map_err(|error| error.to_string())?;
            let scope = snapshot
                .account_scope
                .as_ref()
                .ok_or("snapshot lacks scope")?;
            let snapshot_time = snapshot
                .snapshot_time
                .as_ref()
                .or(snapshot.observed_at.as_ref())
                .ok_or("snapshot lacks time")?;
            let mut replacement = snapshot.clone();
            let prior = self.accounts.get(&scope.wallet).cloned();
            for balance in &mut replacement.balances {
                let old = prior
                    .as_ref()
                    .and_then(|prior| prior.balances.iter().find(|old| old.asset == balance.asset));
                let prefix = format!("balance.{}.", balance.asset);
                for (field, incoming) in balance_values(balance) {
                    let key = (scope.wallet, format!("{prefix}{field}"));
                    let previous = old.and_then(|old| {
                        balance_values(old)
                            .into_iter()
                            .find(|(candidate, _)| *candidate == field)
                            .and_then(|(_, value)| value)
                    });
                    let prior_time = self.value_times.get(&key);
                    if self.touched_values.contains(&key)
                        || older(
                            snapshot.source_update_time.as_ref(),
                            prior_time.and_then(|value| value.last_applied_venue_time.as_ref()),
                        )
                    {
                        if let Some(target) = balance_value_mut(balance, field) {
                            *target = previous;
                        }
                        continue;
                    }
                    append_correction(
                        &mut corrections,
                        scope,
                        &key.1,
                        previous.as_ref(),
                        incoming.as_ref(),
                        (prior_time, snapshot_time, observed_at),
                    )?;
                    self.value_times
                        .insert(key.clone(), snapshot_freshness(key.1.clone(), snapshot));
                }
            }
            if let Some(prior) = &prior {
                for balance in &prior.balances {
                    if replacement
                        .balances
                        .iter()
                        .any(|current| current.asset == balance.asset)
                    {
                        continue;
                    }
                    let prefix = format!("balance.{}.", balance.asset);
                    if self.touched_values.iter().any(|(wallet, field)| {
                        *wallet == scope.wallet && field.starts_with(&prefix)
                    }) {
                        replacement.balances.push(balance.clone());
                    } else {
                        for (field, previous) in balance_values(balance) {
                            let key = (scope.wallet, format!("{prefix}{field}"));
                            append_correction(
                                &mut corrections,
                                scope,
                                &key.1,
                                previous.as_ref(),
                                None,
                                (self.value_times.get(&key), snapshot_time, observed_at),
                            )?;
                            self.value_times.remove(&key);
                        }
                    }
                }
            }
            for position in &mut replacement.positions {
                let instrument = position
                    .instrument
                    .as_ref()
                    .ok_or("position lacks instrument")?
                    .clone();
                let side = position.position_side;
                let old = prior.as_ref().and_then(|prior| {
                    prior.positions.iter().find(|old| {
                        old.instrument.as_ref() == Some(&instrument) && old.position_side == side
                    })
                });
                let prefix = format!("position.{}.{side}.", instrument.instrument_id);
                for field in [
                    "quantity",
                    "entry_price",
                    "mark_price",
                    "notional",
                    "unrealized_pnl",
                    "leverage_value",
                    "liquidation_price",
                ] {
                    let key = (scope.wallet, format!("{prefix}{field}"));
                    let previous = old.and_then(|old| position_value(old, field)).cloned();
                    let incoming = position_value(position, field).cloned();
                    let prior_time = self.value_times.get(&key);
                    if self.touched_values.contains(&key)
                        || older(
                            position.update_time.as_ref(),
                            prior_time.and_then(|value| value.last_applied_venue_time.as_ref()),
                        )
                    {
                        *position_value_mut(position, field).ok_or("unknown position field")? =
                            previous;
                        // The kept value keeps its own origin.
                        if field == "notional" {
                            position.notional_origin = old.and_then(|old| old.notional_origin);
                        }
                        continue;
                    }
                    append_correction(
                        &mut corrections,
                        scope,
                        &key.1,
                        previous.as_ref(),
                        incoming.as_ref(),
                        (prior_time, snapshot_time, observed_at),
                    )?;
                    let mut freshness = snapshot_freshness(key.1.clone(), snapshot);
                    freshness.last_applied_venue_time = position.update_time.clone();
                    self.value_times.insert(key, freshness);
                }
                for field in ["margin_mode", "leverage"] {
                    let key = (scope.wallet, format!("{prefix}{field}"));
                    if self.touched_values.contains(&key)
                        || older(
                            position.update_time.as_ref(),
                            self.value_times
                                .get(&key)
                                .and_then(|value| value.last_applied_venue_time.as_ref()),
                        )
                    {
                        if let Some(old) = old {
                            if field == "margin_mode" {
                                position.margin_mode = old.margin_mode;
                            } else {
                                position.leverage = old.leverage;
                            }
                        }
                    } else {
                        let previous = old.and_then(|position| position_setting(position, field));
                        let current = position_setting(position, field);
                        append_text_correction(
                            &mut corrections,
                            scope,
                            &key.1,
                            previous.as_deref(),
                            current.as_deref(),
                            (self.value_times.get(&key), snapshot_time, observed_at),
                        );
                        let mut freshness = snapshot_freshness(key.1.clone(), snapshot);
                        freshness.last_applied_venue_time = position.update_time.clone();
                        self.value_times.insert(key, freshness);
                    }
                }
            }
            if let Some(prior) = &prior {
                for position in &prior.positions {
                    if replacement.positions.iter().any(|current| {
                        current.instrument == position.instrument
                            && current.position_side == position.position_side
                    }) {
                        continue;
                    }
                    let instrument = position
                        .instrument
                        .as_ref()
                        .ok_or("prior position lacks instrument")?;
                    let prefix = format!(
                        "position.{}.{}.",
                        instrument.instrument_id, position.position_side
                    );
                    if self.touched_values.iter().any(|(wallet, field)| {
                        *wallet == scope.wallet && field.starts_with(&prefix)
                    }) {
                        replacement.positions.push(position.clone());
                    } else {
                        for field in [
                            "quantity",
                            "entry_price",
                            "mark_price",
                            "notional",
                            "unrealized_pnl",
                            "leverage_value",
                            "liquidation_price",
                        ] {
                            let key = (scope.wallet, format!("{prefix}{field}"));
                            append_correction(
                                &mut corrections,
                                scope,
                                &key.1,
                                position_value(position, field),
                                None,
                                (self.value_times.get(&key), snapshot_time, observed_at),
                            )?;
                            self.value_times.remove(&key);
                        }
                        for field in ["margin_mode", "leverage"] {
                            let key = (scope.wallet, format!("{prefix}{field}"));
                            let previous = position_setting(position, field);
                            append_text_correction(
                                &mut corrections,
                                scope,
                                &key.1,
                                previous.as_deref(),
                                None,
                                (self.value_times.get(&key), snapshot_time, observed_at),
                            );
                            self.value_times.remove(&key);
                        }
                    }
                }
            }
            self.accounts.insert(scope.wallet, replacement);
        }
        corrections.extend(self.apply_order_read(orders, absences, observed_at)?);
        self.touched_values.clear();
        Ok(corrections)
    }

    /// Apply the orders and absences one read returned. A whole-account
    /// correction and an order-only round share this; only the order-only round
    /// leaves every balance, position, correction scope and correction time as
    /// it was.
    fn apply_order_read(
        &mut self,
        orders: &[v1::OrderRecord],
        absences: &[v1::OrderAbsent],
        observed_at: &v1::Timestamp,
    ) -> Result<Vec<v1::AccountCorrection>, String> {
        let mut corrections = Vec::new();
        for record in orders {
            let reference = record
                .order
                .as_ref()
                .ok_or("corrected order lacks reference")?;
            let key = order_key(reference).ok_or("corrected order lacks identity")?;
            if self.touched_orders.contains(&key) {
                continue;
            }
            let previous = self.orders.get(&key).cloned();
            // Fields touched after this correction began were skipped above.
            // The venue read can therefore replace an earlier incomparable
            // observation without ordering its timestamps across clock kinds.
            self.apply_order(record, true);
            let applied = self.orders.get(&key);
            if previous
                .as_ref()
                .zip(applied)
                .is_some_and(|(previous, applied)| {
                    previous.state != applied.state
                        || previous.venue_cumulative_filled_quantity
                            != applied.venue_cumulative_filled_quantity
                })
            {
                corrections.push(v1::AccountCorrection {
                    account_scope: reference.account_scope.clone(),
                    namespace: applied.and_then(|record| record.namespace.clone()),
                    field: format!("order.{}.state", key.2),
                    previous_value: previous.as_ref().map(|previous| previous.state.to_string()),
                    current_value: applied.map(|record| record.state.to_string()),
                    previous_time: previous.as_ref().and_then(|previous| {
                        previous
                            .source_time
                            .clone()
                            .or(previous.observed_at.clone())
                    }),
                    corrected_time: applied.and_then(|record| {
                        record.source_time.clone().or(record.observed_at.clone())
                    }),
                    observed_at: Some(observed_at.clone()),
                });
            }
        }
        for absent in absences {
            self.observe_absence(absent);
        }
        self.touched_orders.clear();
        self.revision = self.revision.wrapping_add(1);
        self.last_observed_at = Some(observed_at.clone());
        Ok(corrections)
    }
}

fn snapshot_freshness(field: String, snapshot: &v1::AccountSnapshot) -> v1::ValueFreshness {
    v1::ValueFreshness {
        field,
        last_applied_venue_time: snapshot.source_update_time.clone(),
        last_observed_at: snapshot.observed_at.clone(),
        last_corrected_at: snapshot
            .snapshot_time
            .clone()
            .or_else(|| snapshot.observed_at.clone()),
    }
}

fn append_correction(
    corrections: &mut Vec<v1::AccountCorrection>,
    scope: &v1::ExecutionAccountScope,
    field: &str,
    previous: Option<&v1::ExactDecimal>,
    current: Option<&v1::ExactDecimal>,
    times: (Option<&v1::ValueFreshness>, &v1::Timestamp, &v1::Timestamp),
) -> Result<(), String> {
    let previous = previous
        .map(format_venue_decimal)
        .transpose()
        .map_err(|error| error.to_string())?;
    let current = current
        .map(format_venue_decimal)
        .transpose()
        .map_err(|error| error.to_string())?;
    append_text_correction(
        corrections,
        scope,
        field,
        previous.as_deref(),
        current.as_deref(),
        times,
    );
    Ok(())
}

fn position_setting(position: &v1::PositionRecord, field: &str) -> Option<String> {
    match field {
        "margin_mode" => position.margin_mode.map(|value| value.to_string()),
        "leverage" => position.leverage.map(|value| value.to_string()),
        _ => None,
    }
}

fn append_text_correction(
    corrections: &mut Vec<v1::AccountCorrection>,
    scope: &v1::ExecutionAccountScope,
    field: &str,
    previous: Option<&str>,
    current: Option<&str>,
    times: (Option<&v1::ValueFreshness>, &v1::Timestamp, &v1::Timestamp),
) {
    let (previous_freshness, snapshot_time, observed_at) = times;
    if previous == current {
        return;
    }
    // Initial population is not evidence of a missed or misapplied venue event.
    if previous_freshness.is_none() && previous.is_none() {
        return;
    }
    corrections.push(v1::AccountCorrection {
        account_scope: Some(scope.clone()),
        namespace: None,
        field: field.to_owned(),
        previous_value: previous.map(str::to_owned),
        current_value: current.map(str::to_owned),
        previous_time: previous_freshness.and_then(|value| {
            value
                .last_applied_venue_time
                .clone()
                .or(value.last_observed_at.clone())
        }),
        corrected_time: Some(snapshot_time.clone()),
        observed_at: Some(observed_at.clone()),
    });
}

/// What a correction round's own evidence names:
/// each order open at the round's start or now, each position whose quantity
/// the snapshot changed against the picture, and per wallet the assets whose
/// holding changed. A spot pair whose base and quote both moved is a trade; a
/// deposit, withdrawal or transfer moves one asset and names no pair. After a
/// start the picture is empty, so every holding and position counts as changed.
pub(super) struct FillsEvidence {
    pub(super) instruments: Vec<CorrectionInstrument>,
    pub(super) moved_assets: BTreeMap<i32, BTreeSet<String>>,
}

pub(super) fn fills_evidence(
    prior: &BTreeMap<i32, v1::AccountSnapshot>,
    snapshots: &[v1::AccountSnapshot],
    orders: &[&v1::OrderRecord],
) -> Result<FillsEvidence, v1::Problem> {
    let mut selected = Vec::new();
    let mut moved_assets = BTreeMap::new();
    let mut select = |scope: &v1::ExecutionAccountScope, instrument: &v1::InstrumentIdentity| {
        let selection = CorrectionInstrument {
            scope: scope.clone(),
            instrument: instrument.clone(),
        };
        if !selected.contains(&selection) {
            selected.push(selection);
        }
    };
    for reference in orders.iter().filter_map(|order| order.order.as_ref()) {
        if let (Some(scope), Some(instrument)) = (&reference.account_scope, &reference.instrument) {
            select(scope, instrument);
        }
    }
    for snapshot in snapshots {
        let Some(scope) = &snapshot.account_scope else {
            continue;
        };
        let old = prior.get(&scope.wallet);
        let old_positions = old.map_or(&[][..], |old| &old.positions);
        for position in snapshot.positions.iter().chain(old_positions) {
            let Some(instrument) = &position.instrument else {
                continue;
            };
            let quantity = |positions: &[v1::PositionRecord]| {
                positions
                    .iter()
                    .find(|candidate| {
                        candidate.instrument.as_ref() == Some(instrument)
                            && candidate.position_side == position.position_side
                    })
                    .and_then(|candidate| candidate.quantity.clone())
            };
            if !same_amount(
                quantity(old_positions).as_ref(),
                quantity(&snapshot.positions).as_ref(),
            ) {
                select(scope, instrument);
            }
        }
        let old_balances = old.map_or(&[][..], |old| &old.balances);
        let mut moved = BTreeSet::new();
        for balance in snapshot.balances.iter().chain(old_balances) {
            let holding = |balances: &[v1::BalanceRecord]| {
                balances
                    .iter()
                    .find(|candidate| candidate.asset == balance.asset)
                    .map_or(Ok(None), held_quantity)
            };
            if !same_amount(
                holding(old_balances)?.as_ref(),
                holding(&snapshot.balances)?.as_ref(),
            ) {
                moved.insert(balance.asset.clone());
            }
        }
        if !moved.is_empty() {
            moved_assets.insert(scope.wallet, moved);
        }
    }
    Ok(FillsEvidence {
        instruments: selected,
        moved_assets,
    })
}

/// The amount of an asset a trade moves: free and locked together, so an
/// order that only locks funds moves nothing. Absent for a wallet whose
/// balance fields price moves as well.
fn held_quantity(record: &v1::BalanceRecord) -> Result<Option<v1::ExactDecimal>, v1::Problem> {
    use v1::balance_record::Balance;
    let (free, locked) = match &record.balance {
        Some(Balance::Spot(value)) => (value.free.as_ref(), value.locked.as_ref()),
        Some(Balance::CrossMargin(value)) => (value.free.as_ref(), value.locked.as_ref()),
        Some(Balance::Unified(value)) => return Ok(value.wallet_balance.clone()),
        Some(Balance::Futures(_) | Balance::Funding(_)) | None => return Ok(None),
    };
    match (free, locked) {
        (Some(free), Some(locked)) => add_venue_decimals(free, locked)
            .map(Some)
            .map_err(|error| dependency_problem(&format!("balance {}: {error}", record.asset))),
        (free, locked) => Ok(free.or(locked).cloned()),
    }
}

/// Equal amounts, an absent amount counting as zero.
fn same_amount(left: Option<&v1::ExactDecimal>, right: Option<&v1::ExactDecimal>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            compare_venue_decimals(left, right).is_ok_and(std::cmp::Ordering::is_eq)
        }
        _ => left.into_iter().chain(right).all(is_zero_decimal),
    }
}

fn balance_values(record: &v1::BalanceRecord) -> Vec<(&'static str, Option<v1::ExactDecimal>)> {
    use v1::balance_record::Balance;
    match &record.balance {
        Some(Balance::Spot(value)) => vec![
            ("free", value.free.clone()),
            ("locked", value.locked.clone()),
            ("total_balance", value.total_balance.clone()),
        ],
        Some(Balance::CrossMargin(value)) => vec![
            ("free", value.free.clone()),
            ("locked", value.locked.clone()),
            ("borrowed", value.borrowed.clone()),
            ("interest", value.interest.clone()),
            ("net_asset", value.net_asset.clone()),
        ],
        Some(Balance::Futures(value)) => vec![
            ("wallet_balance", value.wallet_balance.clone()),
            ("available_balance", value.available_balance.clone()),
            ("margin_balance", value.margin_balance.clone()),
            ("unrealized_profit", value.unrealized_profit.clone()),
        ],
        Some(Balance::Unified(value)) => vec![
            ("wallet_balance", value.wallet_balance.clone()),
            ("available_balance", value.available_balance.clone()),
            ("equity", value.equity.clone()),
            ("borrowed", value.borrowed.clone()),
            ("unrealized_profit", value.unrealized_profit.clone()),
            ("locked", value.locked.clone()),
            ("interest", value.interest.clone()),
            ("net_asset", value.net_asset.clone()),
            ("spot_borrow", value.spot_borrow.clone()),
        ],
        Some(Balance::Funding(value)) => vec![
            ("available_balance", value.available_balance.clone()),
            ("frozen_balance", value.frozen_balance.clone()),
        ],
        None => Vec::new(),
    }
}

fn position_value<'a>(
    position: &'a v1::PositionRecord,
    field: &str,
) -> Option<&'a v1::ExactDecimal> {
    match field {
        "quantity" => position.quantity.as_ref(),
        "entry_price" => position.entry_price.as_ref(),
        "mark_price" => position.mark_price.as_ref(),
        "notional" => position.notional.as_ref(),
        "unrealized_pnl" => position.unrealized_pnl.as_ref(),
        "leverage_value" => position.leverage_value.as_ref(),
        "liquidation_price" => position.liquidation_price.as_ref(),
        _ => None,
    }
}

fn patch_value_mut<'a>(
    patch: &'a mut v1::PrivateBalancePatch,
    field: &str,
) -> Option<&'a mut Option<v1::ExactDecimal>> {
    match field {
        "free" => Some(&mut patch.free),
        "locked" => Some(&mut patch.locked),
        "total_balance" => Some(&mut patch.total_balance),
        "wallet_balance" => Some(&mut patch.wallet_balance),
        "available_balance" => Some(&mut patch.available_balance),
        "equity" => Some(&mut patch.equity),
        "margin_balance" => Some(&mut patch.margin_balance),
        "unrealized_profit" => Some(&mut patch.unrealized_profit),
        "borrowed" => Some(&mut patch.borrowed),
        "interest" => Some(&mut patch.interest),
        "net_asset" => Some(&mut patch.net_asset),
        "frozen_balance" => Some(&mut patch.frozen_balance),
        "spot_borrow" => Some(&mut patch.spot_borrow),
        _ => None,
    }
}

fn producer_kind(timestamp: v1::Timestamp) -> v1::Timestamp {
    v1::Timestamp {
        kind: v1::TimestampKind::Producer as i32,
        ..timestamp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A USD-M order on BTCUSDT under venue id `id`, stated at time `id`.
    fn order(id: usize, state: v1::OrderState) -> v1::OrderRecord {
        v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(v1::ExecutionAccountScope {
                    account: Some(v1::AccountIdentity {
                        venue: v1::ExiVenue::Binance as i32,
                        account_uid: "picture".into(),
                    }),
                    wallet: v1::WalletKind::Futures as i32,
                }),
                instrument: Some(v1::InstrumentIdentity {
                    venue: v1::ExiVenue::Binance as i32,
                    market_type: v1::MarketType::Futures as i32,
                    venue_symbol: "BTCUSDT".into(),
                    instrument_id: "instrument://binance/futures/BTCUSDT".into(),
                }),
                client_order_id: None,
                exchange_order_id: Some(id.to_string()),
            }),
            state: state as i32,
            source_time: Some(v1::Timestamp {
                epoch_value: i64::try_from(id).unwrap(),
                unit: v1::TimeUnit::Milliseconds as i32,
                kind: v1::TimestampKind::SourceEvent as i32,
            }),
            ..Default::default()
        }
    }

    fn instrument(symbol: &str) -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            venue: v1::ExiVenue::Binance as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: symbol.into(),
            instrument_id: format!("instrument://binance/futures/{symbol}"),
        }
    }

    /// One refused open-order row of the futures wallet, stating `stated` when
    /// its decoder read one and refused by a read that named `read`.
    fn refused_order(
        stated: Option<&v1::InstrumentIdentity>,
        read: Option<&str>,
    ) -> RefusedOrderRow {
        RefusedOrderRow {
            wallet: v1::WalletKind::Futures as i32,
            instrument_id: read.map(str::to_owned),
            refusal: v1::RowRefusal {
                row: r#"{"orderId":9,"symbol":"BTCUSDT"}"#.into(),
                problem: Some(dependency_problem("the row states no order size")),
                instrument: stated.cloned(),
            },
        }
    }

    // Rule: a refused row names the instrument its venue row states, so only
    // that instrument's reads of the wallet and a whole-wallet read carry it;
    // every other instrument's read is complete. Module/interface:
    // AccountPicture::refused_orders. Control: the same row read for another
    // wallet, and a row that states no instrument.
    #[test]
    fn a_refused_row_naming_an_instrument_charges_only_that_instrument() {
        let wallet = v1::WalletKind::Futures as i32;
        let picture = AccountPicture {
            refused_orders: vec![refused_order(Some(&instrument("BTCUSDT")), None)],
            ..Default::default()
        };
        assert_eq!(
            picture
                .refused_orders(wallet, Some(&instrument("BTCUSDT")))
                .len(),
            1,
            "the instrument's own read carries the row"
        );
        assert!(
            picture
                .refused_orders(wallet, Some(&instrument("ETHUSDT")))
                .is_empty(),
            "another instrument's read of the wallet is complete"
        );
        assert_eq!(
            picture.refused_orders(wallet, None).len(),
            1,
            "a whole-wallet read carries the row"
        );
        assert!(
            picture
                .refused_orders(v1::WalletKind::Spot as i32, None)
                .is_empty(),
            "another wallet's read carries none of it"
        );
    }

    // Rule: a refused row that states no instrument stays charged to every
    // read of its wallet, as a row the decoder could not attribute. Control:
    // a row whose refusing read named an instrument is charged to that
    // instrument's reads and to a whole-wallet read.
    #[test]
    fn a_refused_row_naming_no_instrument_charges_every_read_of_its_wallet() {
        let wallet = v1::WalletKind::Futures as i32;
        let mut picture = AccountPicture {
            refused_orders: vec![refused_order(None, None)],
            ..Default::default()
        };
        for read in [
            Some(&instrument("BTCUSDT")),
            Some(&instrument("ETHUSDT")),
            None,
        ] {
            assert_eq!(
                picture.refused_orders(wallet, read).len(),
                1,
                "an unattributed row is charged to every read of its wallet"
            );
        }

        picture.refused_orders = vec![refused_order(
            None,
            Some("instrument://binance/futures/BTCUSDT"),
        )];
        assert_eq!(
            picture
                .refused_orders(wallet, Some(&instrument("BTCUSDT")))
                .len(),
            1,
            "the refusing read's instrument carries it"
        );
        assert!(
            picture
                .refused_orders(wallet, Some(&instrument("ETHUSDT")))
                .is_empty(),
            "another instrument's read is complete"
        );
        assert_eq!(
            picture.refused_orders(wallet, None).len(),
            1,
            "a whole-wallet read carries it"
        );
    }

    fn holds(picture: &AccountPicture, id: usize) -> Option<i32> {
        picture
            .orders
            .iter()
            .find(|(key, _)| key.2 == format!("venue:{id}"))
            .map(|(_, record)| record.state)
    }

    // Rule: the account picture keeps the newest `RETAINED_TERMINAL_ORDERS`
    // terminal orders and forgets the oldest first; it never forgets a live
    // order. Module/interface: AccountPicture::observe_order. Control: an
    // order that ends after the others stays, and the live order opened
    // before them all stays.
    #[test]
    fn the_oldest_terminal_orders_are_forgotten_past_the_cap() {
        let mut picture = AccountPicture::new();
        picture.observe_order(&order(0, v1::OrderState::Live));
        let ended = RETAINED_TERMINAL_ORDERS + 2;
        for id in 1..=ended {
            picture.observe_order(&order(id, v1::OrderState::Live));
            picture.observe_order(&order(id, v1::OrderState::Terminal));
        }
        assert_eq!(
            picture.orders.len(),
            RETAINED_TERMINAL_ORDERS + 1,
            "the cap's terminal orders and the live order stay"
        );
        assert_eq!(picture.received.len(), picture.orders.len());
        assert_eq!(
            holds(&picture, 1),
            None,
            "the oldest terminal order is forgotten"
        );
        assert_eq!(holds(&picture, 2), None, "the next oldest is forgotten");
        assert_eq!(
            holds(&picture, 3),
            Some(v1::OrderState::Terminal as i32),
            "the oldest terminal order inside the cap stays"
        );
        assert_eq!(
            holds(&picture, ended),
            Some(v1::OrderState::Terminal as i32),
            "the newest terminal order stays"
        );
        assert_eq!(
            holds(&picture, 0),
            Some(v1::OrderState::Live as i32),
            "a live order is never forgotten"
        );
    }

    // Rule: a later order fact that states no client order ID keeps the client
    // ID the picture already holds, and keeps the namespace the order was
    // recorded with rather than the incoming fact's foreign namespace.
    // Module/interface: AccountPicture::observe_order. Control: an order the
    // picture knows only by its venue ID stays foreign.
    #[test]
    fn a_later_fact_without_a_client_id_keeps_the_known_orders_namespace() {
        let mut known = order(1, v1::OrderState::Live);
        known.order.as_mut().unwrap().client_order_id = Some("bn_a1_1".into());
        known.namespace = Some("alpha".into());
        let mut picture = AccountPicture::new();
        picture.observe_order(&known);
        let mut later = order(1, v1::OrderState::Live);
        later.source_time = Some(v1::Timestamp {
            epoch_value: 2,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        });
        picture.observe_order(&later);
        let open = picture.open_orders(Some(v1::WalletKind::Futures as i32), None, Some("alpha"));
        assert_eq!(open.len(), 1, "the known order keeps its owner");
        assert_eq!(
            open[0]
                .order
                .as_ref()
                .and_then(|order| order.client_order_id.clone()),
            Some("bn_a1_1".to_owned()),
            "the merge keeps the known client ID"
        );

        let mut unknown = order(2, v1::OrderState::Live);
        unknown.namespace = Some("foreign".into());
        picture.observe_order(&unknown);
        picture.observe_order(&order(2, v1::OrderState::Live));
        assert_eq!(
            picture
                .open_orders(Some(v1::WalletKind::Futures as i32), None, Some("foreign"))
                .len(),
            1,
            "an order with no client ID of its own stays foreign"
        );
    }

    // Rule: a correction does not apply its read of an order the picture
    // forgot while that correction was in flight, so a read taken before the
    // order ended cannot reopen it. Module/interface:
    // AccountPicture::begin_correction / observe_order / correct. Control: the
    // same read opens an order the picture did not see end.
    #[test]
    fn a_correction_does_not_reopen_an_order_forgotten_while_it_ran() {
        let mut picture = AccountPicture::new();
        picture.observe_order(&order(1, v1::OrderState::Live));
        picture.begin_correction();
        // The round's venue read lists order 1 live; then order 1 ends, and
        // as many orders end after it as the picture keeps.
        picture.observe_order(&order(1, v1::OrderState::Terminal));
        for id in 2..RETAINED_TERMINAL_ORDERS + 2 {
            picture.observe_order(&order(id, v1::OrderState::Live));
            picture.observe_order(&order(id, v1::OrderState::Terminal));
        }
        assert_eq!(holds(&picture, 1), None, "order 1 is forgotten");
        let observed_at = v1::Timestamp {
            epoch_value: 1,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        };
        picture
            .correct(
                &[],
                &[
                    order(1, v1::OrderState::Live),
                    order(0, v1::OrderState::Live),
                ],
                &[],
                &BTreeMap::new(),
                &[],
                &observed_at,
            )
            .unwrap();
        assert_eq!(
            holds(&picture, 1),
            None,
            "the read's live row of the forgotten order is not applied"
        );
        assert_eq!(
            holds(&picture, 0),
            Some(v1::OrderState::Live as i32),
            "the read opens an order the picture did not see end"
        );
    }

    // Rule: the picture reports an order it forgot while a correction is in
    // flight, so that correction's own read of the order is not applied.
    // Module/interface: AccountPicture::begin_correction / observe_order /
    // forgot_order / end_correction. Control: an order inside the cap is held,
    // and an order forgotten before the correction began is not reported.
    #[test]
    fn a_forgotten_order_is_reported_while_the_correction_runs() {
        let mut picture = AccountPicture::new();
        picture.begin_correction();
        let lost = RETAINED_TERMINAL_ORDERS + 1;
        for id in 0..=lost {
            picture.observe_order(&order(id, v1::OrderState::Live));
            picture.observe_order(&order(id, v1::OrderState::Terminal));
        }
        assert!(holds(&picture, 0).is_none(), "the oldest order is gone");
        assert!(
            picture.forgot_order(&order(0, v1::OrderState::Live)),
            "the order the correction forgot is reported"
        );
        assert!(
            !picture.forgot_order(&order(lost, v1::OrderState::Terminal)),
            "an order the picture holds is not reported"
        );
        picture.end_correction();
        picture.begin_correction();
        assert!(
            !picture.forgot_order(&order(0, v1::OrderState::Live)),
            "an order forgotten before this correction is not reported"
        );
    }
}
