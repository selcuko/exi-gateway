use crate::trading::require_context_account_match;
use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_asset, require_nonzero_u64, require_trimmed,
    validate_client_order_id, validate_market_type, validate_optional_source_timestamp,
    validate_required_timestamp_kind,
};
use crate::{ContractValidationError, ValidateContract};

/// Stream states whose account projections are current from the private stream
/// and a completed repair round. Any other state is reported as an observation;
/// none of them gates a mutation.
#[must_use]
pub const fn private_stream_state_is_current(state: v1::PrivateStreamState) -> bool {
    matches!(state, v1::PrivateStreamState::Current)
}

impl ValidateContract for v1::PrivateStreamScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let wallet =
            known_nonzero_enum::<v1::WalletKind>("private_stream_scope.wallet", self.wallet)?;
        let market = validate_market_type(self.market_type)?;
        if !wallet_supports_market(wallet, market) {
            return Err(ContractValidationError::InvalidValue {
                field: "private_stream_scope.wallet",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::SubscribePrivateStreamRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let context = self
            .context
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "subscribe_private_stream_request.context",
            })?;
        context.validate_contract()?;
        let account = self
            .account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "subscribe_private_stream_request.account",
            })?;
        account.validate_contract()?;
        require_context_account_match(
            "read_context.context.account",
            context.context.as_deref(),
            Some(account),
        )?;
        if self.scopes.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "subscribe_private_stream_request.scopes",
            });
        }
        for (index, kind) in self.additional_event_kinds.iter().enumerate() {
            known_nonzero_enum::<v1::AdditionalPrivateEventKind>(
                "subscribe_private.additional_event_kind",
                *kind,
            )?;
            if self.additional_event_kinds[..index].contains(kind) {
                return Err(ContractValidationError::InvalidValue {
                    field: "subscribe_private.additional_event_kinds",
                });
            }
        }
        for (index, scope) in self.scopes.iter().enumerate() {
            scope.validate_contract()?;
            if self.scopes[..index].contains(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "subscribe_private_stream_request.scopes",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::PrivateEventIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.producer
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_event_identity.producer",
            })?
            .validate_contract()?;
        require_nonzero_u64("private_event_identity.stream_epoch", self.stream_epoch)?;
        require_nonzero_u64(
            "private_event_identity.private_sequence",
            self.private_sequence,
        )?;
        if self.source_sequence == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "private_event_identity.source_sequence",
            });
        }
        if let Some(venue_event_id) = &self.venue_event_id {
            require_trimmed("private_event_identity.venue_event_id", venue_event_id)?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::PrivateBalanceUpdate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::WalletKind>("private_balance_update.wallet", self.wallet)?;
        require_asset("private_balance_update.asset", &self.asset)?;
        self.patch
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_balance_update.patch",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::PrivatePositionUpdate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.position
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_position_update.position",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::PrivateAccountUpdate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.snapshot
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_account_update.snapshot",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::PrivateTransferUpdate {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.transfer
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_transfer_update.transfer",
            })?
            .validate_contract()
    }
}

impl ValidateContract for v1::PrivateEventPayload {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::private_event_payload::Payload;

        match self.payload.as_ref() {
            Some(Payload::ConditionalOrder(value)) => value.validate_contract(),
            Some(Payload::LedgerEntry(value)) => value.validate_contract(),
            Some(Payload::PositionHistory(value)) => value.validate_contract(),
            Some(Payload::Fill(value)) => value.validate_contract(),
            Some(Payload::NativeExecutionEntry(value)) => value.validate_contract(),
            Some(Payload::Order(value)) => value.validate_contract(),
            Some(Payload::OrderAbsent(value)) => value.validate_contract(),
            Some(Payload::PositionPatch(value)) => value.validate_contract(),
            Some(Payload::BalanceUpdate(value)) => value.validate_contract(),
            Some(Payload::PositionUpdate(value)) => value.validate_contract(),
            Some(Payload::AccountUpdate(value)) => value.validate_contract(),
            Some(Payload::TransferUpdate(value)) => value.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "private_event_payload.payload",
            }),
        }
    }
}

impl ValidateContract for v1::PrivateEventEnvelope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = self
            .scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_event_envelope.scope",
            })?;
        scope.validate_contract()?;
        let market = validate_market_type(self.market_type)?;
        self.identity
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_event_envelope.identity",
            })?
            .validate_contract()?;
        validate_optional_source_timestamp(
            "private_event_envelope.source_timestamp",
            self.source_timestamp.as_ref(),
        )?;
        validate_required_timestamp_kind(
            "private_event_envelope.receive_timestamp",
            self.receive_timestamp.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        let payload = self
            .payload
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_event_envelope.payload",
            })?;
        payload.validate_contract()?;
        validate_payload_scope(scope, market, payload)
    }
}

impl ValidateContract for v1::PrivateStreamStatus {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_stream_status.account",
            })?
            .validate_contract()?;
        require_nonzero_u64("private_stream_status.stream_epoch", self.stream_epoch)?;
        known_nonzero_enum::<v1::PrivateStreamState>("private_stream_status.state", self.state)?;
        if self.scopes.is_empty() {
            return Err(ContractValidationError::MissingField {
                field: "private_stream_status.scopes",
            });
        }
        for scope in &self.scopes {
            scope.validate_contract()?;
        }
        if self.last_private_sequence == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "private_stream_status.last_private_sequence",
            });
        }
        validate_required_timestamp_kind(
            "private_stream_status.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(problem) = &self.problem {
            problem.validate_contract()?;
        }
        if let Some(reason) = self.repair_reason {
            known_nonzero_enum::<v1::PrivateStreamRepairReason>(
                "private_stream_status.repair_reason",
                reason,
            )?;
            if v1::PrivateStreamState::try_from(self.state) != Ok(v1::PrivateStreamState::Repairing)
            {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_stream_status.repair_reason",
                });
            }
        }
        Ok(())
    }
}

impl ValidateContract for v1::PrivateStreamItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::private_stream_item::Item;

        match self.item.as_ref() {
            Some(Item::AdditionalEventAdmission(value)) => value.validate_contract(),
            Some(Item::Event(value)) => value.validate_contract(),
            Some(Item::Status(value)) => value.validate_contract(),
            Some(Item::Correction(value)) => value.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "private_stream_item.item",
            }),
        }
    }
}

fn validate_payload_scope(
    scope: &v1::ExecutionAccountScope,
    market: v1::MarketType,
    payload: &v1::PrivateEventPayload,
) -> Result<(), ContractValidationError> {
    use v1::private_event_payload::Payload;

    let account = scope
        .account
        .as_ref()
        .expect("envelope scope validated its account");
    let wallet = v1::WalletKind::try_from(scope.wallet).map_err(|_| {
        ContractValidationError::InvalidEnum {
            field: "private_event_envelope.scope.wallet",
            value: scope.wallet,
        }
    })?;
    match payload.payload.as_ref().expect("payload validated") {
        Payload::ConditionalOrder(record) => {
            let selector = record.selector.as_ref().expect("validated selector");
            if selector.account_scope.as_ref() != Some(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_payload.conditional_order.scope",
                });
            }
            require_instrument_scope(account, market, selector.instrument.as_ref())
        }
        Payload::LedgerEntry(record) => {
            if record.account_scope.as_ref() != Some(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_payload.ledger_entry.scope",
                });
            }
            Ok(())
        }
        Payload::PositionHistory(record) => {
            if record.account_scope.as_ref() != Some(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_payload.position_history.scope",
                });
            }
            require_instrument_scope(account, market, record.instrument.as_ref())
        }
        Payload::OrderAbsent(absent) => {
            let selector = absent.order.as_ref().expect("absence selector validated");
            if selector.account_scope.as_ref() != Some(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_payload.order_absent.scope",
                });
            }
            require_instrument_scope(account, market, selector.instrument.as_ref())
        }
        Payload::PositionPatch(patch) => {
            require_instrument_scope(account, market, patch.instrument.as_ref())
        }

        Payload::NativeExecutionEntry(entry) => {
            require_instrument_scope(account, market, entry.instrument.as_ref())
        }
        Payload::Fill(fill) => {
            require_instrument_scope(account, market, fill.instrument.as_ref())?;
            validate_client_order_id(
                "private_event_payload.fill.client_order_id",
                &fill.client_order_id,
                account.venue,
            )
        }
        Payload::Order(order) => {
            let order_scope = order
                .order
                .as_ref()
                .and_then(|reference| reference.account_scope.as_ref());
            if order_scope != Some(scope) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_payload.order.order.account_scope",
                });
            }
            require_instrument_scope(
                account,
                market,
                order
                    .order
                    .as_ref()
                    .and_then(|reference| reference.instrument.as_ref()),
            )
        }
        Payload::BalanceUpdate(update) => {
            let update_wallet = v1::WalletKind::try_from(update.wallet).map_err(|_| {
                ContractValidationError::InvalidEnum {
                    field: "private_balance_update.wallet",
                    value: update.wallet,
                }
            })?;
            if update_wallet == wallet && wallet_supports_market(wallet, market) {
                Ok(())
            } else {
                Err(ContractValidationError::InvalidValue {
                    field: "private_event_envelope.market_type",
                })
            }
        }
        Payload::PositionUpdate(update) => {
            let position = update.position.as_ref().expect("position update validated");
            require_instrument_scope(account, market, position.instrument.as_ref())
        }
        Payload::AccountUpdate(update) => {
            let snapshot = update.snapshot.as_ref().expect("account update validated");
            let snapshot_scope = snapshot
                .account_scope
                .as_ref()
                .expect("account snapshot scope validated");
            if snapshot_scope.account.as_ref() != Some(account) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_account_update.snapshot.account_scope",
                });
            }
            let snapshot_wallet =
                v1::WalletKind::try_from(snapshot_scope.wallet).expect("snapshot wallet validated");
            if snapshot_wallet != wallet || !wallet_supports_market(snapshot_wallet, market) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_event_envelope.market_type",
                });
            }
            Ok(())
        }
        Payload::TransferUpdate(update) => {
            let transfer = update.transfer.as_ref().expect("transfer update validated");
            if transfer.account.as_ref() != Some(account) {
                return Err(ContractValidationError::InvalidValue {
                    field: "private_transfer_update.transfer.account",
                });
            }
            Ok(())
        }
    }
}

fn require_instrument_scope(
    account: &v1::AccountIdentity,
    market: v1::MarketType,
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<(), ContractValidationError> {
    let instrument = instrument.ok_or(ContractValidationError::MissingField {
        field: "private_event_payload.instrument",
    })?;
    if instrument.venue != account.venue || instrument.market_type != market as i32 {
        return Err(ContractValidationError::InvalidValue {
            field: "private_event_payload.instrument",
        });
    }
    Ok(())
}

fn wallet_supports_market(wallet: v1::WalletKind, market: v1::MarketType) -> bool {
    match market {
        v1::MarketType::Spot => matches!(
            wallet,
            v1::WalletKind::Spot | v1::WalletKind::CrossMargin | v1::WalletKind::Unified
        ),
        v1::MarketType::Futures => {
            matches!(wallet, v1::WalletKind::Futures | v1::WalletKind::Unified)
        }
        v1::MarketType::Unspecified => false,
    }
}

impl ValidateContract for v1::AccountCorrection {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account_scope
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "account_correction.account_scope",
            })?
            .validate_contract()?;
        crate::trading::validate_namespace(self.namespace.as_deref())?;
        require_trimmed("account_correction.field", &self.field)?;
        if self.previous_value.is_none() && self.current_value.is_none() {
            return Err(ContractValidationError::MissingField {
                field: "account_correction.value",
            });
        }
        if let Some(previous_time) = &self.previous_time {
            crate::validation::validate_source_or_producer_timestamp(
                "account_correction.previous_time",
                previous_time,
            )?;
        }
        crate::validation::validate_source_or_producer_timestamp(
            "account_correction.corrected_time",
            self.corrected_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "account_correction.corrected_time",
                })?,
        )?;
        validate_required_timestamp_kind(
            "account_correction.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::PrivatePositionPatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_position_patch.instrument",
            })?
            .validate_contract()?;
        known_nonzero_enum::<v1::PositionSide>(
            "private_position_patch.position_side",
            self.position_side,
        )?;
        for value in [
            &self.quantity,
            &self.entry_price,
            &self.unrealized_pnl,
            &self.mark_price,
            &self.notional,
            &self.liquidation_price,
            &self.leverage_value,
        ]
        .into_iter()
        .flatten()
        {
            value.validate_contract()?;
        }
        if let Some(mode) = self.margin_mode {
            known_nonzero_enum::<v1::MarginMode>("private_position_patch.margin_mode", mode)?;
        }
        crate::validation::validate_value_origin(
            "private_position_patch.notional_origin",
            self.notional.is_some(),
            self.notional_origin,
        )?;
        if self.leverage == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "private_position_patch.leverage",
            });
        }
        crate::validation::validate_source_timestamp(
            "private_position_patch.update_time",
            self.update_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "private_position_patch.update_time",
                })?,
        )
    }
}

impl ValidateContract for v1::PrivateBalancePatch {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let values = [
            &self.free,
            &self.locked,
            &self.total_balance,
            &self.wallet_balance,
            &self.available_balance,
            &self.equity,
            &self.margin_balance,
            &self.unrealized_profit,
            &self.borrowed,
            &self.interest,
            &self.net_asset,
            &self.frozen_balance,
            &self.spot_borrow,
        ];
        if values.iter().all(|value| value.is_none()) {
            return Err(ContractValidationError::MissingField {
                field: "private_balance_patch.values",
            });
        }
        for value in values.into_iter().flatten() {
            value.validate_contract()?;
        }
        // A stated spot borrow is an amount owed, as in UnifiedBalance; a
        // delta may be negative.
        if let (false, Some(spot_borrow)) = (self.values_are_deltas, &self.spot_borrow) {
            crate::validation::validate_nonnegative_decimal(
                "private_balance_patch.spot_borrow",
                spot_borrow,
            )?;
        }
        crate::validation::validate_source_timestamp(
            "private_balance_patch.source_time",
            self.source_time
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "private_balance_patch.source_time",
                })?,
        )
    }
}

impl ValidateContract for v1::AdditionalPrivateEventAdmission {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::AdditionalPrivateEventKind>(
            "additional_private_event.kind",
            self.kind,
        )?;
        match self.outcome.as_ref() {
            Some(v1::additional_private_event_admission::Outcome::Accepted(_)) => Ok(()),
            Some(v1::additional_private_event_admission::Outcome::Problem(p)) => {
                p.validate_contract()
            }
            None => Err(ContractValidationError::MissingField {
                field: "additional_private_event.outcome",
            }),
        }
    }
}

/// The opt-in required by an additive payload; existing payloads need none.
#[must_use]
pub fn additional_private_event_kind(
    payload: &v1::PrivateEventPayload,
) -> Option<v1::AdditionalPrivateEventKind> {
    match payload.payload.as_ref() {
        Some(v1::private_event_payload::Payload::ConditionalOrder(_)) => {
            Some(v1::AdditionalPrivateEventKind::ConditionalOrder)
        }
        Some(v1::private_event_payload::Payload::LedgerEntry(_)) => {
            Some(v1::AdditionalPrivateEventKind::LedgerEntry)
        }
        Some(v1::private_event_payload::Payload::PositionHistory(_)) => {
            Some(v1::AdditionalPrivateEventKind::PositionHistory)
        }
        _ => None,
    }
}
