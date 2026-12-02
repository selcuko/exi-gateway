//! Bounded private history and passive account inventory.
use crate::history::{fingerprint, invalid, observed, page_size, required, window};
use crate::public_catalog::canonicalize_timestamp;
use crate::trading::require_context_account_match;
use crate::validation::{
    known_nonzero_enum, require_asset, require_trimmed, validate_required_timestamp_kind,
};
use crate::{v1, ContractValidationError, ValidateContract};

pub(crate) fn read_account(
    context: Option<&v1::ReadContext>,
    account: Option<&v1::AccountIdentity>,
) -> Result<(), ContractValidationError> {
    let context = required(context, "account_history.context")?;
    let account = required(account, "account_history.account")?;
    require_context_account_match(
        "account_history.context.account",
        context.context.as_deref(),
        Some(account),
    )
}
pub(crate) fn instrument_account(
    instrument: Option<&v1::InstrumentIdentity>,
    account: Option<&v1::AccountIdentity>,
) -> Result<(), ContractValidationError> {
    if let Some(instrument) = instrument {
        instrument.validate_contract()?;
        if account.is_none_or(|a| a.venue != instrument.venue) {
            return Err(invalid("account_history.instrument.venue"));
        }
    }
    Ok(())
}
impl ValidateContract for v1::PrivateHistoryContinuation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        window(self.start_time.as_ref(), self.end_time_exclusive.as_ref())?;
        if self.query_fingerprint_sha256.len() != 32 || self.boundary_native_ids.len() > 1000 {
            return Err(invalid("private_history.continuation"));
        }
        for (i, id) in self.boundary_native_ids.iter().enumerate() {
            require_trimmed("private_history.boundary_native_id", id)?;
            if self.boundary_native_ids[..i].contains(id) {
                return Err(invalid("private_history.boundary_native_ids"));
            }
        }
        Ok(())
    }
}
fn continuation(
    next: Option<&v1::PrivateHistoryContinuation>,
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    fingerprint: &[u8],
) -> Result<(), ContractValidationError> {
    let (start, end) = window(start, end)?;
    if let Some(next) = next {
        next.validate_contract()?;
        let (ns, ne) = window(next.start_time.as_ref(), next.end_time_exclusive.as_ref())?;
        if ns < start || ne > end || next.query_fingerprint_sha256 != fingerprint {
            return Err(invalid("private_history.continuation.query"));
        }
    }
    Ok(())
}
macro_rules! private_history_request {
    ($type:ident) => {
        impl v1::$type {
            pub fn query_fingerprint(&self) -> Vec<u8> {
                let mut query = self.clone();
                query.continuation = None;
                canonicalize_timestamp(&mut query.start_time);
                canonicalize_timestamp(&mut query.end_time_exclusive);
                fingerprint(stringify!($type), &query)
            }
        }
        impl ValidateContract for v1::$type {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                let scope = required(self.account_scope.as_ref(), "private_history.account_scope")?;
                read_account(self.context.as_ref(), scope.account.as_ref())?;
                instrument_account(self.instrument.as_ref(), scope.account.as_ref())?;
                page_size(self.page_size)?;
                for (i, kind) in self.native_kinds.iter().enumerate() {
                    require_trimmed("private_history.native_kind", kind)?;
                    if self.native_kinds[..i].contains(kind) {
                        return Err(invalid("private_history.native_kinds"));
                    }
                }
                continuation(
                    self.continuation.as_ref(),
                    self.start_time.as_ref(),
                    self.end_time_exclusive.as_ref(),
                    &self.query_fingerprint(),
                )
            }
        }
    };
}
private_history_request!(GetConditionalOrdersRequest);
private_history_request!(GetOrderHistoryRequest);
private_history_request!(GetPositionHistoryRequest);
private_history_request!(GetAccountLedgerRequest);
impl v1::GetTransferHistoryRequest {
    pub fn query_fingerprint(&self) -> Vec<u8> {
        let mut query = self.clone();
        query.continuation = None;
        canonicalize_timestamp(&mut query.start_time);
        canonicalize_timestamp(&mut query.end_time_exclusive);
        fingerprint("GetTransferHistory", &query)
    }
}
pub(crate) fn transfer_direction(
    source: i32,
    destination: i32,
) -> Result<(), ContractValidationError> {
    known_nonzero_enum::<v1::WalletKind>("transfer_history.source_wallet", source)?;
    known_nonzero_enum::<v1::WalletKind>("transfer_history.destination_wallet", destination)?;
    if source == destination {
        return Err(invalid("transfer_history.direction"));
    }
    Ok(())
}
impl ValidateContract for v1::GetTransferHistoryRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        read_account(self.context.as_ref(), self.account.as_ref())?;
        transfer_direction(self.source_wallet, self.destination_wallet)?;
        if let Some(asset) = &self.asset {
            require_asset("transfer_history.asset", asset)?;
        }
        page_size(self.page_size)?;
        continuation(
            self.continuation.as_ref(),
            self.start_time.as_ref(),
            self.end_time_exclusive.as_ref(),
            &self.query_fingerprint(),
        )
    }
}
impl ValidateContract for v1::GetTransferLimitsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        read_account(self.context.as_ref(), self.account.as_ref())?;
        transfer_direction(self.source_wallet, self.destination_wallet)?;
        require_asset("transfer_limits.asset", &self.asset)
    }
}
impl ValidateContract for v1::TransferLimits {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.account.as_ref(), "transfer_limits.account")?;
        transfer_direction(self.source_wallet, self.destination_wallet)?;
        require_asset("transfer_limits.asset", &self.asset)?;
        for value in [&self.minimum, &self.maximum, &self.available]
            .into_iter()
            .flatten()
        {
            crate::validation::validate_nonnegative_decimal("transfer_limits.value", value)?;
        }
        observed(self.observed_at.as_ref())
    }
}
impl ValidateContract for v1::PositionHistoryRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let scope = required(
            self.account_scope.as_ref(),
            "position_history.account_scope",
        )?;
        required(self.instrument.as_ref(), "position_history.instrument")?;
        instrument_account(self.instrument.as_ref(), scope.account.as_ref())?;
        require_trimmed("position_history.native_id", &self.native_id)?;
        require_trimmed("position_history.native_kind", &self.native_kind)?;
        validate_required_timestamp_kind(
            "position_history.source_time",
            self.source_time.as_ref(),
            v1::TimestampKind::SourceEvent,
        )?;
        if let Some(position) = &self.position {
            position.validate_contract()?;
            if position.instrument != self.instrument {
                return Err(invalid("position_history.position.instrument"));
            }
        }
        for value in [
            &self.entry_price,
            &self.exit_price,
            &self.realized_pnl,
            &self.fee,
        ]
        .into_iter()
        .flatten()
        {
            value.validate_contract()?;
        }
        if let Some(q) = &self.quantity {
            q.validate_contract()?;
        }
        if self.realized_pnl.is_some() && self.settlement_asset.is_none() {
            return Err(invalid("position_history.settlement_asset"));
        }
        if self.fee.is_some() && self.fee_asset.is_none() {
            return Err(invalid("position_history.fee_asset"));
        }
        for asset in [&self.settlement_asset, &self.fee_asset]
            .into_iter()
            .flatten()
        {
            require_asset("position_history.asset", asset)?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::AccountLedgerRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.account_scope.as_ref(), "account_ledger.account_scope")?;
        require_trimmed("account_ledger.native_id", &self.native_id)?;
        require_trimmed("account_ledger.native_kind", &self.native_kind)?;
        require_asset("account_ledger.asset", &self.asset)?;
        required(self.signed_amount.as_ref(), "account_ledger.signed_amount")?;
        validate_required_timestamp_kind(
            "account_ledger.source_time",
            self.source_time.as_ref(),
            v1::TimestampKind::SourceEvent,
        )?;
        for id in [&self.order_id, &self.transfer_id, &self.funding_id]
            .into_iter()
            .flatten()
        {
            require_trimmed("account_ledger.correlation", id)?;
        }
        Ok(())
    }
}
macro_rules! private_history_page {
    ($type:ident, $row_scope:expr) => {
        impl ValidateContract for v1::$type {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                let scope = required(
                    self.account_scope.as_ref(),
                    "private_history.page.account_scope",
                )?;
                observed(self.observed_at.as_ref())?;
                if self.records.len() + self.refused_rows.len() > 1000 {
                    return Err(invalid("private_history.page.records"));
                }
                for row in &self.records {
                    row.validate_contract()?;
                    if ($row_scope)(row) != Some(scope.clone()) {
                        return Err(invalid("private_history.row.account_scope"));
                    }
                }
                for row in &self.refused_rows {
                    row.validate_contract()?;
                }
                if let Some(next) = &self.continuation {
                    next.validate_contract()?;
                }
                if let Some(f) = &self.freshness {
                    f.validate_contract()?;
                }
                Ok(())
            }
        }
    };
}
private_history_page!(OrderHistoryPage, |r: &v1::OrderRecord| r
    .order
    .as_ref()
    .and_then(|o| o.account_scope.clone()));
private_history_page!(PositionHistoryPage, |r: &v1::PositionHistoryRecord| r
    .account_scope
    .clone());
private_history_page!(AccountLedgerPage, |r: &v1::AccountLedgerRecord| r
    .account_scope
    .clone());
private_history_page!(ConditionalOrderPage, |r: &v1::ConditionalOrderRecord| r
    .selector
    .as_ref()
    .and_then(|s| s.account_scope.clone()));
impl ValidateContract for v1::TransferHistoryPage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let account = required(self.account.as_ref(), "transfer_history.page.account")?;
        observed(self.observed_at.as_ref())?;
        if self.records.len() + self.refused_rows.len() > 1000 {
            return Err(invalid("transfer_history.records"));
        }
        for row in &self.records {
            row.validate_contract()?;
            if row.account.as_ref() != Some(account) {
                return Err(invalid("transfer_history.row.account"));
            }
        }
        for r in &self.refused_rows {
            r.validate_contract()?;
        }
        if let Some(c) = &self.continuation {
            c.validate_contract()?;
        }
        if let Some(f) = &self.freshness {
            f.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::GetApiKeyInformationRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        read_account(self.context.as_ref(), self.account.as_ref())?;
        if self.credential_generation == Some(0) {
            return Err(invalid("api_key_information.credential_generation"));
        }
        Ok(())
    }
}
impl ValidateContract for v1::ApiKeyPermissionObservation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        known_nonzero_enum::<v1::ApiKeyPermission>(
            "api_key_permission.permission",
            self.permission,
        )?;
        if let Some(v) = &self.native_permission {
            require_trimmed("api_key_permission.native_permission", v)?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::ApiKeyInformation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.account.as_ref(), "api_key_information.account")?;
        observed(self.observed_at.as_ref())?;
        for (i, p) in self.permissions.iter().enumerate() {
            p.validate_contract()?;
            if self.permissions[..i]
                .iter()
                .any(|old| old.permission == p.permission)
            {
                return Err(invalid("api_key_information.permissions"));
            }
        }
        if let Some(t) = &self.expires_at {
            t.validate_contract()?;
        }
        for id in [&self.native_status, &self.native_key_id]
            .into_iter()
            .flatten()
        {
            require_trimmed("api_key_information.native_identity", id)?;
        }
        Ok(())
    }
}
impl v1::GetSubAccountsRequest {
    pub fn query_fingerprint(&self) -> Vec<u8> {
        let mut query = self.clone();
        query.continuation = None;
        fingerprint("GetSubAccounts", &query)
    }
}
impl ValidateContract for v1::GetSubAccountsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        read_account(self.context.as_ref(), self.master_account.as_ref())?;
        page_size(self.page_size)?;
        if let Some(c) = &self.continuation {
            c.validate_contract()?;
            if c.query_fingerprint_sha256 != self.query_fingerprint() {
                return Err(invalid("sub_accounts.continuation.query"));
            }
        }
        Ok(())
    }
}
impl ValidateContract for v1::SubAccountContinuation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.query_fingerprint_sha256.len() != 32 || self.native_cursor.is_empty() {
            return Err(invalid("sub_accounts.continuation"));
        }
        Ok(())
    }
}
impl ValidateContract for v1::SubAccountRecord {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.account.as_ref(), "sub_account.account")?;
        if let Some(t) = &self.created_at {
            t.validate_contract()?;
        }
        if let Some(s) = &self.native_status {
            require_trimmed("sub_account.native_status", s)?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::SubAccountPage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let account = required(self.master_account.as_ref(), "sub_accounts.master_account")?;
        observed(self.observed_at.as_ref())?;
        if self.records.len() > 1000 {
            return Err(invalid("sub_accounts.records"));
        }
        for r in &self.records {
            r.validate_contract()?;
            if r.account.as_ref().is_none_or(|a| a.venue != account.venue) {
                return Err(invalid("sub_accounts.record.venue"));
            }
        }
        if let Some(c) = &self.continuation {
            c.validate_contract()?;
        }
        Ok(())
    }
}
macro_rules! private_result {
    ($result:ident, $module:ident, $arm:ident) => {
        impl ValidateContract for v1::$result {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                match self.outcome.as_ref() {
                    Some(v1::$module::Outcome::$arm(v)) => v.validate_contract(),
                    Some(v1::$module::Outcome::Failure(v)) => v.validate_contract(),
                    None => Err(invalid("account.result.outcome")),
                }
            }
        }
    };
}
private_result!(
    GetConditionalOrdersResult,
    get_conditional_orders_result,
    Page
);
private_result!(GetOrderHistoryResult, get_order_history_result, Page);
private_result!(GetPositionHistoryResult, get_position_history_result, Page);
private_result!(GetAccountLedgerResult, get_account_ledger_result, Page);
private_result!(GetTransferHistoryResult, get_transfer_history_result, Page);
private_result!(GetTransferLimitsResult, get_transfer_limits_result, Limits);
private_result!(
    GetApiKeyInformationResult,
    get_api_key_information_result,
    Information
);
private_result!(GetSubAccountsResult, get_sub_accounts_result, Page);
