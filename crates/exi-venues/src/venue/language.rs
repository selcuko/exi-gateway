//! The common language between EXI's core and its venues.
//!
//! The call a venue executes, the reply it returns, the outcome the core reads,
//! who is asking and until when, and the problem constructors every venue
//! shares. Nothing here performs I/O or names a venue.

use tokio::time::Instant;

use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};

use crate::rest_authority::AuthenticatedTransportCallOrigin;

pub const EXECUTION_ERROR_BASE: u32 = 7_300;
/// EXI postponed its own request on its own rate estimate; the venue was not
/// called and reported nothing.
pub const EXI_POSTPONED_ERROR_ID: u32 = EXECUTION_ERROR_BASE + 8;

/// Why a request provably produced no venue effect: EXI never sent it, or the
/// venue refused it before applying it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NonApplicationKind {
    TransportNotSent,
    DispatchAdmissionRefused,
    VenueRateRejected,
    VenueClockRejected,
}

#[derive(Debug, Clone)]
pub enum ExecutionCall {
    PlaceOrder(v1::PlaceOrderRequest),
    CancelOrder(v1::CancelOrderRequest),
    EditOrder(v1::EditOrderRequest),
    GetDerivativesConfiguration(v1::GetDerivativesConfigurationRequest),
    SetLeverage(v1::SetLeverageRequest),
    SetMarginModel(v1::SetMarginModelRequest),
    CancelAllOrders(v1::CancelAllOrdersRequest),
    CancelReplaceOrder(v1::CancelReplaceOrderRequest),
    GetOrder(v1::GetOrderRequest),
    GetOpenOrders(v1::GetOpenOrdersRequest),
    GetAccountSnapshot(v1::GetAccountSnapshotRequest),
    GetBalances(v1::GetBalancesRequest),
    GetPositions(v1::GetPositionsRequest),
    GetFills(v1::GetFillsRequest),
    GetFundingIncome(v1::GetFundingIncomeRequest),
    GetFeeRates(v1::GetFeeRatesRequest),
    GetLeverageBrackets(v1::GetLeverageBracketsRequest),
    Transfer(v1::TransferRequest),
    GetTransfer(v1::GetTransferRequest),
    GetExternalTransfers(v1::GetExternalTransfersRequest),
    MutateLoan(v1::LoanMutationRequest),
    GetBorrowCapacity(v1::GetBorrowCapacityRequest),
    GetBorrowInterest(v1::GetBorrowInterestRequest),
    GetNextBorrowRate(v1::GetNextBorrowRateRequest),
    PlaceBatchOrders(v1::PlaceBatchOrdersRequest),
    CancelBatchOrders(v1::CancelBatchOrdersRequest),
    EditBatchOrders(v1::EditBatchOrdersRequest),
    PlaceConditionalOrder(v1::PlaceConditionalOrderRequest),
    EditConditionalOrder(v1::EditConditionalOrderRequest),
    CancelConditionalOrder(v1::CancelConditionalOrderRequest),
    GetConditionalOrders(v1::GetConditionalOrdersRequest),
    GetOrderHistory(v1::GetOrderHistoryRequest),
    GetPositionHistory(v1::GetPositionHistoryRequest),
    GetAccountLedger(v1::GetAccountLedgerRequest),
    GetTransferHistory(v1::GetTransferHistoryRequest),
    GetTransferLimits(v1::GetTransferLimitsRequest),
    GetApiKeyInformation(v1::GetApiKeyInformationRequest),
    GetSubAccounts(v1::GetSubAccountsRequest),
}

#[derive(Debug, Clone)]
pub enum ExecutionReply {
    PlaceOrder(v1::PlaceOrderResult),
    CancelOrder(v1::CancelOrderResult),
    EditOrder(v1::EditOrderResult),
    GetDerivativesConfiguration(v1::DerivativesConfigurationResult),
    SetLeverage(v1::DerivativesConfigurationResult),
    SetMarginModel(v1::DerivativesConfigurationResult),
    CancelAllOrders(v1::CancelAllOrdersResult),
    CancelReplaceOrder(v1::CancelReplaceOrderResult),
    GetOrder(v1::GetOrderResult),
    GetOpenOrders(v1::GetOpenOrdersResult),
    GetAccountSnapshot(v1::GetAccountSnapshotResult),
    GetBalances(v1::GetBalancesResult),
    GetPositions(v1::GetPositionsResult),
    GetFills(v1::GetFillsResult),
    GetFundingIncome(v1::GetFundingIncomeResult),
    GetFeeRates(v1::GetFeeRatesResult),
    GetLeverageBrackets(v1::GetLeverageBracketsResult),
    Transfer(v1::TransferResult),
    GetTransfer(v1::GetTransferResult),
    GetExternalTransfers(v1::GetExternalTransfersResult),
    MutateLoan(v1::LoanMutationResult),
    GetBorrowCapacity(v1::GetBorrowCapacityResult),
    GetBorrowInterest(v1::GetBorrowInterestResult),
    GetNextBorrowRate(v1::GetNextBorrowRateResult),
    PlaceBatchOrders(v1::PlaceBatchOrdersResult),
    CancelBatchOrders(v1::CancelBatchOrdersResult),
    EditBatchOrders(v1::EditBatchOrdersResult),
    PlaceConditionalOrder(v1::PlaceConditionalOrderResult),
    EditConditionalOrder(v1::EditConditionalOrderResult),
    CancelConditionalOrder(v1::CancelConditionalOrderResult),
    GetConditionalOrders(v1::GetConditionalOrdersResult),
    GetOrderHistory(v1::GetOrderHistoryResult),
    GetPositionHistory(v1::GetPositionHistoryResult),
    GetAccountLedger(v1::GetAccountLedgerResult),
    GetTransferHistory(v1::GetTransferHistoryResult),
    GetTransferLimits(v1::GetTransferLimitsResult),
    GetApiKeyInformation(v1::GetApiKeyInformationResult),
    GetSubAccounts(v1::GetSubAccountsResult),
}

pub enum VenueExecutionOutcome {
    Definitive(Box<ExecutionReply>),
    RetryableNotApplied {
        failure: Box<v1::OperationFailure>,
        kind: NonApplicationKind,
    },
    /// The venue could not be reached and no reply arrived. The movement or
    /// order fact stays as it was recorded; nothing is fabricated, and no
    /// `INDETERMINATE` outcome exists in the contract to carry it.
    Unavailable {
        problem: Box<v1::Problem>,
    },
}

impl ExecutionCall {
    /// Existing single-order preflights for native composite commands. These
    /// calls are inspected only; dispatch remains one native command.
    pub fn order_preflight_calls(&self) -> Vec<Self> {
        match self {
            Self::PlaceBatchOrders(r) => r
                .items
                .iter()
                .filter_map(|i| i.request.clone().map(Self::PlaceOrder))
                .collect(),
            Self::CancelBatchOrders(r) => r
                .items
                .iter()
                .filter_map(|i| i.request.clone().map(Self::CancelOrder))
                .collect(),
            Self::EditBatchOrders(r) => r
                .items
                .iter()
                .filter_map(|i| i.request.clone().map(Self::EditOrder))
                .collect(),
            Self::PlaceConditionalOrder(r) => {
                let Some(spec) = &r.specification else {
                    return Vec::new();
                };
                let legs = match &spec.form {
                    Some(v1::conditional_order_specification::Form::Linked(group)) => &group.legs,
                    _ => &spec.triggered_legs,
                };
                let mut calls: Vec<_> = legs
                    .iter()
                    .filter_map(|l| l.order.clone().map(Self::PlaceOrder))
                    .collect();
                if let Some(v1::conditional_order_specification::Form::PriceTrigger(trigger)) =
                    &spec.form
                {
                    if let Some(Self::PlaceOrder(order)) = calls.first() {
                        let mut check = order.clone();
                        check.price = trigger.price.clone();
                        calls.push(Self::PlaceOrder(check));
                    }
                }
                calls
            }
            Self::EditConditionalOrder(r) => {
                let mut calls = r
                    .selector
                    .as_ref()
                    .map(|selector| {
                        let edit = r.edit.as_ref();
                        Self::EditOrder(v1::EditOrderRequest {
                            mutation: r.mutation.clone(),
                            order: Some(conditional_order_selector(selector)),
                            price: edit.and_then(|e| e.price.clone()),
                            quantity: edit.and_then(|e| e.size.as_ref()).and_then(|s| {
                                match &s.size {
                                    Some(v1::order_size::Size::BaseQuantity(q)) => Some(q.clone()),
                                    _ => None,
                                }
                            }),
                            read_back: false,
                        })
                    })
                    .into_iter()
                    .collect::<Vec<_>>();
                if let Some(trigger) = r.edit.as_ref().and_then(|e| e.price_trigger.as_ref()) {
                    if let Some(Self::EditOrder(order)) = calls.first() {
                        let mut check = order.clone();
                        check.price = trigger.price.clone();
                        calls.push(Self::EditOrder(check));
                    }
                }
                calls
            }
            Self::CancelConditionalOrder(r) => r
                .selector
                .as_ref()
                .map(|selector| {
                    Self::CancelOrder(v1::CancelOrderRequest {
                        mutation: r.mutation.clone(),
                        order: Some(conditional_order_selector(selector)),
                    })
                })
                .into_iter()
                .collect(),
            _ => Vec::new(),
        }
    }

    pub fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self {
            Self::PlaceBatchOrders(v) => v.validate_contract(),
            Self::CancelBatchOrders(v) => v.validate_contract(),
            Self::EditBatchOrders(v) => v.validate_contract(),
            Self::PlaceConditionalOrder(v) => v.validate_contract(),
            Self::EditConditionalOrder(v) => v.validate_contract(),
            Self::CancelConditionalOrder(v) => v.validate_contract(),
            Self::GetConditionalOrders(v) => v.validate_contract(),
            Self::GetOrderHistory(v) => v.validate_contract(),
            Self::GetPositionHistory(v) => v.validate_contract(),
            Self::GetAccountLedger(v) => v.validate_contract(),
            Self::GetTransferHistory(v) => v.validate_contract(),
            Self::GetTransferLimits(v) => v.validate_contract(),
            Self::GetApiKeyInformation(v) => v.validate_contract(),
            Self::GetSubAccounts(v) => v.validate_contract(),

            Self::PlaceOrder(value) => value.validate_contract(),
            Self::CancelOrder(value) => value.validate_contract(),
            Self::EditOrder(value) => value.validate_contract(),
            Self::GetDerivativesConfiguration(value) => value.validate_contract(),
            Self::SetLeverage(value) => value.validate_contract(),
            Self::SetMarginModel(value) => value.validate_contract(),
            Self::CancelAllOrders(value) => value.validate_contract(),
            Self::CancelReplaceOrder(value) => value.validate_contract(),
            Self::GetOrder(value) => value.validate_contract(),
            Self::GetOpenOrders(value) => value.validate_contract(),
            Self::GetAccountSnapshot(value) => value.validate_contract(),
            Self::GetBalances(value) => value.validate_contract(),
            Self::GetPositions(value) => value.validate_contract(),
            Self::GetFills(value) => value.validate_contract(),
            Self::GetFundingIncome(value) => value.validate_contract(),
            Self::GetFeeRates(value) => value.validate_contract(),
            Self::GetLeverageBrackets(value) => value.validate_contract(),
            Self::Transfer(value) => value.validate_contract(),
            Self::GetTransfer(value) => value.validate_contract(),
            Self::GetExternalTransfers(value) => value.validate_contract(),
            Self::MutateLoan(value) => value.validate_contract(),
            Self::GetBorrowCapacity(value) => value.validate_contract(),
            Self::GetBorrowInterest(value) => value.validate_contract(),
            Self::GetNextBorrowRate(value) => value.validate_contract(),
        }
    }

    pub const fn operation(&self) -> v1::ExecutionOperation {
        match self {
            Self::PlaceBatchOrders(_) => v1::ExecutionOperation::PlaceBatchOrders,
            Self::CancelBatchOrders(_) => v1::ExecutionOperation::CancelBatchOrders,
            Self::EditBatchOrders(_) => v1::ExecutionOperation::EditBatchOrders,
            Self::PlaceConditionalOrder(_) => v1::ExecutionOperation::PlaceConditionalOrder,
            Self::EditConditionalOrder(_) => v1::ExecutionOperation::EditConditionalOrder,
            Self::CancelConditionalOrder(_) => v1::ExecutionOperation::CancelConditionalOrder,
            Self::GetConditionalOrders(_) => v1::ExecutionOperation::ConditionalOrders,
            Self::GetOrderHistory(_) => v1::ExecutionOperation::OrderHistory,
            Self::GetPositionHistory(_) => v1::ExecutionOperation::PositionHistory,
            Self::GetAccountLedger(_) => v1::ExecutionOperation::AccountLedger,
            Self::GetTransferHistory(_) => v1::ExecutionOperation::TransferHistory,
            Self::GetTransferLimits(_) => v1::ExecutionOperation::TransferLimits,
            Self::GetApiKeyInformation(_) => v1::ExecutionOperation::ApiKeyInformation,
            Self::GetSubAccounts(_) => v1::ExecutionOperation::SubAccounts,

            Self::PlaceOrder(_) => v1::ExecutionOperation::PlaceOrder,
            Self::CancelOrder(_) => v1::ExecutionOperation::CancelOrder,
            Self::EditOrder(_) => v1::ExecutionOperation::EditOrder,
            Self::GetDerivativesConfiguration(_) => {
                v1::ExecutionOperation::DerivativesConfiguration
            }
            Self::SetLeverage(_) => v1::ExecutionOperation::SetLeverage,
            Self::SetMarginModel(_) => v1::ExecutionOperation::SetMarginModel,
            Self::CancelAllOrders(_) => v1::ExecutionOperation::CancelAllOrders,
            Self::CancelReplaceOrder(_) => v1::ExecutionOperation::CancelReplaceOrder,
            Self::GetOrder(_) => v1::ExecutionOperation::QueryOrder,
            Self::GetOpenOrders(_) => v1::ExecutionOperation::ListOpenOrders,
            Self::GetAccountSnapshot(_) => v1::ExecutionOperation::AccountSnapshot,
            Self::GetBalances(_) => v1::ExecutionOperation::Balances,
            Self::GetPositions(_) => v1::ExecutionOperation::Positions,
            Self::GetFills(_) => v1::ExecutionOperation::Fills,
            Self::GetFundingIncome(_) => v1::ExecutionOperation::FundingIncome,
            Self::GetFeeRates(_) => v1::ExecutionOperation::FeeRates,
            Self::GetLeverageBrackets(_) => v1::ExecutionOperation::LeverageBrackets,
            Self::Transfer(_) => v1::ExecutionOperation::Transfer,
            Self::GetTransfer(_) => v1::ExecutionOperation::TransferQuery,
            Self::GetExternalTransfers(_) => v1::ExecutionOperation::ExternalTransferHistory,
            Self::MutateLoan(_) => v1::ExecutionOperation::LoanMutation,
            Self::GetBorrowCapacity(_) => v1::ExecutionOperation::BorrowCapacity,
            Self::GetBorrowInterest(_) => v1::ExecutionOperation::BorrowInterest,
            Self::GetNextBorrowRate(_) => v1::ExecutionOperation::BorrowInterest,
        }
    }

    pub fn account(&self) -> &v1::AccountIdentity {
        match self {
            Self::PlaceBatchOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::CancelBatchOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::EditBatchOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::PlaceConditionalOrder(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::EditConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.account_scope.as_ref())
                .and_then(|s| s.account.as_ref()),
            Self::CancelConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.account_scope.as_ref())
                .and_then(|s| s.account.as_ref()),
            Self::GetConditionalOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::GetOrderHistory(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::GetPositionHistory(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::GetAccountLedger(request) => request
                .account_scope
                .as_ref()
                .and_then(|s| s.account.as_ref()),
            Self::GetTransferHistory(request) => request.account.as_ref(),
            Self::GetTransferLimits(request) => request.account.as_ref(),
            Self::GetApiKeyInformation(request) => request.account.as_ref(),
            Self::GetSubAccounts(request) => request.master_account.as_ref(),

            Self::PlaceOrder(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::CancelOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref())
                .and_then(|v| v.account.as_ref()),
            Self::EditOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref())
                .and_then(|v| v.account.as_ref()),
            Self::GetDerivativesConfiguration(request) => request
                .account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
            Self::SetLeverage(request) => request
                .account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
            Self::SetMarginModel(request) => request
                .account_scope
                .as_ref()
                .and_then(|scope| scope.account.as_ref()),
            Self::CancelAllOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::CancelReplaceOrder(request) => request
                .canceled_order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref())
                .and_then(|v| v.account.as_ref()),
            Self::GetOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref())
                .and_then(|v| v.account.as_ref()),
            Self::GetOpenOrders(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetAccountSnapshot(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetBalances(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetPositions(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetFills(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetFundingIncome(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetFeeRates(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetLeverageBrackets(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::Transfer(request) => request.account.as_ref(),
            Self::GetTransfer(request) => request.account.as_ref(),
            Self::GetExternalTransfers(request) => request.account.as_ref(),
            Self::MutateLoan(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetBorrowCapacity(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetBorrowInterest(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
            Self::GetNextBorrowRate(request) => request
                .account_scope
                .as_ref()
                .and_then(|v| v.account.as_ref()),
        }
        .expect("validated execution call has an account")
    }

    /// Replaces the call's account with EXI's account for the venue, so a
    /// request that named the account by venue alone is sent, recorded and
    /// answered under EXI's account UID.
    pub fn bind_account(&mut self, account: &v1::AccountIdentity) {
        let slot = match self {
            Self::PlaceBatchOrders(request) => {
                for item in &mut request.items {
                    if let Some(inner) = &mut item.request {
                        if let Some(scope) = &mut inner.account_scope {
                            scope.account = Some(account.clone());
                        }
                    }
                }
                request.account_scope.as_mut()
            }
            Self::CancelBatchOrders(request) => {
                for item in &mut request.items {
                    if let Some(inner) = &mut item.request {
                        if let Some(scope) =
                            inner.order.as_mut().and_then(|s| s.account_scope.as_mut())
                        {
                            scope.account = Some(account.clone());
                        }
                    }
                }
                request.account_scope.as_mut()
            }
            Self::EditBatchOrders(request) => {
                for item in &mut request.items {
                    if let Some(inner) = &mut item.request {
                        if let Some(scope) =
                            inner.order.as_mut().and_then(|s| s.account_scope.as_mut())
                        {
                            scope.account = Some(account.clone());
                        }
                    }
                }
                request.account_scope.as_mut()
            }
            Self::PlaceConditionalOrder(request) => {
                if let Some(spec) = &mut request.specification {
                    let rows = match spec.form.as_mut() {
                        Some(v1::conditional_order_specification::Form::Linked(g)) => &mut g.legs,
                        _ => &mut spec.triggered_legs,
                    };
                    for leg in rows {
                        if let Some(scope) =
                            leg.order.as_mut().and_then(|o| o.account_scope.as_mut())
                        {
                            scope.account = Some(account.clone());
                        }
                    }
                }
                request.account_scope.as_mut()
            }
            Self::EditConditionalOrder(request) => request
                .selector
                .as_mut()
                .and_then(|s| s.account_scope.as_mut()),
            Self::CancelConditionalOrder(request) => request
                .selector
                .as_mut()
                .and_then(|s| s.account_scope.as_mut()),
            Self::GetConditionalOrders(request) => request.account_scope.as_mut(),
            Self::GetOrderHistory(request) => request.account_scope.as_mut(),
            Self::GetPositionHistory(request) => request.account_scope.as_mut(),
            Self::GetAccountLedger(request) => request.account_scope.as_mut(),
            Self::GetTransferHistory(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::GetTransferLimits(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::GetApiKeyInformation(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::GetSubAccounts(request) => {
                request.master_account = Some(account.clone());
                return;
            }

            Self::PlaceOrder(request) => request.account_scope.as_mut(),
            Self::CancelOrder(request) => request
                .order
                .as_mut()
                .and_then(|v| v.account_scope.as_mut()),
            Self::EditOrder(request) => request
                .order
                .as_mut()
                .and_then(|v| v.account_scope.as_mut()),
            Self::GetDerivativesConfiguration(request) => request.account_scope.as_mut(),
            Self::SetLeverage(request) => request.account_scope.as_mut(),
            Self::SetMarginModel(request) => request.account_scope.as_mut(),
            Self::CancelAllOrders(request) => request.account_scope.as_mut(),
            Self::CancelReplaceOrder(request) => request
                .canceled_order
                .as_mut()
                .and_then(|v| v.account_scope.as_mut()),
            Self::GetOrder(request) => request
                .order
                .as_mut()
                .and_then(|v| v.account_scope.as_mut()),
            Self::GetOpenOrders(request) => request.account_scope.as_mut(),
            Self::GetAccountSnapshot(request) => request.account_scope.as_mut(),
            Self::GetBalances(request) => request.account_scope.as_mut(),
            Self::GetPositions(request) => request.account_scope.as_mut(),
            Self::GetFills(request) => request.account_scope.as_mut(),
            Self::GetFundingIncome(request) => request.account_scope.as_mut(),
            Self::GetFeeRates(request) => request.account_scope.as_mut(),
            Self::GetLeverageBrackets(request) => request.account_scope.as_mut(),
            Self::Transfer(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::GetTransfer(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::GetExternalTransfers(request) => {
                request.account = Some(account.clone());
                return;
            }
            Self::MutateLoan(request) => request.account_scope.as_mut(),
            Self::GetBorrowCapacity(request) => request.account_scope.as_mut(),
            Self::GetBorrowInterest(request) => request.account_scope.as_mut(),
            Self::GetNextBorrowRate(request) => request.account_scope.as_mut(),
        };
        if let Some(scope) = slot {
            scope.account = Some(account.clone());
        }
    }

    pub fn market_type(&self) -> Option<i32> {
        match self {
            Self::PlaceBatchOrders(request) => request
                .items
                .first()
                .and_then(|i| i.request.as_ref())
                .and_then(|r| r.instrument.as_ref())
                .map(|i| i.market_type),
            Self::CancelBatchOrders(request) => request
                .items
                .first()
                .and_then(|i| i.request.as_ref())
                .and_then(|r| r.order.as_ref())
                .and_then(|s| s.instrument.as_ref())
                .map(|i| i.market_type),
            Self::EditBatchOrders(request) => request
                .items
                .first()
                .and_then(|i| i.request.as_ref())
                .and_then(|r| r.order.as_ref())
                .and_then(|s| s.instrument.as_ref())
                .map(|i| i.market_type),
            Self::PlaceConditionalOrder(request) => request
                .instrument
                .as_ref()
                .map(|i| i.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|s| wallet_market(s.wallet))
                }),
            Self::EditConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.instrument.as_ref())
                .map(|i| i.market_type),
            Self::CancelConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.instrument.as_ref())
                .map(|i| i.market_type),
            Self::GetConditionalOrders(request) => request
                .instrument
                .as_ref()
                .map(|i| i.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|s| wallet_market(s.wallet))
                }),
            Self::GetOrderHistory(request) => request
                .instrument
                .as_ref()
                .map(|i| i.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|s| wallet_market(s.wallet))
                }),
            Self::GetPositionHistory(request) => request
                .instrument
                .as_ref()
                .map(|i| i.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|s| wallet_market(s.wallet))
                }),
            Self::GetAccountLedger(request) => request
                .instrument
                .as_ref()
                .map(|i| i.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|s| wallet_market(s.wallet))
                }),
            Self::GetTransferHistory(_) => None,
            Self::GetTransferLimits(_) => None,
            Self::GetApiKeyInformation(_) => None,
            Self::GetSubAccounts(_) => None,

            Self::PlaceOrder(request) => request.instrument.as_ref().map(|v| v.market_type),
            Self::CancelOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.instrument.as_ref())
                .map(|v| v.market_type),
            Self::EditOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.instrument.as_ref())
                .map(|v| v.market_type),
            Self::GetDerivativesConfiguration(_)
            | Self::SetLeverage(_)
            | Self::SetMarginModel(_) => Some(v1::MarketType::Futures as i32),
            Self::CancelAllOrders(request) => request.instrument.as_ref().map(|v| v.market_type),
            Self::CancelReplaceOrder(request) => request
                .canceled_order
                .as_ref()
                .and_then(|v| v.instrument.as_ref())
                .map(|v| v.market_type),
            Self::GetOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.instrument.as_ref())
                .map(|v| v.market_type),
            Self::GetOpenOrders(request) => request
                .instrument
                .as_ref()
                .map(|v| v.market_type)
                .or_else(|| {
                    request
                        .account_scope
                        .as_ref()
                        .map(|v| wallet_market(v.wallet))
                }),
            Self::GetAccountSnapshot(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::GetBalances(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::GetPositions(request) => request
                .instrument
                .as_ref()
                .map(|v| v.market_type)
                .or(Some(v1::MarketType::Futures as i32)),
            Self::GetFills(request) => request.instrument.as_ref().map(|v| v.market_type),
            Self::GetFundingIncome(_) => Some(v1::MarketType::Futures as i32),
            Self::GetFeeRates(request) => request.instrument.as_ref().map(|v| v.market_type),
            Self::GetLeverageBrackets(request) => {
                request.instrument.as_ref().map(|v| v.market_type)
            }
            Self::MutateLoan(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::GetBorrowCapacity(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::GetBorrowInterest(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::GetNextBorrowRate(request) => request
                .account_scope
                .as_ref()
                .map(|v| wallet_market(v.wallet)),
            Self::Transfer(request) => Some(transfer_market(
                request.source_wallet,
                request.destination_wallet,
            )),
            Self::GetTransfer(_) | Self::GetExternalTransfers(_) => None,
        }
    }

    /// Every wallet the call names. A wallet the venue does not declare is
    /// refused before any venue contact.
    pub fn wallets(&self) -> Vec<i32> {
        let scope = match self {
            Self::PlaceBatchOrders(request) => request.account_scope.as_ref(),
            Self::CancelBatchOrders(request) => request.account_scope.as_ref(),
            Self::EditBatchOrders(request) => request.account_scope.as_ref(),
            Self::PlaceConditionalOrder(request) => request.account_scope.as_ref(),
            Self::EditConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.account_scope.as_ref()),
            Self::CancelConditionalOrder(request) => request
                .selector
                .as_ref()
                .and_then(|s| s.account_scope.as_ref()),
            Self::GetConditionalOrders(request) => request.account_scope.as_ref(),
            Self::GetOrderHistory(request) => request.account_scope.as_ref(),
            Self::GetPositionHistory(request) => request.account_scope.as_ref(),
            Self::GetAccountLedger(request) => request.account_scope.as_ref(),
            Self::GetTransferHistory(request) => {
                return vec![request.source_wallet, request.destination_wallet];
            }
            Self::GetTransferLimits(request) => {
                return vec![request.source_wallet, request.destination_wallet];
            }
            Self::GetApiKeyInformation(_) => None,
            Self::GetSubAccounts(_) => None,

            Self::PlaceOrder(request) => request.account_scope.as_ref(),
            Self::CancelOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref()),
            Self::EditOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref()),
            Self::GetDerivativesConfiguration(request) => request.account_scope.as_ref(),
            Self::SetLeverage(request) => request.account_scope.as_ref(),
            Self::SetMarginModel(request) => request.account_scope.as_ref(),
            Self::CancelAllOrders(request) => request.account_scope.as_ref(),
            Self::CancelReplaceOrder(request) => request
                .canceled_order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref()),
            Self::GetOrder(request) => request
                .order
                .as_ref()
                .and_then(|v| v.account_scope.as_ref()),
            Self::GetOpenOrders(request) => request.account_scope.as_ref(),
            Self::GetAccountSnapshot(request) => request.account_scope.as_ref(),
            Self::GetBalances(request) => request.account_scope.as_ref(),
            Self::GetPositions(request) => request.account_scope.as_ref(),
            Self::GetFills(request) => request.account_scope.as_ref(),
            Self::GetFundingIncome(request) => request.account_scope.as_ref(),
            Self::GetFeeRates(request) => request.account_scope.as_ref(),
            Self::GetLeverageBrackets(request) => request.account_scope.as_ref(),
            Self::MutateLoan(request) => request.account_scope.as_ref(),
            Self::GetBorrowCapacity(request) => request.account_scope.as_ref(),
            Self::GetBorrowInterest(request) => request.account_scope.as_ref(),
            Self::GetNextBorrowRate(request) => request.account_scope.as_ref(),
            Self::Transfer(request) => {
                return vec![request.source_wallet, request.destination_wallet];
            }
            Self::GetTransfer(_) | Self::GetExternalTransfers(_) => None,
        };
        scope.map(|scope| scope.wallet).into_iter().collect()
    }

    pub fn mutation(&self) -> Option<&v1::MutationIdentity> {
        match self {
            Self::PlaceBatchOrders(request) => request.mutation.as_ref(),
            Self::CancelBatchOrders(request) => request.mutation.as_ref(),
            Self::EditBatchOrders(request) => request.mutation.as_ref(),
            Self::PlaceConditionalOrder(request) => request.mutation.as_ref(),
            Self::EditConditionalOrder(request) => request.mutation.as_ref(),
            Self::CancelConditionalOrder(request) => request.mutation.as_ref(),

            Self::PlaceOrder(request) => request.mutation.as_ref(),
            Self::CancelOrder(request) => request.mutation.as_ref(),
            Self::EditOrder(request) => request.mutation.as_ref(),
            Self::SetLeverage(request) => request.mutation.as_ref(),
            Self::SetMarginModel(request) => request.mutation.as_ref(),
            Self::CancelAllOrders(request) => request.mutation.as_ref(),
            Self::CancelReplaceOrder(request) => request.mutation.as_ref(),
            Self::Transfer(request) => request.mutation.as_ref(),
            Self::MutateLoan(request) => request.mutation.as_ref(),
            _ => None,
        }
    }

    /// The admitted caller context, retained by any reads the venue operation
    /// needs. EXI-owned account correction has no consumer context.
    pub fn execution_context(&self) -> Option<&v1::ExecutionContext> {
        if let Some(mutation) = self.mutation() {
            return mutation.context.as_deref();
        }
        let read = match self {
            Self::GetConditionalOrders(request) => request.context.as_ref(),
            Self::GetOrderHistory(request) => request.context.as_ref(),
            Self::GetPositionHistory(request) => request.context.as_ref(),
            Self::GetAccountLedger(request) => request.context.as_ref(),
            Self::GetTransferHistory(request) => request.context.as_ref(),
            Self::GetTransferLimits(request) => request.context.as_ref(),
            Self::GetApiKeyInformation(request) => request.context.as_ref(),
            Self::GetSubAccounts(request) => request.context.as_ref(),

            Self::GetOrder(request) => request.context.as_ref(),
            Self::GetDerivativesConfiguration(request) => request.context.as_ref(),
            Self::GetOpenOrders(request) => request.context.as_ref(),
            Self::GetAccountSnapshot(request) => request.context.as_ref(),
            Self::GetBalances(request) => request.context.as_ref(),
            Self::GetPositions(request) => request.context.as_ref(),
            Self::GetFills(request) => request.context.as_ref(),
            Self::GetFundingIncome(request) => request.context.as_ref(),
            Self::GetFeeRates(request) => request.context.as_ref(),
            Self::GetLeverageBrackets(request) => request.context.as_ref(),
            Self::GetTransfer(request) => request.context.as_ref(),
            Self::GetExternalTransfers(request) => request.context.as_ref(),
            Self::GetBorrowCapacity(request) => request.context.as_ref(),
            Self::GetBorrowInterest(request) => request.context.as_ref(),
            Self::GetNextBorrowRate(request) => request.context.as_ref(),
            _ => None,
        };
        read.and_then(|context| context.context.as_deref())
    }

    /// The caller command id of a mutation, or `None` for a read. It correlates
    /// order actions; it creates no durable command entity.
    pub fn command_id(&self) -> Option<&str> {
        self.mutation().map(|mutation| mutation.command_id.as_str())
    }

    /// The (account scope, instrument) an order leg's tick/step grid is keyed
    /// by, or `None` for a call that carries no order leg. One definition,
    /// shared by the send-time grid backstop and the demand-driven capture that
    /// feeds it, so the pair that gets captured is by construction the pair the
    /// backstop then looks up.
    pub fn grid_leg_scope(&self) -> Option<(&v1::ExecutionAccountScope, &v1::InstrumentIdentity)> {
        match self {
            Self::PlaceOrder(request) => request
                .account_scope
                .as_ref()
                .zip(request.instrument.as_ref()),
            Self::CancelReplaceOrder(request) => {
                let selector = request.canceled_order.as_ref()?;
                selector
                    .account_scope
                    .as_ref()
                    .zip(selector.instrument.as_ref())
            }
            Self::EditOrder(request) => {
                let selector = request.order.as_ref()?;
                selector
                    .account_scope
                    .as_ref()
                    .zip(selector.instrument.as_ref())
            }
            _ => None,
        }
    }

    pub fn is_risk_reducing_mutation(&self) -> bool {
        matches!(
            self,
            Self::CancelOrder(_)
                | Self::CancelAllOrders(_)
                | Self::CancelBatchOrders(_)
                | Self::CancelConditionalOrder(_)
        ) || matches!(
            self,
            Self::PlaceOrder(request)
                if request.reduce_only || request.risk_reducing_exit.is_some()
        )
    }
}

pub fn unsupported_problem(detail: &str) -> v1::Problem {
    problem(
        EXECUTION_ERROR_BASE + 1,
        v1::ProblemCategory::Capability,
        "execution operation unsupported",
        detail,
        v1::RetryDisposition::Terminal,
    )
}

pub fn unsupported_failure(
    operation: v1::ExecutionOperation,
    detail: &str,
) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Unsupported(
            v1::UnsupportedFailure {
                operation: operation as i32,
                problem: Some(unsupported_problem(detail)),
            },
        )),
    }
}

pub fn terminal_failure(problem: v1::Problem) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Terminal(
            v1::TerminalFailure {
                problem: Some(problem),
            },
        )),
    }
}

/// The retryable failure a venue dispatch reports when it produced no venue
/// effect. There is no durable command for it to carry.
pub fn retryable_failure_with_command(problem: v1::Problem) -> v1::OperationFailure {
    retryable_failure(problem)
}

pub fn authentication_failure(problem: v1::Problem) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Authentication(
            v1::AuthenticationFailure {
                problem: Some(problem),
            },
        )),
    }
}

pub fn retryable_failure(problem: v1::Problem) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Retryable(
            v1::RetryableFailure {
                problem: Some(problem),
                retry_after: None,
            },
        )),
    }
}

pub fn throttled_failure(problem: v1::Problem, retry_after_s: u64) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::Throttled(
            v1::ThrottledFailure {
                problem: Some(problem),
                retry_after: Some(v1::Duration {
                    duration_value: retry_after_s.max(1),
                    unit: v1::TimeUnit::Seconds as i32,
                }),
            },
        )),
    }
}

pub fn not_found_failure(detail: &str) -> v1::OperationFailure {
    v1::OperationFailure {
        failure: Some(v1::operation_failure::Failure::NotFound(
            v1::NotFoundFailure {
                problem: Some(problem(
                    EXECUTION_ERROR_BASE + 7,
                    v1::ProblemCategory::InvalidArgument,
                    "execution record not found",
                    detail,
                    v1::RetryDisposition::Terminal,
                )),

                observed_at: None,
            },
        )),
    }
}

pub fn invalid_problem(detail: &str) -> v1::Problem {
    problem(
        EXECUTION_ERROR_BASE + 2,
        v1::ProblemCategory::InvalidArgument,
        "invalid execution request",
        detail,
        v1::RetryDisposition::Terminal,
    )
}

pub fn upstream_problem(detail: &str, disposition: v1::RetryDisposition) -> v1::Problem {
    problem(
        EXECUTION_ERROR_BASE + 3,
        v1::ProblemCategory::Upstream,
        "exchange operation failed",
        detail,
        disposition,
    )
}

/// EXI's own postponement of its own work, never an exchange failure.
pub fn exi_postponed_problem(retry_after: std::time::Duration) -> v1::Problem {
    let mut postponed = problem(
        EXI_POSTPONED_ERROR_ID,
        v1::ProblemCategory::RateLimit,
        "EXI postponed its own request",
        "EXI's estimate of the venue's request limit postponed this request; the venue was not called",
        v1::RetryDisposition::Retryable,
    );
    postponed.retry_after = Some(Box::new(v1::Duration {
        duration_value: retry_after.as_secs().max(1),
        unit: v1::TimeUnit::Seconds as i32,
    }));
    postponed
}

/// A venue's acceptance of a placement that states only the order's identity:
/// no state and no quantities are reported.
pub fn placement_acknowledgement(
    request: &v1::PlaceOrderRequest,
    client_order_id: String,
    exchange_order_id: String,
    venue_status: Option<&str>,
    source_time: Option<v1::Timestamp>,
    observed_at_ms: i64,
) -> Result<v1::OrderAcknowledgement, ContractValidationError> {
    let acknowledgement = v1::OrderAcknowledgement {
        order: Some(v1::OrderReference {
            account_scope: request.account_scope.clone(),
            instrument: request.instrument.clone(),
            client_order_id: Some(client_order_id),
            exchange_order_id: Some(exchange_order_id),
        }),
        venue_status: venue_status
            .filter(|status| !status.is_empty())
            .map(str::to_owned),
        observed_at: Some(crate::venue::dispatch::producer_timestamp_ms(
            observed_at_ms,
        )),
        source_time,
    };
    acknowledgement.validate_contract()?;
    Ok(acknowledgement)
}

pub fn semantic_upstream_problem(error_id: u32, title: &str, detail: &str) -> v1::Problem {
    problem(
        error_id,
        v1::ProblemCategory::Upstream,
        title,
        detail,
        v1::RetryDisposition::Terminal,
    )
}

pub fn dependency_problem(detail: &str) -> v1::Problem {
    problem(
        EXECUTION_ERROR_BASE + 6,
        v1::ProblemCategory::Dependency,
        "execution dependency unavailable",
        detail,
        v1::RetryDisposition::Retryable,
    )
}

/// The typed refusal for a fills read whose window starts before the venue's
/// history. The boundary does not move on retry, so the problem is terminal
/// and names the instrument and the first instant the venue still serves.
pub fn fills_history_refusal_problem(
    instrument: v1::InstrumentIdentity,
    oldest_retained_time: v1::Timestamp,
    detail: &str,
) -> v1::Problem {
    let mut result = problem(
        EXECUTION_ERROR_BASE + 4,
        v1::ProblemCategory::Capability,
        "fills read starts before the venue's history",
        detail,
        v1::RetryDisposition::Terminal,
    );
    result.instrument = Some(Box::new(instrument));
    result.fills_history_refusal = Some(Box::new(v1::FillsHistoryRefusal {
        reason: v1::HistoricalRefusalReason::OutsideVenueRetention as i32,
        oldest_retained_time: Some(oldest_retained_time),
    }));
    result
}

pub fn problem(
    error_id: u32,
    category: v1::ProblemCategory,
    title: &str,
    detail: &str,
    disposition: v1::RetryDisposition,
) -> v1::Problem {
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: detail.to_owned(),
        retry_disposition: disposition as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

/// Who is asking, until when, and on whose behalf.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CallScope<'a> {
    client_id: &'a str,
    deadline: Option<Instant>,
    work_origin: AuthenticatedTransportCallOrigin,
    execution_context: Option<&'a v1::ExecutionContext>,
}

impl<'a> CallScope<'a> {
    #[must_use]
    pub const fn new(client_id: &'a str, deadline: Option<Instant>) -> Self {
        Self {
            client_id,
            deadline,
            work_origin: AuthenticatedTransportCallOrigin::Consumer,
            execution_context: None,
        }
    }

    /// The same scope declared as EXI's own maintenance work. The origin's one
    /// bounded recovery lane paces it; a consumer call is never paced that way
    /// and is deferred only by an unexpired venue-issued deferral.
    #[must_use]
    pub const fn recovery(self) -> Self {
        Self {
            work_origin: AuthenticatedTransportCallOrigin::ExiRecovery,
            ..self
        }
    }

    #[must_use]
    pub const fn work_origin(self) -> AuthenticatedTransportCallOrigin {
        self.work_origin
    }

    #[must_use]
    pub const fn with_execution_context(
        self,
        execution_context: Option<&'a v1::ExecutionContext>,
    ) -> Self {
        Self {
            execution_context,
            ..self
        }
    }

    #[must_use]
    pub const fn execution_context(self) -> Option<&'a v1::ExecutionContext> {
        self.execution_context
    }

    #[must_use]
    pub const fn client_id(self) -> &'a str {
        self.client_id
    }

    #[must_use]
    pub const fn deadline(self) -> Option<Instant> {
        self.deadline
    }

    /// Every venue walk re-checks this between requests, so an abandoned call stops
    /// spending the account's REST budget instead of running to completion.
    #[must_use]
    pub fn deadline_elapsed(self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }
}

pub enum DispatchFailure {
    Operation(Box<v1::OperationFailure>),
    RetryableNotApplied {
        failure: Box<v1::OperationFailure>,
        kind: NonApplicationKind,
    },
    Ambiguous(v1::Problem),
}

#[derive(Clone, Copy)]
pub enum MutationDispatch {
    RiskIncreasing,
    RiskReducing,
}

impl DispatchFailure {
    pub fn operation(failure: v1::OperationFailure) -> Self {
        Self::Operation(Box::new(failure))
    }

    pub fn retryable_not_applied(failure: v1::OperationFailure, kind: NonApplicationKind) -> Self {
        Self::RetryableNotApplied {
            failure: Box::new(failure),
            kind,
        }
    }
}

fn wallet_market(wallet: i32) -> i32 {
    match v1::WalletKind::try_from(wallet).unwrap_or_default() {
        // Funding holds deposits and settles the spot leg of every venue transfer.
        v1::WalletKind::Spot | v1::WalletKind::CrossMargin | v1::WalletKind::Funding => {
            v1::MarketType::Spot as i32
        }
        _ => v1::MarketType::Futures as i32,
    }
}

fn transfer_market(source: i32, destination: i32) -> i32 {
    if wallet_market(source) == v1::MarketType::Futures as i32
        || wallet_market(destination) == v1::MarketType::Futures as i32
    {
        v1::MarketType::Futures as i32
    } else {
        v1::MarketType::Spot as i32
    }
}

pub fn conditional_order_selector(s: &v1::ConditionalOrderSelector) -> v1::OrderSelector {
    v1::OrderSelector {
        account_scope: s.account_scope.clone(),
        instrument: s.instrument.clone(),
        order_id: s.id.as_ref().map(|id| match id {
            v1::conditional_order_selector::Id::NativeConditionalId(id) => {
                v1::order_selector::OrderId::ExchangeOrderId(id.clone())
            }
            v1::conditional_order_selector::Id::ClientConditionalId(id) => {
                v1::order_selector::OrderId::ClientOrderId(id.clone())
            }
        }),
    }
}
