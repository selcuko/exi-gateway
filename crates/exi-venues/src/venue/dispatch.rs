//! The dispatch support every venue's execution shares.
//!
//! The failure classes and their problem ids, the reply builders, the
//! bounded-history classification, the order-id cache and the time helpers.
//! Nothing here names a venue.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

use exi_contract::v1;
use exi_contract::ValidateContract;

use crate::rest_authority::RestAuthorityError;
use crate::venue::catalog::{
    catalog_not_discovered_problem, CatalogNotRead, CATALOG_NOT_DISCOVERED_ERROR_ID,
};
use crate::venue::declaration::{ClientOrderIdRule, ClientOrderIdViolation};
use crate::venue::error_chain;
use crate::venue::language::{
    authentication_failure, dependency_problem, exi_postponed_problem, invalid_problem,
    not_found_failure, problem, retryable_failure, retryable_failure_with_command,
    semantic_upstream_problem, terminal_failure, throttled_failure, upstream_problem,
    DispatchFailure, ExecutionCall, ExecutionReply, MutationDispatch, NonApplicationKind,
    VenueExecutionOutcome,
};

pub const MAX_RETIRED_ORDER_IDS: usize = 4_096;

// Digest-repeat convergence budget: must exceed 2 so one mid-read mutation costs an extra pass rather than failing the round.
// Held inside PRIVATE_RECONCILIATION_RETRY_INTERVAL so a recovery walk never outlives the round that would replace it.
pub const FILTER_VIOLATION_ERROR_ID: u32 = 7_315;

pub const INSUFFICIENT_BALANCE_ERROR_ID: u32 = 7_316;

pub const REDUCE_ONLY_REJECTION_ERROR_ID: u32 = 7_317;

pub const BORROW_UNAVAILABLE_ERROR_ID: u32 = 7_318;

pub const EXCHANGE_IP_BAN_ERROR_ID: u32 = 7_319;

pub const IDEMPOTENT_NOOP_ERROR_ID: u32 = 7_320;

pub const CALLER_DEADLINE_ELAPSED_ERROR_ID: u32 = 7_326;

// 7327 named the retired unbounded fill-attribution refusal and is never reused.

pub const TRANSPORT_CONTAINED_ERROR_ID: u32 = 7_328;

/// A venue row EXI cannot express, refused beside the batch's other rows.
pub const ROW_REFUSAL_ERROR_ID: u32 = 7_333;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthenticatedHistoryUnprovableReason {
    PageLimitWithoutCursor,
    InvalidPageContract,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthenticatedHistoryExhaustion {
    Exhausted,
    Continues {
        continuation_token: String,
    },
    Unprovable {
        reason: AuthenticatedHistoryUnprovableReason,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedFillHistory {
    pub source_identity: String,
    pub page_count: u32,
    pub exhaustion: AuthenticatedHistoryExhaustion,
}

pub struct VenueExecutionWithHistory {
    pub outcome: VenueExecutionOutcome,
    pub fill_history: Option<AuthenticatedFillHistory>,
}

pub fn balances_reply_batch(
    outcome: VenueExecutionOutcome,
) -> Result<Vec<v1::BalanceRecord>, v1::Problem> {
    match outcome {
        VenueExecutionOutcome::Definitive(reply) => match *reply {
            ExecutionReply::GetBalances(result) => match result.outcome {
                Some(v1::get_balances_result::Outcome::Batch(batch)) => Ok(batch.balances),
                Some(v1::get_balances_result::Outcome::Failure(failure)) => {
                    Err(private_failure_problem(*failure))
                }
                None => Err(dependency_problem("private balances outcome is empty")),
            },
            _ => Err(dependency_problem("private balances reply is mismatched")),
        },
        VenueExecutionOutcome::RetryableNotApplied { .. } => Err(dependency_problem(
            "authenticated balances query was safely deferred",
        )),
        VenueExecutionOutcome::Unavailable { problem } => Err(*problem),
    }
}

/// The open-order batch of a read, its refused rows included.
pub fn open_orders_reply_batch(
    outcome: VenueExecutionOutcome,
) -> Result<v1::OrderRecordBatch, v1::Problem> {
    match outcome {
        VenueExecutionOutcome::Definitive(reply) => match *reply {
            ExecutionReply::GetOpenOrders(result) => match result.outcome {
                Some(v1::get_open_orders_result::Outcome::Batch(batch)) => Ok(batch),
                Some(v1::get_open_orders_result::Outcome::Failure(failure)) => {
                    Err(private_failure_problem(*failure))
                }
                None => Err(dependency_problem("private open-orders outcome is empty")),
            },
            _ => Err(dependency_problem(
                "private open-orders reply is mismatched",
            )),
        },
        VenueExecutionOutcome::RetryableNotApplied { .. } => Err(dependency_problem(
            "authenticated open-orders query was safely deferred",
        )),
        VenueExecutionOutcome::Unavailable { problem } => Err(*problem),
    }
}

/// The position batch of a read, its refused rows included.
pub fn positions_reply_batch(
    outcome: VenueExecutionOutcome,
) -> Result<v1::PositionBatch, v1::Problem> {
    match outcome {
        VenueExecutionOutcome::Definitive(reply) => match *reply {
            ExecutionReply::GetPositions(result) => match result.outcome {
                Some(v1::get_positions_result::Outcome::Batch(batch)) => Ok(batch),
                Some(v1::get_positions_result::Outcome::Failure(failure)) => {
                    Err(private_failure_problem(*failure))
                }
                None => Err(dependency_problem("private positions outcome is empty")),
            },
            _ => Err(dependency_problem("private positions reply is mismatched")),
        },
        VenueExecutionOutcome::RetryableNotApplied { .. } => Err(dependency_problem(
            "authenticated positions query was safely deferred",
        )),
        VenueExecutionOutcome::Unavailable { problem } => Err(*problem),
    }
}

/// The failure reply for a dispatch that produced no venue effect. One arm per
/// operation, so a new operation cannot silently return another operation's
/// failure type.
pub fn dispatch_failure_reply(
    call: &ExecutionCall,
    failure: v1::OperationFailure,
) -> ExecutionReply {
    match call {
        ExecutionCall::PlaceBatchOrders(_) => {
            ExecutionReply::PlaceBatchOrders(v1::PlaceBatchOrdersResult {
                outcome: Some(v1::place_batch_orders_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::CancelBatchOrders(_) => {
            ExecutionReply::CancelBatchOrders(v1::CancelBatchOrdersResult {
                outcome: Some(v1::cancel_batch_orders_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::EditBatchOrders(_) => {
            ExecutionReply::EditBatchOrders(v1::EditBatchOrdersResult {
                outcome: Some(v1::edit_batch_orders_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::PlaceConditionalOrder(_) => {
            ExecutionReply::PlaceConditionalOrder(v1::PlaceConditionalOrderResult {
                outcome: Some(v1::place_conditional_order_result::Outcome::Failure(
                    failure,
                )),
                ..Default::default()
            })
        }
        ExecutionCall::EditConditionalOrder(_) => {
            ExecutionReply::EditConditionalOrder(v1::EditConditionalOrderResult {
                outcome: Some(v1::edit_conditional_order_result::Outcome::Failure(failure)),
                ..Default::default()
            })
        }
        ExecutionCall::CancelConditionalOrder(_) => {
            ExecutionReply::CancelConditionalOrder(v1::CancelConditionalOrderResult {
                outcome: Some(v1::cancel_conditional_order_result::Outcome::Failure(
                    failure,
                )),
            })
        }
        ExecutionCall::GetConditionalOrders(_) => {
            ExecutionReply::GetConditionalOrders(v1::GetConditionalOrdersResult {
                outcome: Some(v1::get_conditional_orders_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetOrderHistory(_) => {
            ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult {
                outcome: Some(v1::get_order_history_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetPositionHistory(_) => {
            ExecutionReply::GetPositionHistory(v1::GetPositionHistoryResult {
                outcome: Some(v1::get_position_history_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetAccountLedger(_) => {
            ExecutionReply::GetAccountLedger(v1::GetAccountLedgerResult {
                outcome: Some(v1::get_account_ledger_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetTransferHistory(_) => {
            ExecutionReply::GetTransferHistory(v1::GetTransferHistoryResult {
                outcome: Some(v1::get_transfer_history_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetTransferLimits(_) => {
            ExecutionReply::GetTransferLimits(v1::GetTransferLimitsResult {
                outcome: Some(v1::get_transfer_limits_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::GetApiKeyInformation(_) => {
            ExecutionReply::GetApiKeyInformation(v1::GetApiKeyInformationResult {
                outcome: Some(v1::get_api_key_information_result::Outcome::Failure(
                    failure,
                )),
            })
        }
        ExecutionCall::GetSubAccounts(_) => {
            ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
                outcome: Some(v1::get_sub_accounts_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::PlaceOrder(_) => ExecutionReply::PlaceOrder(v1::PlaceOrderResult {
            fills: Vec::new(),
            refused_rows: Vec::new(),
            outcome: Some(v1::place_order_result::Outcome::Failure(Box::new(failure))),

            identity_reads: Vec::new(),
            record_problem: None,
        }),
        ExecutionCall::CancelOrder(_) => ExecutionReply::CancelOrder(v1::CancelOrderResult {
            outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),

            identity_reads: Vec::new(),
            record_problem: None,
        }),
        ExecutionCall::EditOrder(_) => ExecutionReply::EditOrder(v1::EditOrderResult {
            outcome: Some(v1::edit_order_result::Outcome::Failure(Box::new(failure))),
            ..Default::default()
        }),
        ExecutionCall::GetDerivativesConfiguration(_) => {
            ExecutionReply::GetDerivativesConfiguration(v1::DerivativesConfigurationResult {
                outcome: Some(v1::derivatives_configuration_result::Outcome::Failure(
                    Box::new(failure),
                )),
            })
        }
        ExecutionCall::SetLeverage(_) => {
            ExecutionReply::SetLeverage(v1::DerivativesConfigurationResult {
                outcome: Some(v1::derivatives_configuration_result::Outcome::Failure(
                    Box::new(failure),
                )),
            })
        }
        ExecutionCall::SetMarginModel(_) => {
            ExecutionReply::SetMarginModel(v1::DerivativesConfigurationResult {
                outcome: Some(v1::derivatives_configuration_result::Outcome::Failure(
                    Box::new(failure),
                )),
            })
        }
        ExecutionCall::CancelAllOrders(_) => {
            ExecutionReply::CancelAllOrders(v1::CancelAllOrdersResult {
                outcome: Some(v1::cancel_all_orders_result::Outcome::Failure(failure)),
            })
        }
        ExecutionCall::CancelReplaceOrder(_) => {
            ExecutionReply::CancelReplaceOrder(v1::CancelReplaceOrderResult {
                fills: Vec::new(),
                refused_rows: Vec::new(),
                outcome: Some(v1::cancel_replace_order_result::Outcome::Failure(Box::new(
                    failure,
                ))),

                identity_reads: Vec::new(),
                record_problem: None,
            })
        }
        ExecutionCall::GetOrder(_) => ExecutionReply::GetOrder(v1::GetOrderResult {
            outcome: Some(v1::get_order_result::Outcome::Failure(Box::new(failure))),

            record_problem: None,
        }),
        ExecutionCall::GetOpenOrders(_) => ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
            outcome: Some(v1::get_open_orders_result::Outcome::Failure(Box::new(
                failure,
            ))),
        }),
        ExecutionCall::GetAccountSnapshot(_) => {
            ExecutionReply::GetAccountSnapshot(v1::GetAccountSnapshotResult {
                outcome: Some(v1::get_account_snapshot_result::Outcome::Failure(Box::new(
                    failure,
                ))),
            })
        }
        ExecutionCall::GetBalances(_) => ExecutionReply::GetBalances(v1::GetBalancesResult {
            outcome: Some(v1::get_balances_result::Outcome::Failure(Box::new(failure))),
        }),
        ExecutionCall::GetPositions(_) => ExecutionReply::GetPositions(v1::GetPositionsResult {
            outcome: Some(v1::get_positions_result::Outcome::Failure(Box::new(
                failure,
            ))),
        }),
        ExecutionCall::GetFills(_) => ExecutionReply::GetFills(v1::GetFillsResult {
            outcome: Some(v1::get_fills_result::Outcome::Failure(Box::new(failure))),
        }),
        ExecutionCall::GetFundingIncome(_) => {
            ExecutionReply::GetFundingIncome(v1::GetFundingIncomeResult {
                outcome: Some(v1::get_funding_income_result::Outcome::Failure(Box::new(
                    failure,
                ))),
            })
        }
        ExecutionCall::GetFeeRates(_) => ExecutionReply::GetFeeRates(v1::GetFeeRatesResult {
            outcome: Some(v1::get_fee_rates_result::Outcome::Failure(Box::new(
                failure,
            ))),
        }),
        ExecutionCall::GetLeverageBrackets(_) => {
            ExecutionReply::GetLeverageBrackets(v1::GetLeverageBracketsResult {
                outcome: Some(v1::get_leverage_brackets_result::Outcome::Failure(
                    Box::new(failure),
                )),
            })
        }
        ExecutionCall::Transfer(_) => ExecutionReply::Transfer(v1::TransferResult {
            outcome: Some(v1::transfer_result::Outcome::Failure(failure)),

            record_problem: None,
        }),
        ExecutionCall::GetTransfer(_) => ExecutionReply::GetTransfer(v1::GetTransferResult {
            outcome: Some(v1::get_transfer_result::Outcome::Failure(failure)),

            record_problem: None,
        }),
        ExecutionCall::GetExternalTransfers(_) => {
            ExecutionReply::GetExternalTransfers(v1::GetExternalTransfersResult {
                outcome: Some(v1::get_external_transfers_result::Outcome::Failure(
                    Box::new(failure),
                )),
            })
        }
        ExecutionCall::MutateLoan(_) => ExecutionReply::MutateLoan(v1::LoanMutationResult {
            outcome: Some(v1::loan_mutation_result::Outcome::Failure(failure)),

            record_problem: None,
        }),
        ExecutionCall::GetBorrowCapacity(_) => {
            ExecutionReply::GetBorrowCapacity(v1::GetBorrowCapacityResult {
                outcome: Some(v1::get_borrow_capacity_result::Outcome::Failure(Box::new(
                    failure,
                ))),
            })
        }
        ExecutionCall::GetBorrowInterest(_) => {
            ExecutionReply::GetBorrowInterest(v1::GetBorrowInterestResult {
                outcome: Some(v1::get_borrow_interest_result::Outcome::Failure(Box::new(
                    failure,
                ))),
            })
        }
        ExecutionCall::GetNextBorrowRate(_) => {
            ExecutionReply::GetNextBorrowRate(v1::GetNextBorrowRateResult {
                outcome: Some(v1::get_next_borrow_rate_result::Outcome::Failure(Box::new(
                    failure,
                ))),
            })
        }
    }
}

pub fn private_failure_problem(failure: v1::OperationFailure) -> v1::Problem {
    use v1::operation_failure::Failure;
    match failure.failure {
        Some(Failure::Authentication(value)) => value.problem,
        Some(Failure::Throttled(value)) => value.problem,
        Some(Failure::Retryable(value)) => value.problem,
        Some(Failure::Terminal(value)) => value.problem,
        Some(Failure::Unsupported(value)) => value.problem,
        Some(Failure::NotFound(value)) => value.problem,
        None => None,
    }
    .unwrap_or_else(|| dependency_problem("private account operation failed without a problem"))
}

/// One cancel-replace outcome. A leg carries an order fact only when it produced
/// one: the contract has no UNKNOWN leg and refuses a `Success` leg without its
/// order fact.
pub fn cancel_replace_observation(
    canceled_order: Option<v1::OrderRecord>,
    cancel_status: v1::CancelReplaceLegStatus,
    replacement_order: Option<v1::OrderRecord>,
    replacement_status: v1::CancelReplaceLegStatus,
) -> v1::CancelReplaceOrderSuccess {
    v1::CancelReplaceOrderSuccess {
        canceled_order,
        cancel_status: cancel_status as i32,
        replacement_order,
        replacement_status: replacement_status as i32,
        replacement_acknowledgement: None,
        cancel_submission_acknowledgement: None,
        replacement_failure: None,
    }
}

/// A cancel-replace whose replacement the venue accepted while stating only
/// its ids.
pub fn cancel_replace_acknowledged(
    canceled_order: v1::OrderRecord,
    replacement: v1::OrderAcknowledgement,
) -> v1::CancelReplaceOrderSuccess {
    v1::CancelReplaceOrderSuccess {
        canceled_order: Some(canceled_order),
        cancel_status: v1::CancelReplaceLegStatus::Success as i32,
        replacement_order: None,
        replacement_status: v1::CancelReplaceLegStatus::Success as i32,
        replacement_acknowledgement: Some(replacement),
        cancel_submission_acknowledgement: None,
        replacement_failure: None,
    }
}

pub fn cancel_replace_reply(observation: v1::CancelReplaceOrderSuccess) -> ExecutionReply {
    ExecutionReply::CancelReplaceOrder(v1::CancelReplaceOrderResult {
        fills: Vec::new(),
        refused_rows: Vec::new(),
        outcome: Some(v1::cancel_replace_order_result::Outcome::Replaced(
            Box::new(observation),
        )),

        identity_reads: Vec::new(),
        record_problem: None,
    })
}

pub fn rest_authority_failure(
    error: RestAuthorityError,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    match error {
        RestAuthorityError::RateLimited { retry_after } => {
            let failure =
                throttled_failure(exi_postponed_problem(retry_after), retry_after.as_secs());
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::DispatchAdmissionRefused,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        RestAuthorityError::TransportContained {
            incident,
            retry_after,
        } => {
            let mut failure = retryable_failure_with_command(transport_contained_problem(
                "EXI contained authenticated venue transport before dispatch",
                Some(incident),
                Some(retry_after),
                v1::RetryDisposition::Retryable,
            ));
            if let Some(v1::operation_failure::Failure::Retryable(retryable)) =
                failure.failure.as_mut()
            {
                retryable.retry_after = Some(duration_wire(retry_after));
            }
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::DispatchAdmissionRefused,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        RestAuthorityError::VenueDeferred { deferral } => {
            // The venue's own statement, not EXI's estimate: the request is not
            // sent and the caller gets the venue's evidence and its expiry.
            let retry_after = deferral.remaining(Instant::now());
            let failure = throttled_failure(
                upstream_problem(
                    &format!(
                        "the venue deferred this request until {} (observed {}): {}",
                        deferral.expires_at_epoch_ms,
                        deferral.observed_at_epoch_ms,
                        deferral.venue_evidence
                    ),
                    v1::RetryDisposition::Retryable,
                ),
                retry_after.as_secs().max(1),
            );
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::DispatchAdmissionRefused,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        _ => dependency_failure(mutation),
    }
}

#[derive(Clone, Copy)]
pub enum FailureClass {
    Authentication,
    Throttled(u64),
    /// The venue refused the request for its rate limit and stated no
    /// retry-after.
    RateRejected,
    ClockRejected,
    Retryable,
    NotFound,
    Terminal,
    FilterViolation,
    InsufficientBalance,
    ReduceOnlyRejected,
    BorrowUnavailable,
    IpBan,
    IdempotentNoop,
}

pub fn classified_failure(
    detail: String,
    class: FailureClass,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    let problem = match class {
        FailureClass::FilterViolation => semantic_upstream_problem(
            FILTER_VIOLATION_ERROR_ID,
            "exchange filter violation",
            &detail,
        ),
        FailureClass::InsufficientBalance => semantic_upstream_problem(
            INSUFFICIENT_BALANCE_ERROR_ID,
            "exchange balance insufficient",
            &detail,
        ),
        FailureClass::ReduceOnlyRejected => semantic_upstream_problem(
            REDUCE_ONLY_REJECTION_ERROR_ID,
            "reduce-only order rejected",
            &detail,
        ),
        FailureClass::BorrowUnavailable => semantic_upstream_problem(
            BORROW_UNAVAILABLE_ERROR_ID,
            "exchange borrow unavailable",
            &detail,
        ),
        FailureClass::IpBan => {
            semantic_upstream_problem(EXCHANGE_IP_BAN_ERROR_ID, "exchange IP banned", &detail)
        }
        FailureClass::IdempotentNoop => semantic_upstream_problem(
            IDEMPOTENT_NOOP_ERROR_ID,
            "exchange state already satisfied",
            &detail,
        ),
        _ => upstream_problem(
            &detail,
            match class {
                FailureClass::Retryable
                | FailureClass::Throttled(_)
                | FailureClass::RateRejected
                | FailureClass::ClockRejected => v1::RetryDisposition::Retryable,
                _ => v1::RetryDisposition::Terminal,
            },
        ),
    };
    match class {
        FailureClass::Authentication => DispatchFailure::operation(authentication_failure(problem)),
        FailureClass::Throttled(seconds) => {
            let failure = throttled_failure(problem, seconds);
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::VenueRateRejected,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        FailureClass::RateRejected => {
            let failure = retryable_failure_with_command(problem);
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::VenueRateRejected,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        FailureClass::ClockRejected => {
            let failure = retryable_failure_with_command(problem);
            if mutation.is_some() {
                DispatchFailure::retryable_not_applied(
                    failure,
                    NonApplicationKind::VenueClockRejected,
                )
            } else {
                DispatchFailure::operation(failure)
            }
        }
        FailureClass::Retryable => {
            if mutation.is_some() {
                DispatchFailure::Ambiguous(problem)
            } else {
                DispatchFailure::operation(retryable_failure_with_command(problem))
            }
        }
        // The venue's statement that it holds no such record answers a read and
        // a mutation alike, with the venue's own code and text.
        FailureClass::NotFound => DispatchFailure::operation(not_found_failure(&detail)),
        FailureClass::Terminal
        | FailureClass::FilterViolation
        | FailureClass::InsufficientBalance
        | FailureClass::ReduceOnlyRejected
        | FailureClass::BorrowUnavailable
        | FailureClass::IpBan
        | FailureClass::IdempotentNoop => DispatchFailure::operation(terminal_failure(problem)),
    }
}

pub fn transport_failure(
    maybe_sent: bool,
    mutation: Option<MutationDispatch>,
    incident: Option<Box<v1::AuthenticatedTransportIncidentRef>>,
) -> DispatchFailure {
    if maybe_sent && mutation.is_some() {
        DispatchFailure::Ambiguous(transport_contained_problem(
            "exchange transport failed after transmission may have begun",
            incident,
            None,
            v1::RetryDisposition::Retryable,
        ))
    } else {
        let failure = retryable_failure_with_command(transport_contained_problem(
            "exchange transport failed before transmission was confirmed",
            incident,
            None,
            v1::RetryDisposition::Retryable,
        ));
        if mutation.is_some() {
            DispatchFailure::retryable_not_applied(failure, NonApplicationKind::TransportNotSent)
        } else {
            DispatchFailure::operation(failure)
        }
    }
}

pub fn duration_wire(duration: Duration) -> v1::Duration {
    v1::Duration {
        duration_value: u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        unit: v1::TimeUnit::Milliseconds as i32,
    }
}

pub fn transport_contained_problem(
    detail: &str,
    incident: Option<Box<v1::AuthenticatedTransportIncidentRef>>,
    retry_after: Option<Duration>,
    disposition: v1::RetryDisposition,
) -> v1::Problem {
    v1::Problem {
        error_id: TRANSPORT_CONTAINED_ERROR_ID,
        category: v1::ProblemCategory::Dependency as i32,
        title: "Authenticated venue transport contained".to_owned(),
        detail: detail.to_owned(),
        retry_disposition: disposition as i32,
        retry_after: retry_after.map(duration_wire).map(Box::new),
        field_violations: Vec::new(),
        authenticated_transport_incident: incident,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

/// Whether an error, or a cause in its source chain, says the catalog it
/// needed has not been read yet.
fn names_catalog_not_read(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(error) = cause {
        if error.is::<CatalogNotRead>() {
            return true;
        }
        cause = error.source();
    }
    false
}

/// A call refused before any venue contact because the catalog it needs has
/// not been read yet: retryable, with the catalog problem. A mutation is not
/// sent.
pub fn catalog_not_read_failure(mutation: Option<MutationDispatch>) -> DispatchFailure {
    let failure = retryable_failure_with_command(catalog_not_discovered_problem());
    if mutation.is_some() {
        DispatchFailure::retryable_not_applied(
            failure,
            NonApplicationKind::DispatchAdmissionRefused,
        )
    } else {
        DispatchFailure::operation(failure)
    }
}

/// The problem a venue's call validation answers: the catalog problem while
/// the catalog the call needs has not been read, else the invalid request.
pub fn validation_problem(error: &(dyn std::error::Error + 'static)) -> v1::Problem {
    if names_catalog_not_read(error) {
        catalog_not_discovered_problem()
    } else {
        invalid_problem(&error.to_string())
    }
}

/// The answer to a call its venue's validation refused: retryable while the
/// catalog the call needs has not been read, unsupported for a capability
/// refusal, else terminal.
pub fn validation_failure(call: &ExecutionCall, problem: v1::Problem) -> v1::OperationFailure {
    if problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID {
        retryable_failure(problem)
    } else if problem.category == v1::ProblemCategory::Capability as i32 {
        v1::OperationFailure {
            failure: Some(v1::operation_failure::Failure::Unsupported(
                v1::UnsupportedFailure {
                    operation: call.operation() as i32,
                    problem: Some(problem),
                },
            )),
        }
    } else {
        terminal_failure(problem)
    }
}

/// A refusal while planning a call: retryable while the catalog it needs has
/// not been read, else the terminal invalid request.
pub fn plan_failure(
    error: &(dyn std::error::Error + 'static),
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    if names_catalog_not_read(error) {
        catalog_not_read_failure(mutation)
    } else {
        plan_error(error.to_string(), mutation)
    }
}

#[track_caller]
pub fn decode_error(
    mutation: Option<MutationDispatch>,
    cause: Option<&(dyn std::error::Error + 'static)>,
) -> DispatchFailure {
    // A read whose answer names an instrument of a catalog EXI has not read
    // yet is retried once discovery completes. After a mutation the request
    // already needed that catalog, so the answer stays ambiguous below.
    if mutation.is_none() && cause.is_some_and(names_catalog_not_read) {
        return catalog_not_read_failure(None);
    }
    crate::venue_inputs::rest_refused();
    // The refusal reaches the caller as an opaque typed problem, so the field
    // that failed is knowable only from this line.
    tracing::warn!(
        error = %cause.map_or_else(|| String::from("unreported"), error_chain),
        site = %std::panic::Location::caller(),
        after_mutation = mutation.is_some(),
        "venue response refused by the typed EXI contract"
    );
    if mutation.is_some() {
        DispatchFailure::Ambiguous(upstream_problem(
            "exchange response did not satisfy the typed EXI contract after mutation dispatch",
            v1::RetryDisposition::Retryable,
        ))
    } else {
        DispatchFailure::operation(retryable_failure_with_command(upstream_problem(
            "exchange response did not satisfy the typed EXI contract",
            v1::RetryDisposition::Retryable,
        )))
    }
}

pub fn post_acceptance_failure(
    _error: DispatchFailure,
    mutation: &Option<MutationDispatch>,
) -> DispatchFailure {
    if mutation.is_some() {
        DispatchFailure::Ambiguous(upstream_problem(
            "venue accepted a mutation but typed reconciliation did not complete",
            v1::RetryDisposition::Retryable,
        ))
    } else {
        dependency_failure(None)
    }
}

pub fn dependency_failure(mutation: Option<MutationDispatch>) -> DispatchFailure {
    let failure = retryable_failure_with_command(dependency_problem(
        "authenticated execution dependency is unavailable",
    ));
    if mutation.is_some() {
        DispatchFailure::retryable_not_applied(
            failure,
            NonApplicationKind::DispatchAdmissionRefused,
        )
    } else {
        DispatchFailure::operation(failure)
    }
}

pub fn plan_error(detail: String, mutation: Option<MutationDispatch>) -> DispatchFailure {
    let _ = mutation;
    DispatchFailure::operation(terminal_failure(invalid_problem(&detail)))
}

pub fn caller_deadline_problem(detail: &str) -> v1::Problem {
    problem(
        CALLER_DEADLINE_ELAPSED_ERROR_ID,
        v1::ProblemCategory::InvalidArgument,
        "caller deadline elapsed",
        detail,
        v1::RetryDisposition::Terminal,
    )
}

pub fn caller_deadline_failure() -> DispatchFailure {
    DispatchFailure::operation(terminal_failure(caller_deadline_problem(
        "the caller's deadline elapsed before the venue walk completed",
    )))
}

/// Refuse a call carrying a client order id outside the venue's own declared
/// rule before any venue contact, preserving the field that failed validation.
pub fn client_order_id_refusal(
    rule: &ClientOrderIdRule,
    call: &ExecutionCall,
    venue: &dyn super::execution_seam::VenueExecution,
) -> Result<(), v1::Problem> {
    for (field, value) in carried_client_order_ids(call, venue) {
        rule.validate(value)
            .map_err(|violation| client_order_id_problem(field, value, violation))?;
    }
    Ok(())
}

/// The refusal of `value` in `field`, which the venue's client order id rule
/// does not accept.
pub fn client_order_id_problem(
    field: &str,
    value: &str,
    violation: ClientOrderIdViolation,
) -> v1::Problem {
    match violation {
        ClientOrderIdViolation::TooLong => invalid_problem(&format!(
            "{field} is {} bytes, above the declared client order id bound this venue accepts",
            value.len()
        )),
        ClientOrderIdViolation::InvalidCharacter => invalid_problem(&format!(
            "{field} carries a character this venue does not accept in a client order id"
        )),
    }
}

/// Native client identities carried by placements, selectors, batch items,
/// conditional parents and fill filters, plus the leg IDs the venue sends.
pub fn carried_client_order_ids<'a>(
    call: &'a ExecutionCall,
    venue: &dyn super::execution_seam::VenueExecution,
) -> impl Iterator<Item = (&'static str, &'a str)> {
    let mut carried: Vec<Option<(&'static str, &str)>> = vec![None, None];
    match call {
        ExecutionCall::PlaceOrder(request) => {
            carried[0] = Some((
                "place_order_request.client_order_id",
                &request.client_order_id,
            ));
        }
        ExecutionCall::CancelOrder(request) => {
            carried[0] = selector_client_order_id(request.order.as_ref());
        }
        ExecutionCall::CancelReplaceOrder(request) => {
            carried[0] = Some((
                "cancel_replace_order_request.replacement_client_order_id",
                &request.replacement_client_order_id,
            ));
            carried[1] = selector_client_order_id(request.canceled_order.as_ref());
        }
        ExecutionCall::GetOrder(request) => {
            carried[0] = selector_client_order_id(request.order.as_ref());
        }
        ExecutionCall::GetFills(request) => {
            carried[0] = request
                .client_order_id
                .as_deref()
                .map(|value| ("get_fills_request.client_order_id", value));
        }
        ExecutionCall::EditOrder(request) => {
            carried[0] = selector_client_order_id(request.order.as_ref());
        }
        ExecutionCall::PlaceBatchOrders(request) => {
            for item in &request.items {
                if let Some(r) = &item.request {
                    carried.push(Some(("batch.place.client_order_id", &r.client_order_id)));
                }
            }
        }
        ExecutionCall::CancelBatchOrders(request) => {
            for item in &request.items {
                if let Some(r) = &item.request {
                    carried.push(selector_client_order_id(r.order.as_ref()));
                }
            }
        }
        ExecutionCall::EditBatchOrders(request) => {
            for item in &request.items {
                if let Some(r) = &item.request {
                    carried.push(selector_client_order_id(r.order.as_ref()));
                }
            }
        }
        ExecutionCall::PlaceConditionalOrder(request) => {
            carried.push(Some((
                "conditional.client_conditional_id",
                &request.client_conditional_id,
            )));
        }
        ExecutionCall::EditConditionalOrder(request) => {
            carried.push(conditional_client_id(request.selector.as_ref()));
        }
        ExecutionCall::CancelConditionalOrder(request) => {
            carried.push(conditional_client_id(request.selector.as_ref()));
        }
        _ => {}
    }
    let legs = match call {
        ExecutionCall::PlaceConditionalOrder(request) => venue.conditional_leg_client_ids(request),
        _ => Box::new(std::iter::empty()),
    };
    carried
        .into_iter()
        .flatten()
        .chain(legs.map(|id| ("conditional_leg.order.client_order_id", id)))
}

fn conditional_client_id(
    selector: Option<&v1::ConditionalOrderSelector>,
) -> Option<(&'static str, &str)> {
    match selector.and_then(|s| s.id.as_ref()) {
        Some(v1::conditional_order_selector::Id::ClientConditionalId(id)) => {
            Some(("conditional_selector.client_conditional_id", id))
        }
        _ => None,
    }
}

/// The client order id one order selector names, when it names one.
fn selector_client_order_id(selector: Option<&v1::OrderSelector>) -> Option<(&'static str, &str)> {
    match selector.and_then(|selector| selector.order_id.as_ref()) {
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => {
            Some(("order_selector.client_order_id", value))
        }
        _ => None,
    }
}

/// One venue row EXI could not express; the batch answers its other rows. `row`
/// is the row as EXI received it (a venue decoder passes the raw JSON text),
/// and `detail` says why. The refusal is logged here. It names no instrument:
/// `naming_instrument` attaches one a decoder read before refusing.
pub fn row_refusal(row: String, detail: &str) -> v1::RowRefusal {
    crate::venue_inputs::rest_refused();
    tracing::warn!(row = %row, detail, "EXI refused a venue row it cannot express");
    v1::RowRefusal {
        row,
        problem: Some(problem(
            ROW_REFUSAL_ERROR_ID,
            v1::ProblemCategory::Contract,
            "venue row cannot be expressed in the contract",
            detail,
            v1::RetryDisposition::Terminal,
        )),
        instrument: None,
    }
}

/// Name the instrument a venue row states on the refusal its decoder raised.
/// Only a decoder that read the instrument before refusing passes one, and
/// only an identity the contract admits is named: a refusal raised first, or
/// one whose row states a symbol EXI cannot express, stays untagged rather
/// than guessing.
pub fn naming_instrument(
    mut refusal: v1::RowRefusal,
    instrument: Option<&v1::InstrumentIdentity>,
) -> v1::RowRefusal {
    refusal.instrument = instrument
        .filter(|candidate| candidate.validate_contract().is_ok())
        .cloned();
    refusal
}

/// Decode each venue row on its own: a row EXI cannot express is refused with
/// its raw text, the others are answered, and `Ok(None)` skips a row.
pub fn decode_rows<'a, T, E: std::error::Error + 'static>(
    rows: impl IntoIterator<Item = &'a serde_json::Value>,
    mut decode: impl FnMut(&'a serde_json::Value) -> Result<Option<T>, E>,
) -> (Vec<T>, Vec<v1::RowRefusal>) {
    decode_rows_naming(rows, |row| (None, decode(row)))
}

/// `decode_rows` for a decoder that reads the row's instrument before it may
/// refuse: the instrument it resolved is named on that row's refusal, and a
/// refusal raised before resolution leaves it absent.
pub fn decode_rows_naming<'a, T, E: std::error::Error + 'static>(
    rows: impl IntoIterator<Item = &'a serde_json::Value>,
    mut decode: impl FnMut(
        &'a serde_json::Value,
    ) -> (Option<v1::InstrumentIdentity>, Result<Option<T>, E>),
) -> (Vec<T>, Vec<v1::RowRefusal>) {
    let mut records = Vec::new();
    let mut refused_rows = Vec::new();
    for row in rows {
        let (instrument, decoded) = decode(row);
        match decoded {
            Ok(Some(record)) => records.push(record),
            Ok(None) => {}
            Err(error) => refused_rows.push(naming_instrument(
                row_refusal_for(row.to_string(), &error),
                instrument.as_ref(),
            )),
        }
    }
    (records, refused_rows)
}

/// A row EXI cannot answer: retryable with the catalog problem while the
/// catalog that names its instrument has not been read, else the row's
/// terminal refusal.
pub fn row_refusal_for(row: String, error: &(dyn std::error::Error + 'static)) -> v1::RowRefusal {
    if names_catalog_not_read(error) {
        v1::RowRefusal {
            row,
            problem: Some(catalog_not_discovered_problem()),
            instrument: None,
        }
    } else {
        row_refusal(row, &error.to_string())
    }
}

/// One cancel-all result for an open order EXI cannot express: the row's own
/// refusal keeps its disposition, so a row refused while the catalog is not
/// read stays retryable, and the detail names the row. No cancel is sent for
/// it, so the answer cannot read as having covered it.
pub fn unexpressible_order_result(refusal: v1::RowRefusal) -> v1::CancelOrderResult {
    let row = refusal.row;
    let mut problem = refusal.problem.unwrap_or_else(|| {
        row_refusal(row.clone(), "the open-order decoder stated no reason")
            .problem
            .expect("a row refusal carries a problem")
    });
    problem.detail = format!(
        "EXI could not express this open order and sent no cancel for it: {row}; {}",
        problem.detail
    );
    let failure = if problem.retry_disposition == v1::RetryDisposition::Retryable as i32 {
        retryable_failure_with_command(problem)
    } else {
        terminal_failure(problem)
    };
    v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Failure(failure)),
        record_problem: None,
        identity_reads: Vec::new(),
    }
}

/// The answer to a read that failed: the venue's refusal, or the transport fact.
pub fn read_failure(failure: DispatchFailure) -> v1::OperationFailure {
    match failure {
        DispatchFailure::Operation(failure) => *failure,
        DispatchFailure::RetryableNotApplied { failure, .. } => *failure,
        DispatchFailure::Ambiguous(problem) => retryable_failure_with_command(problem),
    }
}

/// Exchange-order-ID to client-order-ID map; terminal orders are retired through a capped FIFO so
/// fill sweeps that trail an order going terminal still resolve. An identity evicted from the
/// window is read from the venue again before its fills are decoded.
#[derive(Default)]
pub struct OrderIdCache {
    pub client_order_ids: BTreeMap<String, String>,
    pub retired: BTreeSet<String>,
    pub retirement_order: VecDeque<String>,
}

impl OrderIdCache {
    pub fn client_order_ids(&self) -> &BTreeMap<String, String> {
        &self.client_order_ids
    }

    pub fn observe(
        &mut self,
        exchange_order_id: &str,
        client_order_id: Option<&str>,
        terminal: bool,
    ) {
        // A foreign order EXI did not place may carry only the venue's own id;
        // there is then no client id to attribute its fills to.
        if let Some(client_order_id) = client_order_id {
            if self
                .client_order_ids
                .get(exchange_order_id)
                .is_none_or(|known| known != client_order_id)
            {
                self.client_order_ids
                    .insert(exchange_order_id.to_owned(), client_order_id.to_owned());
            }
        }
        if !terminal || !self.retired.insert(exchange_order_id.to_owned()) {
            return;
        }
        self.retirement_order
            .push_back(exchange_order_id.to_owned());
        while self.retirement_order.len() > MAX_RETIRED_ORDER_IDS {
            let Some(evicted) = self.retirement_order.pop_front() else {
                break;
            };
            self.retired.remove(&evicted);
            self.client_order_ids.remove(&evicted);
        }
    }
}

/// Whether a stored order state is terminal. `ABSENT` is a read outcome, never
/// a stored state, so it is not consulted here.
pub fn order_state_is_terminal(state: i32) -> bool {
    v1::OrderState::try_from(state) == Ok(v1::OrderState::Terminal)
}

/// Record one order fact in the exchange-id to client-id cache. Only the fact's
/// own state decides terminality: a leg status describes an attempt, not the
/// order.
pub fn observe_order(
    order_ids: &Mutex<OrderIdCache>,
    record: Option<&v1::OrderRecord>,
    mutation: Option<MutationDispatch>,
) -> Result<(), DispatchFailure> {
    let Some(record) = record else {
        return Ok(());
    };
    observe_reference(
        order_ids,
        record.order.as_ref(),
        order_state_is_terminal(record.state),
        mutation,
    )
}

/// Record an acknowledged order's ids. The venue stated no state, so the
/// order is not retired.
pub fn observe_acknowledgement(
    order_ids: &Mutex<OrderIdCache>,
    acknowledgement: &v1::OrderAcknowledgement,
    mutation: Option<MutationDispatch>,
) -> Result<(), DispatchFailure> {
    observe_reference(order_ids, acknowledgement.order.as_ref(), false, mutation)
}

fn observe_reference(
    order_ids: &Mutex<OrderIdCache>,
    reference: Option<&v1::OrderReference>,
    terminal: bool,
    mutation: Option<MutationDispatch>,
) -> Result<(), DispatchFailure> {
    let Some(reference) = reference else {
        return Ok(());
    };
    let Some(exchange_order_id) = reference.exchange_order_id.as_deref() else {
        return Ok(());
    };
    order_ids
        .lock()
        .map_err(|_| {
            if mutation.is_some() {
                decode_error(mutation, None)
            } else {
                dependency_failure(None)
            }
        })?
        .observe(
            exchange_order_id,
            reference.client_order_id.as_deref(),
            terminal,
        );
    Ok(())
}

pub fn observe_orders(
    order_ids: &Mutex<OrderIdCache>,
    orders: &[v1::OrderRecord],
) -> Result<(), DispatchFailure> {
    for order in orders {
        observe_order(order_ids, Some(order), None)?;
    }
    Ok(())
}

pub fn string_parameter_u32(parameters: &[(String, String)], name: &str) -> Option<u32> {
    parameters
        .iter()
        .find_map(|(key, value)| (key == name).then_some(value))
        .and_then(|value| value.parse().ok())
}

/// `row_count` is every row the venue returned on the page, answered or
/// refused, so a page with a refused row is not read as exhausted.
pub fn classify_bounded_fill_history(
    source_identity: String,
    page_limit: Option<u32>,
    row_count: usize,
) -> AuthenticatedFillHistory {
    let page_count = 1;
    let Some(page_limit) = page_limit.filter(|limit| *limit > 0) else {
        return AuthenticatedFillHistory {
            source_identity,
            page_count,
            exhaustion: AuthenticatedHistoryExhaustion::Unprovable {
                reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
            },
        };
    };
    let Ok(fill_count) = u32::try_from(row_count) else {
        return AuthenticatedFillHistory {
            source_identity,
            page_count,
            exhaustion: AuthenticatedHistoryExhaustion::Unprovable {
                reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
            },
        };
    };
    let exhaustion = match fill_count.cmp(&page_limit) {
        Ordering::Less => AuthenticatedHistoryExhaustion::Exhausted,
        Ordering::Greater => AuthenticatedHistoryExhaustion::Unprovable {
            reason: AuthenticatedHistoryUnprovableReason::InvalidPageContract,
        },
        Ordering::Equal => AuthenticatedHistoryExhaustion::Unprovable {
            reason: AuthenticatedHistoryUnprovableReason::PageLimitWithoutCursor,
        },
    };
    AuthenticatedFillHistory {
        source_identity,
        page_count,
        exhaustion,
    }
}

pub fn timestamp_ms(timestamp: &v1::Timestamp) -> Result<i64, String> {
    match v1::TimeUnit::try_from(timestamp.unit).unwrap_or_default() {
        v1::TimeUnit::Nanoseconds => Ok(timestamp.epoch_value / 1_000_000),
        v1::TimeUnit::Microseconds => Ok(timestamp.epoch_value / 1_000),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or_else(|| "timestamp exceeds milliseconds".to_owned()),
        v1::TimeUnit::Unspecified => Err("timestamp unit is unspecified".to_owned()),
    }
}

pub fn now_ms(mutation: Option<MutationDispatch>) -> Result<i64, DispatchFailure> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| dependency_failure(mutation))?;
    i64::try_from(duration.as_millis()).map_err(|_| dependency_failure(mutation))
}

pub fn producer_timestamp_ms(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Producer as i32,
    }
}

/// A cancel-all answered with one result per order: each cancel EXI sent, or
/// each order the venue reports it cancelled.
pub fn cancel_all_reply(
    results: Vec<v1::CancelOrderResult>,
    observed_at_ms: i64,
) -> ExecutionReply {
    ExecutionReply::CancelAllOrders(v1::CancelAllOrdersResult {
        outcome: Some(v1::cancel_all_orders_result::Outcome::Canceled(
            v1::CancelAllOrdersSuccess {
                results,
                venue_canceled_count: None,
                observed_at: Some(producer_timestamp_ms(observed_at_ms)),
                freshness: None,
            },
        )),
    })
}

/// A cancel-all whose venue answer states a count and no list of orders.
pub fn cancel_all_count_reply(venue_canceled_count: u32, observed_at_ms: i64) -> ExecutionReply {
    ExecutionReply::CancelAllOrders(v1::CancelAllOrdersResult {
        outcome: Some(v1::cancel_all_orders_result::Outcome::Canceled(
            v1::CancelAllOrdersSuccess {
                results: Vec::new(),
                venue_canceled_count: Some(venue_canceled_count),
                observed_at: Some(producer_timestamp_ms(observed_at_ms)),
                freshness: None,
            },
        )),
    })
}

/// The result of one cancel a venue without a cancel-all sends per listed
/// order: the cancelled order, or that cancel's own failure.
pub fn cancel_leg_result(
    outcome: Result<v1::OrderRecord, DispatchFailure>,
) -> v1::CancelOrderResult {
    match outcome {
        Ok(order) => canceled_order_result(order),
        Err(failure) => v1::CancelOrderResult {
            outcome: Some(v1::cancel_order_result::Outcome::Failure(read_failure(
                failure,
            ))),
            record_problem: None,
            identity_reads: Vec::new(),
        },
    }
}

/// The result for one order a venue reports cancelled inside a cancel-all.
pub fn canceled_order_result(order: v1::OrderRecord) -> v1::CancelOrderResult {
    v1::CancelOrderResult {
        outcome: Some(v1::cancel_order_result::Outcome::Canceled(Box::new(
            v1::CancelOrderSuccess { order: Some(order) },
        ))),
        record_problem: None,
        identity_reads: Vec::new(),
    }
}

pub fn order_reply(order: v1::OrderRecord) -> ExecutionReply {
    ExecutionReply::GetOrder(v1::GetOrderResult {
        outcome: Some(v1::get_order_result::Outcome::Order(Box::new(order))),

        record_problem: None,
    })
}

pub fn open_orders_reply(batch: v1::OrderRecordBatch) -> ExecutionReply {
    ExecutionReply::GetOpenOrders(v1::GetOpenOrdersResult {
        outcome: Some(v1::get_open_orders_result::Outcome::Batch(batch)),
    })
}

pub fn account_snapshot_reply(snapshot: v1::AccountSnapshot) -> ExecutionReply {
    ExecutionReply::GetAccountSnapshot(v1::GetAccountSnapshotResult {
        outcome: Some(v1::get_account_snapshot_result::Outcome::Snapshot(
            Box::new(snapshot),
        )),
    })
}

pub fn balances_reply(batch: v1::BalanceBatch) -> ExecutionReply {
    ExecutionReply::GetBalances(v1::GetBalancesResult {
        outcome: Some(v1::get_balances_result::Outcome::Batch(batch)),
    })
}

pub fn positions_reply(batch: v1::PositionBatch) -> ExecutionReply {
    ExecutionReply::GetPositions(v1::GetPositionsResult {
        outcome: Some(v1::get_positions_result::Outcome::Batch(batch)),
    })
}

pub fn fills_reply(batch: v1::FillBatch) -> ExecutionReply {
    ExecutionReply::GetFills(v1::GetFillsResult {
        outcome: Some(v1::get_fills_result::Outcome::Batch(batch)),
    })
}

/// An identity query over the whole account's order set.
pub fn order_query(
    selector: v1::OrderSelector,
    context: Option<&v1::ExecutionContext>,
) -> v1::GetOrderRequest {
    v1::GetOrderRequest {
        context: Some(v1::ReadContext {
            namespace: None,
            whole_account: true,
            venue_fresh: None,
            context: context.cloned().map(Box::new),
        }),
        order: Some(selector),
    }
}

/// The common meaning assigned by each venue's native-code table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VenueFailureKind {
    Authentication,
    IpBan,
    IpRestricted,
    RateLimited,
    TimestampRejected,
    RetryableUpstream,
    UpstreamUnknown,
    InvalidArgument,
    InvalidOrder,
    FilterViolation,
    InsufficientBalance,
    BorrowUnavailable,
    ReduceOnlyRejected,
    NotFound,
    IdempotentSuccess,
    TerminalUpstream,
}

/// The venue's own error code in failure text: ` code <code>` when the venue
/// sent one, and nothing when it did not.
pub fn venue_code_text(code: Option<&impl std::fmt::Display>) -> String {
    code.map_or_else(String::new, |code| format!(" code {code}"))
}

/// Fold the shared kind and the venue's acceptance observation into one reply.
pub fn classify_venue_failure(
    detail: String,
    kind: VenueFailureKind,
    retry_after_seconds: Option<u64>,
    acceptance_may_be_ambiguous: bool,
    mutation: Option<MutationDispatch>,
) -> DispatchFailure {
    crate::venue_inputs::rest_decoded();
    // An answer about the command itself returns to the caller as a venue
    // fact; only a failure of EXI, its setup or the venue is a warning.
    match kind {
        VenueFailureKind::InvalidOrder
        | VenueFailureKind::FilterViolation
        | VenueFailureKind::InsufficientBalance
        | VenueFailureKind::BorrowUnavailable
        | VenueFailureKind::ReduceOnlyRejected
        | VenueFailureKind::NotFound
        | VenueFailureKind::IdempotentSuccess => {
            tracing::info!(%detail, ?kind, "venue answered an execution request with a refusal");
        }
        VenueFailureKind::Authentication
        | VenueFailureKind::IpBan
        | VenueFailureKind::IpRestricted
        | VenueFailureKind::RateLimited
        | VenueFailureKind::TimestampRejected
        | VenueFailureKind::RetryableUpstream
        | VenueFailureKind::UpstreamUnknown
        | VenueFailureKind::InvalidArgument
        | VenueFailureKind::TerminalUpstream => {
            tracing::warn!(%detail, ?kind, "venue execution request failed");
        }
    }
    if mutation.is_some() && acceptance_may_be_ambiguous {
        return DispatchFailure::Ambiguous(upstream_problem(
            &detail,
            v1::RetryDisposition::Retryable,
        ));
    }
    let class = match kind {
        VenueFailureKind::Authentication => FailureClass::Authentication,
        VenueFailureKind::IpBan | VenueFailureKind::IpRestricted => FailureClass::IpBan,
        VenueFailureKind::RateLimited => {
            retry_after_seconds.map_or(FailureClass::RateRejected, FailureClass::Throttled)
        }
        VenueFailureKind::TimestampRejected => FailureClass::ClockRejected,
        VenueFailureKind::RetryableUpstream | VenueFailureKind::UpstreamUnknown => {
            FailureClass::Retryable
        }
        VenueFailureKind::InvalidArgument
        | VenueFailureKind::InvalidOrder
        | VenueFailureKind::TerminalUpstream => FailureClass::Terminal,
        VenueFailureKind::FilterViolation => FailureClass::FilterViolation,
        VenueFailureKind::InsufficientBalance => FailureClass::InsufficientBalance,
        VenueFailureKind::BorrowUnavailable => FailureClass::BorrowUnavailable,
        VenueFailureKind::ReduceOnlyRejected => FailureClass::ReduceOnlyRejected,
        VenueFailureKind::NotFound => FailureClass::NotFound,
        VenueFailureKind::IdempotentSuccess => FailureClass::IdempotentNoop,
    };
    classified_failure(detail, class, mutation)
}
