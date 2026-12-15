//! Bybit's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryFailure, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthSequence, FillsHistoryRetention, MarketDeclaration,
    RestPath, RestRateDeclaration, VenueDeclaration,
};

/// Public market inventory used for absent Bybit families.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://bybit-exchange.github.io/docs/v5/market/long-short-ratio";

// Futures: 500 active orders per symbol. Spot: 500 across the account,
// so one symbol cannot exceed 500; other symbols share that allowance.
// https://bybit-exchange.github.io/docs/v5/order/create-order
pub(super) const LIVE_ORDER_CAP: u32 = 500;

/// Linear cross-margin method carried by the current replay.
pub fn margin_method() -> v1::MarginMethod {
    const COST: &str = "https://www.bybit.com/en/help-center/article/?id=000001064&language=en_US";
    const MARGIN: &str =
        "https://www.bybit.com/en/help-center/article/Glossary-Unified-Trading-Account";
    const POSITION: &str = "https://www.bybit.com/en/help-center/article/Understanding-the-Adjustment-and-Impact-of-the-New-Margin-Calculation";
    const MAINTENANCE: &str =
        "https://www.bybit.com/en/help-center/article/Maintenance-Margin-USDT-Contract";
    const RISK: &str =
        "https://www.bybit.com/en/help-center/article/Risk-Limit-Perpetual-and-Expiry-Contracts";
    const ORDERS: &str = "https://bybit-exchange.github.io/docs/v5/order/create-order";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: COST.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            value: v1::MarginClosingFee::BankruptcyTaker as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::PositionPlusOpeningOrders as i32,
            documentation_url: POSITION.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::LargerSideAtMark as i32,
            documentation_url: RISK.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::NetPositionPlusOpeningOrders as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::MinWalletMarginWithOrderLoss as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::AdjacentStatedTier as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::TotalMarginWithOrderLoss as i32,
            documentation_url: MARGIN.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::TransferLimits,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::LoanMutation,
    v1::ExecutionOperation::BorrowCapacity,
    v1::ExecutionOperation::BorrowInterest,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::PositionHistory,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::TransferLimits,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Positions,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FundingIncome,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
];

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // Ordinary fees, excluding discount-token payment.
        // https://www.bybit.com/en/help-center/article/Bybit-Spot-Fees-Explained
        spot_commission_asset_rule: Some(
            crate::venue::declaration::SpotCommissionAssetRule::Received,
        ),
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::with_query("/v5/market/instruments-info", "category=spot"),
        catalog_paging: CatalogPaging::Single,
        // Bybit publishes no per-endpoint weight for market data; 1 call
        // costs 1 unit of the shared IP budget below.
        catalog_weight: 1,
        time: RestPath::new("/v5/market/time"),
        time_weight: 1,
        kline_page_cap: None,
        kline_retention_candles: None,
        // "Get Trade History (2 years)":
        // bybit-exchange.github.io/docs/v5/order/execution.
        fills_history_retention: Some(FillsHistoryRetention::Days(730)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DepthSequence::PLAIN,
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::with_query("/v5/market/instruments-info", "category=linear"),
        catalog_paging: CatalogPaging::Cursor {
            parameter: "cursor",
        },
        catalog_weight: 1,
        time: RestPath::new("/v5/market/time"),
        time_weight: 1,
        kline_page_cap: None,
        kline_retention_candles: None,
        // The shared execution endpoint serves the same two years:
        // bybit-exchange.github.io/docs/v5/order/execution.
        fills_history_retention: Some(FillsHistoryRetention::Days(730)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DepthSequence::PLAIN,
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    wallets: &[
        v1::WalletKind::Spot,
        v1::WalletKind::Futures,
        v1::WalletKind::CrossMargin,
        v1::WalletKind::Unified,
        v1::WalletKind::Funding,
    ],
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::Unique {
            empty_token_ends: true,
            repeated: HistoryFailure::Decode,
        },
        check_deadline: true,
    },
    historical_request_weight: 1,
    public_session_limit: crate::venue::declaration::PublicSessionLimit::ArgumentChars(21_000),
    venue: v1::ExiVenue::Bybit,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_BYBIT_API_KEY",
        api_secret_env: "EXI_BYBIT_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.bybit.com",
        futures_rest_default: "https://api.bybit.com",
        spot_public_ws_default: "wss://stream.bybit.com/v5/public/spot",
        futures_public_ws_default: "wss://stream.bybit.com/v5/public/linear",
        spot_business_ws_default: "wss://stream.bybit.com/v5/public/spot",
        futures_business_ws_default: "wss://stream.bybit.com/v5/public/linear",
        spot_private_ws_default: "wss://stream.bybit.com/v5/private",
        futures_private_ws_default: "wss://stream.bybit.com/v5/private",
    },
    markets: MARKETS,
    // 600 requests per 5s per IP: bybit-exchange.github.io/docs/v5/rate-limit
    // ("IP rate limit"). Bybit's per-UID trading limits are a separate,
    // narrower pool this budget does not model.
    rest: RestRateDeclaration::fixed(600, Duration::from_secs(5)),
    // EXI's own choice: Bybit publishes no exchange-time comparison tolerance.
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: false,
    // The spot and linear routes answer the offer with `permessage-deflate;
    // server_no_context_takeover; client_no_context_takeover`.
    public_deflate: true,
    // 36 characters of letters, digits, '-' or '_':
    // https://bybit-exchange.github.io/docs/v5/order/create-order
    client_order_id: ClientOrderIdRule::new(36, false).with_additional_ascii_characters(b"-_"),
};
