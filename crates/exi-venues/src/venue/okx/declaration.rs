//! OKX's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryFailure, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthSequence, FillsHistoryRetention, MarketDeclaration,
    RestPath, RestRateDeclaration, StaleDeltaRule, VenueDeclaration,
};

/// OKX's published public-data inventory, including Spot taker volume.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-taker-volume";

// Spot and futures: 500 pending orders per trading symbol.
// https://www.okx.com/docs-v5/en/#order-book-trading-trade
pub(super) const SYMBOL_LIVE_ORDER_CAP: u32 = 500;

/// OKX's published isolated futures margin facts.
pub fn margin_method() -> v1::MarginMethod {
    const COST: &str = "https://www.okx.com/help/borrowing-and-repaying-in-multi-currency-and-portfolio-margin-account-modes";
    const MARGIN: &str = "https://www.okx.com/en-us/help/futures-margin-calculation-rules";
    const TIERS: &str = "https://www.okx.com/help/v-tiered-maintenance-margin-ratio-rules";
    const ISOLATED: &str = "https://www.okx.com/help/vii-introduction-to-the-isolated-mode-of-single-multi-currency-portfolio-margin";
    const BALANCE: &str =
        "https://www.okx.com/help/reasons-for-the-failure-of-opening-and-closing-perpetual-contracts";
    const LIQUIDATION: &str = "https://www.okx.com/en-us/help/forced-liquidation-faq";
    const ORDERS: &str = "https://www.okx.com/en-gb/help/x-basic-order-types";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            // OKX reserves an estimated trading fee, not stated as the taker fee.
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: COST.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            // OKX adds marked value * taker rate to the isolated liquidation threshold.
            value: v1::MarginClosingFee::Unpublished as i32,
            documentation_url: LIQUIDATION.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::IsolatedPositionAtEntryPrice as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::HeldSidesSeparately as i32,
            documentation_url: TIERS.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::HeldSides as i32,
            documentation_url: ISOLATED.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            // OKX states order loss in opening cost, not for every resting order.
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            // OKX excludes isolated unrealized PnL from funds for opening positions.
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: BALANCE.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::None as i32,
            documentation_url: ISOLATED.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            // OKX requires the order's currency cost to fit its available balance.
            value: v1::MarginOpeningBalanceTest::Unpublished as i32,
            documentation_url: ISOLATED.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::ExecutionConstraints,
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
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::CancelReplaceOrder,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExternalTransferHistory,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::PositionHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::TransferLimits,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::CancelReplaceOrder,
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
    v1::ExecutionOperation::ExternalTransferHistory,
];

/// OKX explicitly permits a books sequence counter to move backwards; a
/// backwards move both prior watermarks agree on is its declared reset.
const DEPTH: DepthSequence = DepthSequence {
    continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,

    stale_delta: StaleDeltaRule::Never,
    declared_reset_on_backwards: true,
    snapshots_on_own_stream: false,
};

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // Ordinary fees, excluding discount-token payment.
        // https://www.okx.com/help/trading-fee-rules-faq
        spot_commission_asset_rule: Some(
            crate::venue::declaration::SpotCommissionAssetRule::Received,
        ),
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::with_query("/api/v5/public/instruments", "instType=SPOT"),
        catalog_paging: CatalogPaging::Single,
        // OKX has no per-call weight; 1 call costs 1 of the endpoint's own
        // request-count limit (20/2s for "Get instruments": see below).
        catalog_weight: 1,
        time: RestPath::new("/api/v5/public/time"),
        time_weight: 1,
        // The history endpoint serves at most 300 candles a page.
        kline_page_cap: Some(300),
        kline_retention_candles: None,
        // Fills history keeps the last three months:
        // https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-months.
        fills_history_retention: Some(FillsHistoryRetention::CalendarMonths(3)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::with_query("/api/v5/public/instruments", "instType=SWAP"),
        catalog_paging: CatalogPaging::Single,
        catalog_weight: 1,
        time: RestPath::new("/api/v5/public/time"),
        time_weight: 1,
        kline_page_cap: Some(300),
        kline_retention_candles: None,
        // The fills-history endpoint serves the swap market's same three
        // months: https://www.okx.com/docs-v5/en/#order-book-trading-trade-get-transaction-details-last-3-months.
        fills_history_retention: Some(FillsHistoryRetention::CalendarMonths(3)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    wallets: &[
        v1::WalletKind::Spot,
        v1::WalletKind::Futures,
        v1::WalletKind::Unified,
        v1::WalletKind::Funding,
    ],
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::Unique {
            empty_token_ends: false,
            repeated: HistoryFailure::Dependency,
        },
        check_deadline: false,
    },
    historical_request_weight: 1,
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(400),
    venue: v1::ExiVenue::Okx,
    administration: true,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_OKX_API_KEY",
        api_secret_env: "EXI_OKX_API_SECRET",
        api_passphrase_env: Some("EXI_OKX_API_PASSPHRASE"),
        account_uid_env: Some("EXI_OKX_ACCOUNT_UID"),
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://openapi.okx.com",
        futures_rest_default: "https://openapi.okx.com",
        spot_public_ws_default: "wss://ws.okx.com:443/ws/v5/public",
        futures_public_ws_default: "wss://ws.okx.com:443/ws/v5/public",
        spot_business_ws_default: "wss://ws.okx.com:443/ws/v5/business",
        futures_business_ws_default: "wss://ws.okx.com:443/ws/v5/business",
        spot_private_ws_default: "wss://ws.okx.com:443/ws/v5/private",
        futures_private_ws_default: "wss://ws.okx.com:443/ws/v5/private",
    },
    markets: MARKETS,
    // OKX publishes independent endpoint limits. This is the outer mixed-
    // endpoint envelope; the OKX client applies the tighter per-endpoint
    // windows (notably fee/config and transfer) before wire I/O.
    // 20/2s matches OKX's default per-endpoint rate, e.g. "Get instruments"
    // (rule "User ID + Instrument Type", not a blanket IP limit):
    // www.okx.com/docs-v5/en/#overview-rate-limits.
    rest: RestRateDeclaration::fixed(20, Duration::from_secs(2)),
    // EXI's own choice: OKX publishes no exchange-time comparison tolerance.
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: true,
    // The public and business routes answer the offer with `permessage-deflate`,
    // but compress weakly: a compressed connection still received about two
    // thirds of the bytes an uncompressed one did.
    public_deflate: false,
    // clOrdId: 32 ASCII bytes, letters and digits only.
    // www.okx.com/docs-v5/en/#order-book-trading-trade-post-place-order.
    client_order_id: ClientOrderIdRule::new(32, true),
};
