//! Gate's public products and classic Spot/USDT-perpetual account declaration.

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthSequence, MarketDeclaration, RestPath,
    RestRateDeclaration, StaleDeltaRule, VenueDeclaration,
};

use crate::venue::paging::{HistoryCursorRule, HistoryPaging};
use exi_contract::v1;
use std::time::Duration;

/// Gate's public Spot and futures API inventory.
pub const PUBLIC_UNSUPPORTED_CITATION: &str = "https://www.gate.com/docs/developers/apiv4/en/";

/// Published linear futures margin formulas, read with the public tier table.
pub fn margin_method() -> v1::MarginMethod {
    const INITIAL: &str =
        "https://www.gate.com/help/futures/futures/22148/calculation-of-initial-margin";
    const MAINTENANCE: &str =
        "https://www.gate.com/help/futures/futures/38042/maintenance-margin-calculation";
    const COST: &str = "https://www.gate.com/help/futures/futures/22156/order-cost-calculation";
    const RISK: &str = "https://www.gate.com/help/futures/futures-logic/22162/risk-limit";
    const ORDERS: &str =
        "https://www.gate.com/docs/developers/apiv4/en/futures/#create-a-futures-order";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: COST.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            value: v1::MarginClosingFee::FixedExitRate as i32,
            documentation_url: INITIAL.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::CrossMarkIsolatedEntryPrice as i32,
            documentation_url: INITIAL.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::LargerSideAtMark as i32,
            documentation_url: RISK.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::LargerHeldSide as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: COST.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: COST.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::CumulativeTierRates as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::OrderCostWithinAvailable as i32,
            documentation_url: COST.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::Positions,
    v1::ExecutionOperation::FundingIncome,
    v1::ExecutionOperation::DerivativesConfiguration,
    v1::ExecutionOperation::SetLeverage,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
];

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // Fill fee_currency is documented, but no market-wide charge rule.
        // https://www.gate.com/docs/developers/apiv4/en/#spot
        spot_commission_asset_rule: None,
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::new("/api/v4/spot/currency_pairs"),
        catalog_paging: CatalogPaging::Single,
        catalog_weight: 1,
        time: RestPath::new("/api/v4/spot/time"),
        time_weight: 1,
        kline_page_cap: Some(1_000),
        kline_retention_candles: None,
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DepthSequence {
            continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,
            stale_delta: StaleDeltaRule::Always,
            declared_reset_on_backwards: false,
            snapshots_on_own_stream: false,
        },
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::new("/api/v4/futures/usdt/contracts"),
        catalog_paging: CatalogPaging::Single,
        catalog_weight: 1,
        time: RestPath::new("/api/v4/spot/time"),
        time_weight: 1,
        kline_page_cap: Some(2_000),
        kline_retention_candles: None,
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DepthSequence {
            continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,
            stale_delta: StaleDeltaRule::Always,
            declared_reset_on_backwards: false,
            snapshots_on_own_stream: false,
        },
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    venue: v1::ExiVenue::Gateio,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_GATEIO_API_KEY",
        api_secret_env: "EXI_GATEIO_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.gateio.ws",
        futures_rest_default: "https://api.gateio.ws",
        spot_public_ws_default: "wss://api.gateio.ws/ws/v4/",
        futures_public_ws_default: "wss://fx-ws.gateio.ws/v4/ws/usdt",
        spot_business_ws_default: "wss://api.gateio.ws/ws/v4/",
        futures_business_ws_default: "wss://fx-ws.gateio.ws/v4/ws/usdt",
        spot_private_ws_default: "wss://api.gateio.ws/ws/v4/",
        futures_private_ws_default: "wss://fx-ws.gateio.ws/v4/ws/usdt",
    },
    markets: MARKETS,
    wallets: &[v1::WalletKind::Spot, v1::WalletKind::Futures],
    rest: RestRateDeclaration {
        native_limit_published: false,
        ..RestRateDeclaration::fixed(200, Duration::from_secs(10))
    },
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(100),
    historical_request_weight: 1,
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::VenueProgress,
        check_deadline: true,
    },
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: false,
    // The spot and futures servers answer the offer without an extension.
    public_deflate: false,
    client_order_id: ClientOrderIdRule::new(28, false),
};
