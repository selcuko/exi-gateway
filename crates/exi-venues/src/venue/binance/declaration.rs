//! Binance's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthSequence, FillsHistoryRetention, MarketDeclaration,
    RestPath, RestRateDeclaration, StaleDeltaRule, VenueDeclaration,
};

/// Public API inventory used for cells Binance does not offer on Spot.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://developers.binance.com/docs/binance-spot-api-docs/web-socket-streams";

/// USD-M method carried by the current replay. No tier numbers are static.
pub fn margin_method() -> v1::MarginMethod {
    const MARGIN: &str =
        "https://www.binance.com/en/support/faq/detail/4f83b65d83654b5e933f85ef12bf769d";
    const COST: &str =
        "https://www.binance.com/en/support/faq/detail/87fa7ee33b574f7084d42bd2ce2e463b";
    const BALANCE: &str = "https://www.binance.com/en/blog/futures/457299340443288694";
    const BRACKETS: &str = "https://developers.binance.com/docs/derivatives/usds-margined-futures/account/rest-api/Notional-and-Leverage-Brackets";
    const ORDERS: &str = "https://developers.binance.com/docs/derivatives/usds-margined-futures/trade/rest-api/New-Order";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::No as i32,
            documentation_url: COST.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            value: v1::MarginClosingFee::None as i32,
            documentation_url: COST.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::SideMax as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::InitialMarginTimesLeverage as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::HeldSides as i32,
            documentation_url: BRACKETS.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::No as i32,
            documentation_url: BALANCE.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::MarginLessInitial as i32,
            documentation_url: BALANCE.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::Refuse as i32,
            documentation_url: BRACKETS.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::No as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::IncrementalMarginAndLoss as i32,
            documentation_url: MARGIN.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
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
    v1::ExecutionOperation::ExecutionConstraints,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::TransferLimits,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::AccountLedger,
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
    v1::ExecutionOperation::LeverageBrackets,
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ExecutionConstraints,
];

/// Until a connection's first delta, a depth delta that does not pass the
/// last applied sequence is stale.
const DEPTH: DepthSequence = DepthSequence {
    continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,

    stale_delta: StaleDeltaRule::BeforeFirstDelta,
    declared_reset_on_backwards: false,
    snapshots_on_own_stream: false,
};

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // Ordinary fees, excluding discount-token payment.
        // https://developers.binance.com/docs/binance-spot-api-docs/faqs/commission_faq
        spot_commission_asset_rule: Some(
            crate::venue::declaration::SpotCommissionAssetRule::Received,
        ),
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::new("/api/v3/exchangeInfo"),
        catalog_paging: CatalogPaging::Single,
        // Weight 20: developers.binance.com/docs/binance-spot-api-docs/rest-api/general-endpoints.
        catalog_weight: 20,
        time: RestPath::new("/api/v3/time"),
        time_weight: 1,
        kline_page_cap: None,
        kline_retention_candles: None,
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::new("/fapi/v1/exchangeInfo"),
        catalog_paging: CatalogPaging::Single,
        // Weight 1: developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Exchange-Information.
        catalog_weight: 1,
        time: RestPath::new("/fapi/v1/time"),
        time_weight: 1,
        kline_page_cap: None,
        kline_retention_candles: None,
        // "Only support querying trade in the past 3 months":
        // developers.binance.com/docs/derivatives/usd-s-margined-futures/market-data/rest-api.
        fills_history_retention: Some(FillsHistoryRetention::CalendarMonths(3)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    // Cross-margin and portfolio-margin are not served.
    wallets: &[v1::WalletKind::Spot, v1::WalletKind::Futures],
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::VenueProgress,
        check_deadline: true,
    },
    // Binance's published spot Kline weight; futures weights follow the page
    // size (public_adapter.rs).
    historical_request_weight: 2,
    // EXI chooses one stream per connection.
    // Binance allows 1,024 streams per connection, but its WebSocket hosts are
    // in Tokyo, about 300 ms from the hosts that run EXI. One connection
    // carrying every futures book stream was reset four times in ten minutes;
    // twelve one-stream connections carrying the same data had none
    // (docs/venues/binance.md).
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(1),
    venue: v1::ExiVenue::Binance,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_BINANCE_API_KEY",
        api_secret_env: "EXI_BINANCE_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.binance.com",
        futures_rest_default: "https://fapi.binance.com",
        spot_public_ws_default: "wss://stream.binance.com/ws",
        futures_public_ws_default: "wss://fstream.binance.com/public/ws",
        spot_business_ws_default: "wss://stream.binance.com/ws",
        futures_business_ws_default: "wss://fstream.binance.com/public/ws",
        spot_private_ws_default: "wss://ws-api.binance.com/ws-api/v3",
        futures_private_ws_default: "wss://fstream.binance.com/private/ws",
    },
    markets: MARKETS,
    // Binance limits spot and USD-M futures request weight separately per IP,
    // 6,000 and 2,400 a minute as each API's exchangeInfo rateLimits states,
    // and reports each API's count in its answers. The whole-venue budgets
    // hold both, so only the per-API budgets bind.
    // Spot 6,000/min: developers.binance.com/docs/binance-spot-api-docs/rest-api/limits.
    // Futures 2,400/min: developers.binance.com/docs/derivatives/usds-margined-futures/general-info
    // (the same page states a separate ORDERS limit of 1,200/min, which EXI does not budget here).
    rest: RestRateDeclaration {
        shared_capacity: 8_400,
        spot_capacity: 6_000,
        futures_capacity: 2_400,
        ..RestRateDeclaration::fixed(6_000, Duration::from_secs(60))
    },
    // EXI's own choice: Binance publishes no exchange-time comparison tolerance.
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: false,
    // The spot and USD-M stream hosts answer the offer with `permessage-deflate;
    // server_no_context_takeover; client_max_window_bits=15`.
    public_deflate: true,
    // 36 bytes of letters, digits, '-', '_', '.', ':' or '/'. Was
    // `exi_contract::MAX_CLIENT_ORDER_ID_LENGTH`.
    client_order_id: ClientOrderIdRule::new(36, false),
};
