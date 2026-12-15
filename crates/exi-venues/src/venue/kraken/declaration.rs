//! Kraken's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryFailure, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::rest_authority::DecayingRateLimitDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthContinuity, DepthSequence, MarketDeclaration, RestPath,
    RestRateDeclaration, VenueDeclaration,
};

/// Kraken's published futures analytics inventory.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://docs.kraken.com/api/docs/futures-api/charts/market-analytics";

// Funding settles at the end of each one-hour period.
// https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications
// https://support.kraken.com/articles/360022835911-inverse-crypto-collateral-perpetual-contract-specifications-derivatives
pub(super) const FUNDING_PERIOD_MS: i64 = 3_600_000;

// Lowest published tier: 60 / 80 / 225 open orders per pair.
// https://docs.kraken.com/exchange/guides/general/ratelimits
pub(super) const SPOT_SYMBOL_LIVE_ORDER_CAP: u32 = 60;
/// Professional `marginLevels`, not retail or portfolio margin. The instruments
/// endpoint states rates and bounds, not the order-cost formulas represented by
/// MarginMethod. Keep those facts unpublished rather than infer them from rates.
pub fn margin_method() -> v1::MarginMethod {
    const SOURCE: &str = "https://docs.kraken.com/api-reference/instrument-details/get-instruments";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            value: v1::MarginClosingFee::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            value: v1::MarginTierExposure::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::Unpublished as i32,
            documentation_url: SOURCE.to_owned(),
        }),
    }
}

// /api/history has its own 100-point pool, replenished over ten minutes.
// https://docs.kraken.com/exchange/guides/futures/ratelimits
pub(super) static FUTURES_HISTORY_POOL: crate::rest_authority::AuthenticatedRatePool =
    crate::rest_authority::AuthenticatedRatePool {
        name: "futures-history",
        capacity_units: 100 * 6_000,
        units_per_point: 6_000,
        decay_units_per_ms: 1,
    };

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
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
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::TransferHistory,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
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
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::EditBatchOrders,
    v1::ExecutionOperation::PositionHistory,
    v1::ExecutionOperation::DerivativesConfiguration,
    v1::ExecutionOperation::SetLeverage,
];

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // fcib/fciq are preferences, not a definite commission asset.
        // https://docs.kraken.com/api/docs/rest-api/add-order/
        spot_commission_asset_rule: None,
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::new("/0/public/AssetPairs"),
        catalog_paging: CatalogPaging::Single,
        // 1 point: docs.kraken.com/api/docs/guides/spot-rest-ratelimits/
        // ("All API calls increase this counter by 1" except AddOrder/CancelOrder).
        catalog_weight: 1,
        time: RestPath::new("/0/public/Time"),
        time_weight: 1,
        // The spot OHLC endpoint serves at most 720 candles a page, and only
        // the 720 most recent of each interval.
        kline_page_cap: Some(720),
        kline_retention_candles: Some(720),
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DepthSequence::PLAIN,
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::new("/derivatives/api/v3/instruments"),
        catalog_paging: CatalogPaging::Single,
        // EXI's own choice: docs.kraken.com/api/docs/guides/futures-rate-limits/
        // states public /derivatives endpoints carry no cost against the
        // budget below.
        catalog_weight: 1,
        time: RestPath::new("/derivatives/api/v3/tickers"),
        time_weight: 1,
        kline_page_cap: None,
        kline_retention_candles: None,
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        // The book channel numbers each subscription's messages, one product
        // per subscription: the number chains one book on one connection, and
        // another connection can number the same update differently.
        // https://docs.kraken.com/exchange/api-reference/futures-websocket/book
        depth: DepthSequence {
            continuity: DepthContinuity::ConnectionInstrumentSequence,
            ..DepthSequence::PLAIN
        },
    },
];

// Kraken meters its REST usage as decaying point pools rather than fixed
// windows: the spot API pool (15 points at 3,000 units each, one unit per
// millisecond), the spot trading pool, and the futures pool.
// Spot API pool, 15 max / -0.33 per second decay: matches the Starter tier at
// docs.kraken.com/api/docs/guides/spot-rest-ratelimits/ (Intermediate is 20 at
// -0.5/s, Pro is 20 at -1/s; EXI declares the most conservative tier).
const SPOT_REST_CAPACITY_UNITS: u64 = 15 * 3_000;
// Spot trading pool, 60 max / -1 per second decay: does not match either
// tier currently published at
// support.kraken.com/articles/360045239571-trading-rate-limits (Standard 125
// at -2.34/s, "Verified with Higher Limits" 180 at -3.75/s); EXI's number is
// more conservative than both current tiers.
const SPOT_TRADING_CAPACITY_UNITS: u64 = 60 * 1_000;
// Futures pool, 500 max, refilling over 10s: "clients can spend up to 500
// every 10 seconds": docs.kraken.com/api/docs/guides/futures-rate-limits/.
const FUTURES_CAPACITY_UNITS: u64 = 500 * 1_000;

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    wallets: &[v1::WalletKind::Spot, v1::WalletKind::Futures],
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::Unique {
            empty_token_ends: false,
            repeated: HistoryFailure::Decode,
        },
        check_deadline: false,
    },
    historical_request_weight: 1,
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(50),
    venue: v1::ExiVenue::Kraken,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_KRAKEN_API_KEY",
        api_secret_env: "EXI_KRAKEN_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: Some("EXI_KRAKEN_FUTURES_API_KEY"),
        futures_api_secret_env: Some("EXI_KRAKEN_FUTURES_API_SECRET"),
        spot_rest_default: "https://api.kraken.com",
        futures_rest_default: "https://futures.kraken.com",
        spot_public_ws_default: "wss://ws.kraken.com/v2",
        futures_public_ws_default: "wss://futures.kraken.com/ws/v1",
        spot_business_ws_default: "wss://ws.kraken.com/v2",
        futures_business_ws_default: "wss://futures.kraken.com/ws/v1",
        spot_private_ws_default: "wss://ws-auth.kraken.com/v2",
        futures_private_ws_default: "wss://futures.kraken.com/ws/v1",
    },
    markets: MARKETS,
    rest: RestRateDeclaration {
        native_limit_published: true,

        shared_capacity: 10_000,
        spot_capacity: 10_000,
        futures_capacity: 10_000,
        window: Duration::from_secs(1),
        decaying: [
            Some(DecayingRateLimitDefinition {
                market_type: v1::MarketType::Spot,
                kind: v1::RateLimitWindowKind::RequestWeight,
                capacity_units: SPOT_REST_CAPACITY_UNITS,
                units_per_point: 3_000,
                decay_units_per_ms: 1,
            }),
            Some(DecayingRateLimitDefinition {
                market_type: v1::MarketType::Spot,
                kind: v1::RateLimitWindowKind::OrderCount,
                capacity_units: SPOT_TRADING_CAPACITY_UNITS,
                units_per_point: 1_000,
                decay_units_per_ms: 1,
            }),
            Some(DecayingRateLimitDefinition {
                market_type: v1::MarketType::Futures,
                kind: v1::RateLimitWindowKind::RequestWeight,
                capacity_units: FUTURES_CAPACITY_UNITS,
                units_per_point: 1_000,
                decay_units_per_ms: 50,
            }),
        ],
    },
    // EXI's own choice: Kraken publishes no exchange-time comparison tolerance.
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: true,
    // The spot and futures servers answer the offer without an extension.
    public_deflate: false,
    // Kraken's free-text cl_ord_id accepts ASCII, including hyphens.
    // docs.kraken.com/api/blog/cl-ord-id/#format-and-performance-details.
    client_order_id: ClientOrderIdRule::new(18, false),
};
