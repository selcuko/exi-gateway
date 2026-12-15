//! MEXC's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthSequence, FillsHistoryRetention, MarketDeclaration,
    RestPath, RestRateDeclaration, StaleDeltaRule, VenueDeclaration,
};

/// MEXC's published contract-market feed inventory.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://mexcdevelop.github.io/apidocs/contract_v1_en/";

// Spot: 500 unfilled orders across the account, shared by all symbols.
// https://mexcdevelop.github.io/apidocs/spot_v3_en/#faq
pub(super) const SPOT_LIVE_ORDER_CAP: u32 = 500;

/// Linear futures terms. The public schedule needs no selected margin mode.
pub fn margin_method() -> v1::MarginMethod {
    const MARGIN: &str =
        "https://www.mexc.com/support/article/mexc-margin-calculation-guide-312054740132052992";
    const LIQUIDATION: &str =
        "https://www.mexc.com/support/article/faq-on-liquidation-for-futures-trading-8123281969561";
    const TERMINOLOGY: &str =
        "https://www.mexc.com/support/article/futures-trading-page-terminology-guide-7951093588505";
    const BALANCE: &str =
        "https://www.mexc.com/support/article/mexc-futures-calculation-guide-312060306409668608";
    const ORDERS: &str = "https://mexcdevelop.github.io/apidocs/contract_v1_en/";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            // MEXC's estimated opening fee depends on maker or taker execution.
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            // Position margin includes closing fees; reserve arithmetic needs measurement.
            value: v1::MarginClosingFee::Unpublished as i32,
            documentation_url: TERMINOLOGY.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::PositionAtEntryPrice as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            // Opening limits count held and pending opening contracts; maintenance uses held.
            value: v1::MarginTierExposure::Unpublished as i32,
            documentation_url: LIQUIDATION.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            value: v1::MarginMaintenanceBasis::HeldSidesAtEntryPrice as i32,
            documentation_url: LIQUIDATION.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: BALANCE.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::None as i32,
            documentation_url: MARGIN.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::No as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            // Adverse opening loss and closing-fee reserve arithmetic remain unmeasured.
            value: v1::MarginOpeningBalanceTest::Unpublished as i32,
            documentation_url: MARGIN.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::TransferHistory,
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
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExecutionConstraints,
];

const FUTURES_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::TransferHistory,
    v1::ExecutionOperation::SubAccounts,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::PositionHistory,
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
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::TransferQuery,
    v1::ExecutionOperation::ExecutionConstraints,
];

const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // Ordinary fees, excluding discount-token payment.
        // https://www.mexc.com/learn/article/must-read-for-new-users-11-mexc-spot-trading-faqs/1
        spot_commission_asset_rule: Some(
            crate::venue::declaration::SpotCommissionAssetRule::Received,
        ),
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::new("/api/v3/exchangeInfo"),
        catalog_paging: CatalogPaging::Single,
        // MEXC documents this read at IP weight 25 against Spot's independent
        // limit of 500 per 10s per endpoint:
        // https://www.mexc.com/api-docs/spot-v3/market-data-endpoints/exchange-information
        // EXI's one MEXC budget uses the conservative futures rule of 20 units
        // per 2s, so every declared weight must fit. Charging 10 admits at most
        // two reads per 2s; ten reads carry 250 of Spot's 500 weight per 10s.
        catalog_weight: 10,
        time: RestPath::new("/api/v3/time"),
        time_weight: 1,
        // A 2026-10-10 public request for 1,000 closed candles still returned 500.
        kline_page_cap: Some(500),
        kline_retention_candles: None,
        // "Only trades within the last month can be queried":
        // mexc.co/api-docs/spot-v3/spot-account-trade/account-trade-list.
        fills_history_retention: Some(FillsHistoryRetention::Days(30)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        // A delta that ends at or before the snapshot it follows is already
        // in that snapshot.
        depth: DepthSequence {
            continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,

            stale_delta: StaleDeltaRule::BeforeFirstDelta,
            declared_reset_on_backwards: false,
            snapshots_on_own_stream: false,
        },
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: FUTURES_OPERATIONS,
        catalog: RestPath::new("/api/v1/contract/detail"),
        catalog_paging: CatalogPaging::Single,
        // 1 call/5s: mexcdevelop.github.io/apidocs/contract_v1_en/#introduction
        // ("Contract Detail"); distinct from the shared budget below, which
        // models the futures "standard trading endpoints" limit instead.
        catalog_weight: 1,
        time: RestPath::new("/api/v1/contract/ping"),
        time_weight: 1,
        kline_page_cap: Some(2000),
        kline_retention_candles: None,
        fills_history_retention: None,
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        // A futures depth delta that does not pass the last applied sequence
        // is stale. The 20-level snapshot arrives on its own channel,
        // `push.depth.full`, several times a second, and its `version` falls
        // anywhere against the merged delta ranges of `push.depth`.
        depth: DepthSequence {
            continuity: crate::venue::declaration::DepthContinuity::InstrumentSequence,

            stale_delta: StaleDeltaRule::Always,
            declared_reset_on_backwards: false,
            snapshots_on_own_stream: true,
        },
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    wallets: &[v1::WalletKind::Spot, v1::WalletKind::Futures],
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::VenueProgress,
        check_deadline: false,
    },
    historical_request_weight: 1,
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(30),
    venue: v1::ExiVenue::Mexc,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_MEXC_API_KEY",
        api_secret_env: "EXI_MEXC_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.mexc.com",
        futures_rest_default: "https://contract.mexc.com",
        spot_public_ws_default: "wss://wbs-api.mexc.com/ws",
        futures_public_ws_default: "wss://contract.mexc.com/edge",
        spot_business_ws_default: "wss://wbs-api.mexc.com/ws",
        futures_business_ws_default: "wss://contract.mexc.com/edge",
        spot_private_ws_default: "wss://wbs-api.mexc.com/ws",
        futures_private_ws_default: "wss://contract.mexc.com/edge",
    },
    markets: MARKETS,
    // MEXC documents two REST rates for the reads and mutations EXI sends.
    // Futures allows 20 requests every 2s on its standard trading endpoints:
    // mexcdevelop.github.io/apidocs/contract_v1_en/#introduction. Spot gives
    // each endpoint with IP limits an independent 500 requests every 10s:
    // mexcdevelop.github.io/apidocs/spot_v3_en/#limits. A declaration carries
    // one window for its venue-wide, spot and futures pools, so the two
    // documented rates cannot both be stated here; the shared budget holds
    // futures' 20/2s, the tighter of the two, and is therefore conservative
    // for spot.
    rest: RestRateDeclaration::fixed(20, Duration::from_secs(2)),
    // EXI's own choice. MEXC's signing recvWindow (a different mechanism)
    // defaults to 10s, caps at 60s, and recommends against 30s or more:
    // mexcdevelop.github.io/apidocs/spot_v3_en/#introduction.
    clock_offset_tolerance_ms: 30_000,
    book_recovery_resubscribes: false,
    // The spot and futures servers answer the offer without an extension.
    public_deflate: false,
    // 32 ASCII bytes; EXI keeps the wire charset. Length source:
    // www.mexc.com/announcements/article/updates-to-client-order-id-of-spot-open-api-4413026946201.
    client_order_id: ClientOrderIdRule::new(32, false),
};
