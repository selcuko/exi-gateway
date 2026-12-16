//! KuCoin's declared facts. Nothing here performs I/O or reads a frame.

use crate::venue::paging::{HistoryCursorRule, HistoryPaging};
use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthContinuity, DepthSequence, FillsHistoryRetention,
    MarketDeclaration, RestPath, RestRateDeclaration, StaleDeltaRule, VenueDeclaration,
};

/// KuCoin's published futures statistics inventory.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://www.kucoin.com/docs-new/v2/rest/ua/get-futures-open-interest";

// Spot: 200 active orders per pair (and 2,000 across the account).
// https://www.kucoin.com/docs-new/rest/spot-trading/orders/add-order
pub(super) const SPOT_SYMBOL_LIVE_ORDER_CAP: u32 = 200;

/// Classic linear isolated margin: the public risk-limit tiers apply only here.
pub fn margin_method() -> v1::MarginMethod {
    const COST: &str = "https://www.kucoin.com/support/48142946141513";
    const ISOLATED: &str = "https://www.kucoin.com/support/35081196925209";
    const RISK: &str = "https://www.kucoin.com/support/26693511734809";
    const CLOSING: &str =
        "https://www.kucoin.com/announcement/de-update-to-the-isolated-margin-calculation-formula";
    const MAINTENANCE: &str = "https://www.kucoin.com/announcement/nl-kucoin-s-supplemental-notice-on-the-optimization-of-the-isolated-margin-calculation-formula";
    const BALANCE: &str = "https://www.kucoin.com/announcement/en-announcement-on-optimizing-the-calculation-of-cross-margin-isolated-margin-available-balance-and-futures-account-transferable-amount-12-26";
    const ORDERS: &str = "https://www.kucoin.com/docs-new/rest/futures-trading/orders/add-order";
    v1::MarginMethod {
        opening_fee_in_order_cost: Some(v1::MarginBooleanFact {
            value: v1::MarginBoolean::Yes as i32,
            documentation_url: COST.to_owned(),
        }),
        closing_fee: Some(v1::MarginClosingFeeFact {
            // No closing reserve; the liquidation fee is separate.
            value: v1::MarginClosingFee::None as i32,
            documentation_url: CLOSING.to_owned(),
        }),
        initial_margin_basis: Some(v1::MarginInitialBasisFact {
            value: v1::MarginInitialBasis::IsolatedPositionAtEntryPrice as i32,
            documentation_url: ISOLATED.to_owned(),
        }),
        tier_exposure_basis: Some(v1::MarginTierExposureFact {
            // Each side uses entry value and a user-selected risk level.
            value: v1::MarginTierExposure::Unpublished as i32,
            documentation_url: RISK.to_owned(),
        }),
        maintenance_basis: Some(v1::MarginMaintenanceBasisFact {
            // Principal maintenance; the clearance-fee rate is unresolved.
            value: v1::MarginMaintenanceBasis::HeldSides as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        resting_order_loss: Some(v1::MarginBooleanFact {
            // Adverse resting-order loss needs account measurement.
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: COST.to_owned(),
        }),
        available_balance_basis: Some(v1::MarginAvailableBalanceFact {
            // Wallet plus negative cross PnL, less reserved and frozen funds.
            value: v1::MarginAvailableBalance::Unpublished as i32,
            documentation_url: BALANCE.to_owned(),
        }),
        missing_tier_deduction: Some(v1::MarginMissingDeductionFact {
            value: v1::MarginMissingDeduction::None as i32,
            documentation_url: MAINTENANCE.to_owned(),
        }),
        hedge_close_reduce_only: Some(v1::MarginBooleanFact {
            // Automatic hedge-close treatment needs account measurement.
            value: v1::MarginBoolean::Unpublished as i32,
            documentation_url: ORDERS.to_owned(),
        }),
        opening_order_balance_test: Some(v1::MarginOpeningBalanceTestFact {
            value: v1::MarginOpeningBalanceTest::InitialMarginAndEntryFeeWithinAvailable as i32,
            documentation_url: COST.to_owned(),
        }),
    }
}

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::PlaceBatchOrders,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::TransferLimits,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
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
    v1::ExecutionOperation::LoanMutation,
    v1::ExecutionOperation::BorrowCapacity,
    v1::ExecutionOperation::ExternalTransferHistory,
    v1::ExecutionOperation::ExecutionConstraints,
];

/// KuCoin's join procedure discards a delta whose `sequenceEnd` is at or below
/// the sequence of the REST snapshot it is played back against, so such a
/// delta is stale until the connection has applied its first delta.
/// https://www.kucoin.com/docs-new/3470068w0.md (spot)
/// https://www.kucoin.com/docs-new/3470082w0.md (futures)
const DEPTH: DepthSequence = DepthSequence {
    continuity: DepthContinuity::InstrumentSequence,
    stale_delta: StaleDeltaRule::BeforeFirstDelta,
    declared_reset_on_backwards: false,
    snapshots_on_own_stream: false,
};

// KuCoin futures serves market data and history only.
const MARKETS: &[MarketDeclaration] = &[
    MarketDeclaration {
        market: v1::MarketType::Spot,
        // The catalog publishes feeCurrency per instrument; no market-wide rule.
        // https://www.kucoin.com/docs-new/rest/spot-trading/market-data/get-symbol
        spot_commission_asset_rule: None,
        public: true,
        operations: SPOT_OPERATIONS,
        catalog: RestPath::new("/api/v2/symbols"),
        catalog_paging: CatalogPaging::Single,
        // Weight 4 (Public pool): kucoin.com/docs-new/rest/spot-trading/market-data/get-all-symbols.
        catalog_weight: 4,
        time: RestPath::new("/api/v1/timestamp"),
        time_weight: 3,
        kline_page_cap: None,
        kline_retention_candles: None,
        // Spot trade history keeps filled orders for seven days:
        // kucoin.com/docs-new/rest/spot-trading/orders/get-trade-history.md.
        fills_history_retention: Some(FillsHistoryRetention::Days(7)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
    MarketDeclaration {
        market: v1::MarketType::Futures,
        spot_commission_asset_rule: None,
        public: true,
        operations: &[],
        catalog: RestPath::new("/api/v1/contracts/active"),
        catalog_paging: CatalogPaging::Single,
        // Weight 3: kucoin.com/docs-new/rest/futures-trading/market-data/get-all-symbols.
        catalog_weight: 3,
        time: RestPath::new("/api/v1/timestamp"),
        time_weight: 2,
        // Classic futures candles are capped at 200 by the current guide.
        kline_page_cap: Some(200),
        kline_retention_candles: None,
        // Futures trade history retains up to three months:
        // kucoin.com/docs-new/rest/futures-trading/orders/get-trade-history.md.
        fills_history_retention: Some(FillsHistoryRetention::CalendarMonths(3)),
        placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
        depth: DEPTH,
    },
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    wallets: &[
        v1::WalletKind::Spot,
        v1::WalletKind::CrossMargin,
        v1::WalletKind::Funding,
    ],
    // Every Classic history answer names its own page, and a walk continues only
    // while that page is the one EXI asked for. The caller's deadline is checked
    // between pages too, so a walk nobody waits for stops instead of spending
    // the account's REST budget to its end.
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::VenueProgress,
        check_deadline: true,
    },
    historical_request_weight: 3,
    public_session_limit: crate::venue::declaration::PublicSessionLimit::Topics(300),
    venue: v1::ExiVenue::Kucoin,
    administration: false,
    // Neutral account configuration admits a Futures or Unified wallet.
    // KuCoin's admitted wallets are Classic spot, cross margin and funding.
    account_configuration: false,
    definition: VenueDefinition {
        api_key_env: "EXI_KUCOIN_API_KEY",
        api_secret_env: "EXI_KUCOIN_API_SECRET",
        api_passphrase_env: Some("EXI_KUCOIN_API_PASSPHRASE"),
        account_uid_env: Some("EXI_KUCOIN_ACCOUNT_UID"),
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.kucoin.com",
        futures_rest_default: "https://api-futures.kucoin.com",
        spot_public_ws_default: "wss://ws-api-spot.kucoin.com",
        futures_public_ws_default: "wss://ws-api-futures.kucoin.com",
        spot_business_ws_default: "wss://ws-api-spot.kucoin.com",
        futures_business_ws_default: "wss://ws-api-futures.kucoin.com",
        spot_private_ws_default: "wss://ws-api-spot.kucoin.com",
        futures_private_ws_default: "wss://ws-api-futures.kucoin.com",
    },
    markets: MARKETS,
    // KuCoin enforces weighted 30-second pools. Its request client owns the
    // finer Spot/Public/Management split and response headers.
    // Public is IP-scoped at 2,000/30s. Authenticated client pools retain
    // Spot 4,000/30s and Management 2,000/30s:
    // kucoin.com/docs-new/rate-limit-rule-classic.
    rest: RestRateDeclaration {
        native_limit_published: true,

        shared_capacity: 2_000,
        spot_capacity: 4_000,
        futures_capacity: 2_000,
        window: Duration::from_secs(30),
        decaying: [None, None, None],
    },
    // EXI's own choice: KuCoin publishes no exchange-time comparison tolerance.
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: false,
    // The spot and futures servers a public token names answer the offer with
    // `permessage-deflate`, then send every message uncompressed, so an offer
    // would cost the connection its codec and save nothing.
    public_deflate: false,
    // 36 bytes of letters, digits, '-', '_', '.', ':' or '/'. Was
    // `exi_contract::MAX_CLIENT_ORDER_ID_LENGTH`.
    client_order_id: ClientOrderIdRule::new(36, false),
};
