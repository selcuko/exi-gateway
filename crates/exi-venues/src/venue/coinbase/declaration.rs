use std::time::Duration;

use exi_contract::v1;

use crate::config_types::VenueDefinition;
use crate::venue::declaration::{
    CatalogPaging, ClientOrderIdRule, DepthContinuity, DepthSequence, MarketDeclaration,
    PublicSessionLimit, RestPath, RestRateDeclaration, VenueDeclaration,
};

use crate::venue::paging::{HistoryCursorRule, HistoryFailure, HistoryPaging};

/// Coinbase International Exchange's documented public gateway surface.
pub const PUBLIC_UNSUPPORTED_CITATION: &str =
    "https://docs.deribit.com/articles/intx-api-migration";

/// The lowest documented per-instrument open-order cap for USDC-settled
/// futures (standard margin: 100 USDC derivatives open orders per instrument).
/// https://support.deribit.com/hc/en-us/articles/31424960796061-Account-order-and-size-limits-default
pub(super) const FUTURES_SYMBOL_LIVE_ORDER_CAP: u32 = 100;

/// Coinbase's documented per-product open-order cap for spot trading.
/// https://docs.cdp.coinbase.com/exchange/concepts/trading
pub(super) const SPOT_SYMBOL_LIVE_ORDER_CAP: u32 = 500;

const SPOT_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::CancelBatchOrders,
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::CancelReplaceOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
];

const GLOBAL_OPERATIONS: &[v1::ExecutionOperation] = &[
    v1::ExecutionOperation::Transfer,
    v1::ExecutionOperation::PlaceConditionalOrder,
    v1::ExecutionOperation::EditConditionalOrder,
    v1::ExecutionOperation::CancelConditionalOrder,
    v1::ExecutionOperation::AccountLedger,
    v1::ExecutionOperation::DerivativesConfiguration,
    v1::ExecutionOperation::SetLeverage,
    v1::ExecutionOperation::SetMarginModel,
    v1::ExecutionOperation::PlaceOrder,
    v1::ExecutionOperation::CancelOrder,
    v1::ExecutionOperation::EditOrder,
    v1::ExecutionOperation::CancelReplaceOrder,
    v1::ExecutionOperation::CancelAllOrders,
    v1::ExecutionOperation::QueryOrder,
    v1::ExecutionOperation::ListOpenOrders,
    v1::ExecutionOperation::AccountSnapshot,
    v1::ExecutionOperation::Balances,
    v1::ExecutionOperation::Positions,
    v1::ExecutionOperation::Fills,
    v1::ExecutionOperation::FundingIncome,
    v1::ExecutionOperation::FeeRates,
    v1::ExecutionOperation::ExecutionConstraints,
    v1::ExecutionOperation::ConditionalOrders,
    v1::ExecutionOperation::OrderHistory,
    v1::ExecutionOperation::ApiKeyInformation,
    v1::ExecutionOperation::SubAccounts,
];

pub static DECLARATION: VenueDeclaration = VenueDeclaration {
    venue: v1::ExiVenue::Coinbase,
    administration: false,
    account_configuration: true,
    definition: VenueDefinition {
        api_key_env: "EXI_COINBASE_API_KEY",
        api_secret_env: "EXI_COINBASE_API_SECRET",
        api_passphrase_env: None,
        account_uid_env: None,
        futures_api_key_env: None,
        futures_api_secret_env: None,
        spot_rest_default: "https://api.coinbase.com",
        futures_rest_default: "https://drb.coinbase.com",
        spot_public_ws_default: "wss://advanced-trade-ws.coinbase.com",
        futures_public_ws_default: "wss://streams.drb.coinbase.com/ws/api/v2",
        spot_business_ws_default: "wss://advanced-trade-ws.coinbase.com",
        futures_business_ws_default: "wss://streams.drb.coinbase.com/ws/api/v2",
        spot_private_ws_default: "wss://advanced-trade-ws-user.coinbase.com",
        futures_private_ws_default: "wss://drb.coinbase.com/ws/api/v2",
    },
    markets: &[
        MarketDeclaration {
            market: v1::MarketType::Spot,
            // Ordinary fees, excluding discount-token payment.
            // https://www.coinbase.com/legal/trading_rules
            spot_commission_asset_rule: Some(
                crate::venue::declaration::SpotCommissionAssetRule::Quote,
            ),
            public: true,
            operations: SPOT_OPERATIONS,
            // Coinbase's 200-row pages shift between requests and skip or
            // repeat products; unlimited, the whole listing is one page.
            catalog: RestPath::with_query(super::catalog::SPOT_CATALOG_PATH, "product_type=SPOT"),
            catalog_paging: CatalogPaging::Cursor {
                parameter: "cursor",
            },
            catalog_weight: 1,
            time: RestPath::new("/api/v3/brokerage/time"),
            time_weight: 1,
            kline_page_cap: Some(350),
            kline_retention_candles: None,
            fills_history_retention: None,
            placement_identity_semantics: v1::PlacementIdentitySemantics::UniqueClientId,
            depth: DepthSequence {
                continuity: DepthContinuity::ConnectionOrdered,
                ..DepthSequence::PLAIN
            },
        },
        MarketDeclaration {
            market: v1::MarketType::Futures,
            spot_commission_asset_rule: None,
            public: true,
            operations: GLOBAL_OPERATIONS,
            catalog: RestPath::with_query(
                super::catalog::GLOBAL_CATALOG_PATH,
                "currency=USDC&kind=future",
            ),
            catalog_paging: CatalogPaging::Single,
            catalog_weight: 1,
            time: RestPath::new("/api/v2/public/get_time"),
            time_weight: 1,
            // The gateway publishes no page-size or retention cap. The core
            // still bounds the caller's time window and requested page size.
            kline_page_cap: None,
            kline_retention_candles: None,
            // The Global fills read asks the venue's indefinitely persisted
            // historical archive first, so no boundary is claimed.
            fills_history_retention: None,
            // Global labels are nonunique and cannot select one order.
            placement_identity_semantics: v1::PlacementIdentitySemantics::NonuniqueLabel,
            depth: DepthSequence::PLAIN,
        },
    ],
    wallets: &[v1::WalletKind::Spot, v1::WalletKind::Futures],
    // This is EXI's conservative accounting budget, not a claimed Coinbase
    // gateway quota. Consumer commands are not gated on EXI's estimate.
    rest: RestRateDeclaration {
        native_limit_published: false,
        ..RestRateDeclaration::fixed(50, Duration::from_secs(1))
    },
    public_session_limit: PublicSessionLimit::Topics(50),
    historical_request_weight: 1,
    history_paging: HistoryPaging {
        cursor_rule: HistoryCursorRule::Unique {
            empty_token_ends: true,
            repeated: HistoryFailure::Decode,
        },
        check_deadline: true,
    },
    clock_offset_tolerance_ms: 10_000,
    book_recovery_resubscribes: true,
    // Advanced Trade answers the offer with `permessage-deflate;
    // server_no_context_takeover; client_no_context_takeover`, and the futures
    // stream with `permessage-deflate; client_max_window_bits=15`.
    public_deflate: true,
    // Spot documents a 128-character client ID limit; the global label bound
    // is unstated. Both lanes first obey EXI's narrower 36-byte wire bound.
    client_order_id: ClientOrderIdRule::wire_only(),
};
