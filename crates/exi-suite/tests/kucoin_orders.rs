//! Cases over the synthetic set `corpora/kucoin/deterministic/`.
//!
//! The set is hand-authored in KuCoin's documented private REST shapes and
//! holds no captured or production facts. A KuCoin catalog is process-wide, so
//! these cases run in a test binary of their own, where no retained catalog is
//! loaded over the set's catalog.

use exi_contract::{format_instrument_id, v1, ValidateContract};
use exi_venues::venue_registry;
use std::path::Path;

fn deterministic_fixture(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora/kucoin/deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

fn receive_timestamp() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

/// The ETHUSDT instrument of the set's Spot catalog, with that catalog loaded.
fn spot_instrument() -> v1::InstrumentIdentity {
    venue_registry::kucoin::decode_catalog(
        v1::MarketType::Spot,
        &deterministic_fixture("spot-catalog.json"),
        receive_timestamp(),
    )
    .expect("the synthetic KuCoin Spot catalog decodes");
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Kucoin, v1::MarketType::Spot, "ETHUSDT"),
        venue: v1::ExiVenue::Kucoin as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    }
}

fn account_scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Kucoin as i32,
            account_uid: "fixture-kucoin-account".to_owned(),
        }),
        wallet: v1::WalletKind::Spot as i32,
    }
}

/// The set's documented order answer with `row` as its `data`, decoded as the
/// answer to a read by that row's `clientOid`.
fn decode_order(row: &serde_json::Value) -> Result<v1::OrderRecord, String> {
    use exi_venues::venue_registry::kucoin::KucoinExecutionResponseDecoder as Decoder;
    let instrument = spot_instrument();
    let observed_ms = row["lastUpdatedAt"]
        .as_i64()
        .expect("the row states its last update");
    let body = serde_json::json!({"code": "200000", "data": row});
    Decoder::decode_order_response(
        &v1::GetOrderRequest {
            context: Some(v1::ReadContext {
                whole_account: true,
                venue_fresh: Some(true),
                ..Default::default()
            }),
            order: Some(v1::OrderSelector {
                account_scope: Some(account_scope()),
                instrument: Some(instrument),
                order_id: Some(v1::order_selector::OrderId::ClientOrderId(
                    row["clientOid"]
                        .as_str()
                        .expect("the row states its clientOid")
                        .to_owned(),
                )),
            }),
        },
        &serde_json::to_vec(&body).expect("the answer encodes"),
        observed_ms,
    )
    .map_err(|error| error.to_string())
}

fn decimal_text(value: &v1::ExactDecimal) -> String {
    exi_venues::venue::format_venue_decimal(value).expect("the fixture decimal is exact")
}

/// Rule: KuCoin sizes a market order by `size` or by `funds`, the amount of the
/// priced asset, which is the quote currency, so a market row stating a positive
/// `funds` and no positive `size` states its quote quantity.
/// Owner: the KuCoin order decoder, shared by order reads, open-order pages,
/// order history and cancel-replace answers.
/// Interface: `KucoinExecutionResponseDecoder::decode_order_response`.
/// Inputs: `corpora/kucoin/deterministic/spot-order-market-funds.json`, a
/// documented get-order-by-clientOid answer for a working market buy whose
/// `size` is 0 because the order is sized by its `funds`; the same row with a
/// stated size, the same row as a limit order carrying `funds`, and the row
/// stating neither.
/// Must observe: the funds-sized market row as `order_size.quote_quantity` with
/// the row's `funds`; a market row stating a size as that base quantity; the
/// limit row as its base quantity with its price and `GTC`; and the row stating
/// neither refused with `invalid value for order_size.base_quantity`.
/// Proof limit: decoding of a hand-authored fixture; no KuCoin account is read.
/// An inactive funds-sized row states no base size, so the decoder's
/// executed-equals-size comparison cannot prove it filled, and such a row stays
/// outside this rule.
/// Sources: https://www.kucoin.com/docs-new/rest/spot-trading/orders/add-order
/// https://www.kucoin.com/docs-new/rest/spot-trading/orders/get-order-by-clientoid
#[test]
fn kucoin_market_row_sized_by_funds_states_a_quote_quantity() {
    let documented: serde_json::Value =
        serde_json::from_slice(&deterministic_fixture("spot-order-market-funds.json"))
            .expect("the documented order answer parses");
    let row = documented["data"].clone();
    assert_eq!(
        (
            row["type"].as_str(),
            row["price"].as_str(),
            row["size"].as_str(),
            row["funds"].as_str()
        ),
        (Some("market"), Some("0"), Some("0"), Some("100"))
    );

    let funds_sized = decode_order(&row).expect("the funds-sized market row decodes");
    funds_sized
        .validate_contract()
        .expect("the funds-sized market row satisfies the contract");
    let reference = funds_sized.order.as_ref().expect("an order reference");
    assert_eq!(
        (
            reference.exchange_order_id.as_deref(),
            reference.client_order_id.as_deref(),
        ),
        (row["id"].as_str(), Some("kc-market-funds"),),
        "the row's identities"
    );
    assert_eq!(
        (funds_sized.order_type, funds_sized.side),
        (
            Some(v1::OrderType::Market as i32),
            Some(v1::OrderSide::Buy as i32)
        )
    );
    assert_eq!(
        (funds_sized.price.as_ref(), funds_sized.execution_constraint),
        (None, None),
        "a market row states no price and no time in force"
    );
    let Some(v1::OrderSize {
        size: Some(v1::order_size::Size::QuoteQuantity(size)),
    }) = &funds_sized.original_size
    else {
        panic!("the funds-sized market row states no quote quantity")
    };
    assert_eq!(decimal_text(size), "100");
    assert_eq!(
        (
            funds_sized.executed_quantity.as_ref().map(decimal_text),
            funds_sized
                .cumulative_quote_quantity
                .as_ref()
                .map(decimal_text)
        ),
        (Some("0.04".to_owned()), Some("99.96".to_owned())),
        "the executed quantities keep their own units"
    );

    let mut stated_size = row.clone();
    stated_size["size"] = "0.04".into();
    stated_size["funds"] = "0".into();
    let stated_size = decode_order(&stated_size).expect("the stated-size market row decodes");
    let Some(v1::OrderSize {
        size: Some(v1::order_size::Size::BaseQuantity(size)),
    }) = &stated_size.original_size
    else {
        panic!("a market row stating a size states a base quantity")
    };
    assert_eq!(decimal_text(size), "0.04");

    let mut limit = row.clone();
    limit["type"] = "limit".into();
    limit["price"] = "2500".into();
    limit["size"] = "0.04".into();
    assert_eq!(limit["funds"].as_str(), Some("100"));
    let limit = decode_order(&limit).expect("the limit row decodes");
    limit
        .validate_contract()
        .expect("the limit row satisfies the contract");
    let Some(v1::OrderSize {
        size: Some(v1::order_size::Size::BaseQuantity(size)),
    }) = &limit.original_size
    else {
        panic!("the limit row states a base quantity")
    };
    assert_eq!(decimal_text(size), "0.04");
    assert_eq!(
        (
            limit.price.as_ref().map(decimal_text),
            limit.execution_constraint
        ),
        (
            Some("2500".to_owned()),
            Some(v1::OrderExecutionConstraint::Gtc as i32)
        ),
        "the limit row keeps its price and time in force"
    );

    let mut neither = row.clone();
    neither["funds"] = "0".into();
    assert_eq!(
        decode_order(&neither)
            .map(|record| record.original_size)
            .expect_err("a market row stating neither is refused"),
        "invalid value for order_size.base_quantity"
    );
}
