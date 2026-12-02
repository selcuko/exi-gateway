//! Bybit's documented unified-wallet answers through EXI's shared decoder.
//!
//! The retained wallet-balance answer and private wallet frame are Bybit
//! documentation examples, not an account capture; their manifest names the
//! pages and every value these cases substitute. The cases judge which Bybit
//! field fills which contract field, not authentication, transport or account
//! effects.
#![cfg(feature = "corpora")]

use exi_capture::decimal::Decimal;
use exi_contract::{v1, ValidateContract};
use exi_venues::venue_registry::bybit::{BybitExecutionResponseDecoder, BybitPrivateFrameDecoder};
use exi_venues::PrivateFrameOutcome;
use serde_json::{json, Value};

fn rest_example() -> String {
    exi_test::corpora::read_to_string("private/bybit-unified-wallet-20261118/wallet-balance.body")
}

fn stream_example() -> String {
    exi_test::corpora::read_to_string("private/bybit-unified-wallet-20261118/wallet-stream.body")
}

const OBSERVED_AT_MS: i64 = 1_700_000_000_000;

/// One value per field, each distinct from every other, so a decoder that
/// fills one contract field from another Bybit field fails.
const DISTINCT_VALUES: [(&str, &str); 7] = [
    ("walletBalance", "1.5"),
    ("equity", "1.375"),
    ("borrowAmount", "0.0625"),
    ("unrealisedPnl", "-0.03125"),
    ("locked", "0.25"),
    ("accruedInterest", "0.015625"),
    ("spotBorrow", "0.125"),
];

fn account() -> v1::AccountIdentity {
    v1::AccountIdentity {
        venue: v1::ExiVenue::Bybit as i32,
        account_uid: "suite".to_owned(),
    }
}

fn scope(wallet: v1::WalletKind) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(account()),
        wallet: wallet as i32,
    }
}

fn context() -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        venue_fresh: Some(true),
        whole_account: true,
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account()),
            namespace: "exi-suite".to_owned(),
        })),
    }
}

fn assert_decimal(source: &Value, decoded: Option<&v1::ExactDecimal>, field: &str) {
    let source = source
        .as_str()
        .unwrap_or_else(|| panic!("Bybit states {field} as text"));
    match Decimal::parse(source) {
        Some(source) => {
            let decoded = Decimal::from_contract(
                decoded.unwrap_or_else(|| panic!("EXI carries Bybit's {field}")),
            )
            .unwrap_or_else(|| panic!("EXI's {field} is an exact decimal"));
            assert_eq!(decoded.key(), source.key(), "EXI changed Bybit's {field}");
        }
        None => assert!(decoded.is_none(), "EXI invented Bybit's absent {field}"),
    }
}

fn unified_balance(record: &v1::BalanceRecord) -> &v1::UnifiedBalance {
    let Some(v1::balance_record::Balance::Unified(balance)) = record.balance.as_ref() else {
        panic!("the logical wallet read keeps Bybit's native unified balance shape");
    };
    balance
}

fn assert_rest_fields(record: &v1::BalanceRecord, coin: &Value) {
    let balance = unified_balance(record);
    for (field, value) in [
        ("walletBalance", balance.wallet_balance.as_ref()),
        ("equity", balance.equity.as_ref()),
        ("borrowAmount", balance.borrowed.as_ref()),
        ("unrealisedPnl", balance.unrealized_profit.as_ref()),
        ("locked", balance.locked.as_ref()),
        ("accruedInterest", balance.interest.as_ref()),
        ("spotBorrow", balance.spot_borrow.as_ref()),
    ] {
        assert_decimal(&coin[field], value, field);
    }
}

fn decode_balance(wallet: v1::WalletKind, body: &[u8]) -> v1::BalanceRecord {
    let batch = BybitExecutionResponseDecoder::decode_balances(
        &v1::GetBalancesRequest {
            context: Some(context()),
            account_scope: Some(scope(wallet)),
            assets: vec!["BTC".to_owned()],
        },
        body,
        OBSERVED_AT_MS,
    )
    .unwrap_or_else(|error| panic!("Bybit's wallet answer decodes: {error}"));
    batch
        .validate_contract()
        .unwrap_or_else(|error| panic!("the {wallet:?} balance violates the contract: {error}"));
    assert_eq!(
        batch
            .account_scope
            .as_ref()
            .expect("the decoded batch has its requested scope")
            .wallet,
        wallet as i32,
    );
    batch
        .balances
        .into_iter()
        .find(|record| record.asset == "BTC")
        .expect("the answer carries its BTC row")
}

fn decode_frame_patch(body: &[u8]) -> v1::PrivateBalancePatch {
    let decoded = BybitPrivateFrameDecoder::decode(
        &scope(v1::WalletKind::Unified),
        body,
        &exi_venues::namespaces::Namespaces::default(),
    )
    .unwrap_or_else(|error| panic!("Bybit's wallet frame decodes: {error}"));
    let PrivateFrameOutcome::Data(frame) = decoded else {
        panic!("the wallet frame is data")
    };
    assert!(frame.rejected.is_empty(), "{:?}", frame.rejected);
    assert_eq!(frame.events.len(), 1);
    let payload = frame.events[0]
        .payload
        .payload
        .as_ref()
        .expect("the wallet frame carries a balance update");
    let v1::private_event_payload::Payload::BalanceUpdate(update) = payload else {
        panic!("the wallet frame was not a balance update")
    };
    assert_eq!(update.wallet, v1::WalletKind::Unified as i32);
    assert_eq!(update.asset, "BTC");
    update
        .patch
        .clone()
        .expect("the wallet update carries its balance patch")
}

fn assert_patch_fields(patch: &v1::PrivateBalancePatch, coin: &Value) {
    for (field, value) in [
        ("walletBalance", patch.wallet_balance.as_ref()),
        ("equity", patch.equity.as_ref()),
        ("borrowAmount", patch.borrowed.as_ref()),
        ("unrealisedPnl", patch.unrealized_profit.as_ref()),
        ("locked", patch.locked.as_ref()),
        ("accruedInterest", patch.interest.as_ref()),
        ("spotBorrow", patch.spot_borrow.as_ref()),
    ] {
        assert_decimal(&coin[field], value, field);
    }
}

/// The documented coin row with every value of `DISTINCT_VALUES` substituted.
fn with_distinct_values(coin: &Value) -> Value {
    let mut coin = coin.clone();
    for (field, value) in DISTINCT_VALUES {
        coin[field] = json!(value);
    }
    coin
}

/// Rule: Bybit's documented wallet answer decodes under both logical wallet
/// scopes in the native unified shape, each value from its own field.
///
/// Inputs: Bybit's documented wallet-balance answer, reached from
/// <https://bybit-exchange.github.io/docs/v5/account/wallet-balance>.
///
/// Must observe: contract-valid Spot and Futures balances keep the requested
/// scope and the unified shape, and each documented value equals its field.
/// The documented row states 0 for locked, accrued interest, borrowed amount
/// and spot borrow, so this case cannot tell those fields apart; the
/// substituted-row case does.
///
/// Proof limit: response decoding and contract values only.
#[test]
fn bybit_documented_wallet_answer_decodes_under_spot_and_futures_scopes() {
    let body = rest_example();
    let document: Value =
        serde_json::from_str(&body).expect("the documented wallet answer is JSON");
    let row = &document["result"]["list"][0];
    assert_eq!(row["accountType"], "UNIFIED");
    let coin = &row["coin"][0];
    for wallet in [v1::WalletKind::Spot, v1::WalletKind::Futures] {
        assert_rest_fields(&decode_balance(wallet, body.as_bytes()), coin);
    }
}

/// Rule: Bybit's documented wallet frame decodes through the decoder the REST
/// answer uses, into a balance patch stamped with the frame's creation time.
///
/// Inputs: Bybit's documented wallet-stream frame, reached from
/// <https://bybit-exchange.github.io/docs/v5/websocket/private/wallet>.
///
/// Must observe: one unified balance update whose values equal the frame's
/// coin row, with the frame's creation time as its event time.
///
/// Proof limit: private stream decoding and contract values only.
#[test]
fn bybit_documented_wallet_frame_decodes_to_a_unified_balance_patch() {
    let body = stream_example();
    let document: Value = serde_json::from_str(&body).expect("the documented wallet frame is JSON");
    let row = &document["data"][0];
    assert_eq!(row["accountType"], "UNIFIED");
    let patch = decode_frame_patch(body.as_bytes());
    assert_patch_fields(&patch, &row["coin"][0]);
    let source_time = patch
        .source_time
        .as_ref()
        .expect("the wallet update carries its source time");
    assert_eq!(
        source_time.epoch_value,
        document["creationTime"].as_i64().unwrap()
    );
    assert_eq!(source_time.unit, v1::TimeUnit::Milliseconds as i32);
    assert_eq!(source_time.kind, v1::TimestampKind::SourceEvent as i32);
}

/// Rule: each Bybit coin field fills its own contract field, in the REST
/// answer and in the wallet frame alike, including a nonzero spot borrow.
///
/// Inputs: the documented coin row of each example with the distinct values
/// the manifest names substituted; Bybit defines `spotBorrow` as the amount
/// borrowed by spot margin trading and manual borrowing.
///
/// Must observe: every decoded value equals the substituted value of its own
/// field, under the Spot scope and in the stream patch.
///
/// Proof limit: decoding only. A consumer's derived free balance is not judged here.
#[test]
fn bybit_wallet_row_values_decode_each_from_its_own_field() {
    let mut rest: Value =
        serde_json::from_str(&rest_example()).expect("the documented wallet answer is JSON");
    let coin = with_distinct_values(&rest["result"]["list"][0]["coin"][0]);
    rest["result"]["list"][0]["coin"][0] = coin.clone();
    let body = serde_json::to_vec(&rest).expect("the substituted answer is JSON");
    assert_rest_fields(&decode_balance(v1::WalletKind::Spot, &body), &coin);

    let mut stream: Value =
        serde_json::from_str(&stream_example()).expect("the documented wallet frame is JSON");
    let coin = with_distinct_values(&stream["data"][0]["coin"][0]);
    stream["data"][0]["coin"][0] = coin.clone();
    let body = serde_json::to_vec(&stream).expect("the substituted frame is JSON");
    assert_patch_fields(&decode_frame_patch(&body), &coin);
}
