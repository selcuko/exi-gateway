//! A private read's refused row names the instrument its venue row states,
//! where the decoder read it before refusing. A refusal raised before the
//! decoder could read the instrument states none.
//!
//! Governing rule: `docs/guides/execution.md` § the correction's refused rows.
//! Each case decodes one hand-authored answer; none connects to a venue. The
//! cases load different venues' synthetic catalogs, each process-global for its
//! venue, so one case reads one venue's catalog only.

use exi_contract::{format_instrument_id, v1};
use exi_venues::venue::dispatch::OrderIdCache;
use exi_venues::venue_registry::{self, binance, bybit, kucoin, mexc, okx};
use std::path::Path;

/// The bytes of `name` in the synthetic set of `venue`.
fn deterministic_fixture(venue: &str, name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora")
        .join(venue)
        .join("deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

fn observed_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

const OBSERVED_AT_MS: i64 = 1_700_000_000_000;

fn scope(venue: v1::ExiVenue, wallet: v1::WalletKind, uid: &str) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: venue as i32,
            account_uid: uid.to_owned(),
        }),
        wallet: wallet as i32,
    }
}

fn instrument(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(venue, market, symbol),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn whole_account_read() -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        whole_account: true,
        venue_fresh: Some(true),
        context: None,
    }
}

fn open_orders(
    account_scope: v1::ExecutionAccountScope,
    instrument: Option<v1::InstrumentIdentity>,
) -> v1::GetOpenOrdersRequest {
    v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(account_scope),
        instrument,
    }
}

/// The instrument a refused row names, so a case reads one answer's rows.
fn named(refused_rows: &[v1::RowRefusal]) -> Vec<Option<&str>> {
    refused_rows
        .iter()
        .map(|row| {
            row.instrument
                .as_ref()
                .map(|instrument| instrument.instrument_id.as_str())
        })
        .collect()
}

// Rule: Binance resolves a row's symbol before the order record, so a refusal
// after that point names the instrument; a row that states no symbol is
// refused before it can. Module/interface: the Binance open-order decoder.
// Control: the same read over the futures wallet, whose instruments need no
// catalog.
#[test]
fn binance_open_order_refusals_name_the_instrument_the_row_states() {
    let scope = scope(v1::ExiVenue::Binance, v1::WalletKind::Futures, "case-uid");
    let body = br#"[
        {"symbol":"BTCUSDT","orderId":11,"clientOrderId":"web11"},
        {"orderId":12,"clientOrderId":"web12"}
    ]"#;
    let batch = binance::BinanceExecutionResponseDecoder::decode_open_orders(
        &scope,
        None,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        named(&batch.refused_rows),
        [Some("instrument://binance/futures/BTCUSDT"), None],
        "a row that stated its symbol names it; a row refused before reading it names none"
    );
}

// Rule: a whole-wallet position read names each row's instrument from the
// symbol its row states, so a refusal after that point names it; a row that
// states no symbol is refused before it can. Module/interface: the Binance
// position decoder. Control: the same futures wallet, which needs no catalog.
#[test]
fn binance_position_refusals_name_the_instrument_the_row_states() {
    let scope = scope(v1::ExiVenue::Binance, v1::WalletKind::Futures, "case-uid");
    let request = v1::GetPositionsRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: None,
    };
    let body = br#"[
        {"symbol":"BTCUSDT","positionAmt":"1","entryPrice":"1","markPrice":"1",
         "notional":"1","unRealizedProfit":"0","marginType":"nonsense","positionSide":"BOTH"},
        {"positionAmt":"1","entryPrice":"1","markPrice":"1","notional":"1",
         "unRealizedProfit":"0","marginType":"cross","positionSide":"BOTH"}
    ]"#;
    let batch =
        binance::BinanceExecutionResponseDecoder::decode_positions(&request, body, OBSERVED_AT_MS)
            .expect("the position answer decodes");
    assert_eq!(
        named(&batch.refused_rows),
        [Some("instrument://binance/futures/BTCUSDT"), None],
        "a row that stated its symbol names it; a row refused before reading it names none"
    );
}

// Rule: Bybit reads a row's symbol and instrument first, so a refusal after
// that point names the instrument; a row that states no symbol is refused
// before it can. Module/interface: the Bybit open-order decoder.
#[test]
fn bybit_open_order_refusals_name_the_instrument_the_row_states() {
    let scope = scope(v1::ExiVenue::Bybit, v1::WalletKind::Futures, "case-uid");
    let request = open_orders(scope, None);
    let body = br#"{"retCode":0,"retMsg":"OK","result":{"list":[
        {"symbol":"BTCUSDT"},
        {"orderId":"2"}
    ]}}"#;
    let page = bybit::BybitExecutionResponseDecoder::decode_open_orders_page(
        &request,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the open-order page decodes");
    assert_eq!(
        named(&page.batch.refused_rows),
        [Some("instrument://bybit/futures/BTCUSDT"), None],
        "a row that stated its symbol names it; a row refused before reading it names none"
    );
}

// Rule: OKX resolves a row's instrument first, so a refusal after that point
// names it; a product EXI does not declare is refused before an instrument
// exists. Module/interface: the OKX open-order decoder over the synthetic Spot
// catalog.
#[test]
fn okx_open_order_refusals_name_the_instrument_the_row_states() {
    venue_registry::okx::decode_catalog(
        v1::MarketType::Spot,
        &deterministic_fixture("okx", "catalog_spot.json"),
        observed_at(),
    )
    .expect("the synthetic OKX Spot catalog decodes");
    let request = open_orders(
        scope(v1::ExiVenue::Okx, v1::WalletKind::Unified, "case-uid"),
        None,
    );
    let body = br#"{"code":"0","msg":"","data":[
        {"instType":"SPOT","instId":"ETH-USDT"},
        {"instType":"OPTION","instId":"BTC-USD-221230-1000-C"}
    ]}"#;
    let batch =
        okx::OkxExecutionResponseDecoder::decode_open_orders(&request, body, OBSERVED_AT_MS)
            .expect("the open-order answer decodes");
    assert_eq!(
        named(&batch.refused_rows),
        [Some("instrument://okx/spot/ETHUSDT"), None],
        "a row of a declared instrument names it; an undeclared product names none"
    );
}

// Rule: Kraken reads a Spot row's `descr.pair` first, so a refusal after that
// point names the instrument; a pair the catalog lacks is refused before one
// exists. Module/interface: the Kraken open-order decoder over the synthetic
// Spot catalog.
#[test]
fn kraken_open_order_refusals_name_the_instrument_the_row_states() {
    venue_registry::kraken::decode_catalog(
        v1::MarketType::Spot,
        &deterministic_fixture("kraken", "spot-asset-pairs.body"),
        observed_at(),
    )
    .expect("the synthetic Kraken Spot catalog decodes");
    let request = open_orders(
        scope(v1::ExiVenue::Kraken, v1::WalletKind::Spot, "case-uid"),
        None,
    );
    let body = br#"{"error":[],"result":{"open":{
        "OID-A": {"descr":{"pair":"ETHUSDT"},"cl_ord_id":"web1"},
        "OID-B": {"descr":{"pair":"UNKNOWNPAIR"},"cl_ord_id":"web2"}
    }}}"#;
    let batch = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_open_orders(
        &request,
        body,
        &mut OrderIdCache::default(),
        None,
        OBSERVED_AT_MS,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        named(&batch.refused_rows),
        [Some("instrument://kraken/spot/ETHUSDT"), None],
        "a row whose pair the catalog names names it; an unknown pair names none"
    );
}

// Rule: MEXC resolves a row's symbol before its order record, so a refusal
// after that point names the instrument; a symbol outside the USDT lane is
// refused before one exists. Module/interface: the MEXC futures order-record
// decoder.
#[test]
fn mexc_order_refusals_name_the_instrument_the_row_states() {
    let scope = scope(v1::ExiVenue::Mexc, v1::WalletKind::Futures, "case-uid");
    let body = br#"[
        {"symbol":"BTC_USDT","orderId":"1","externalOid":"web1","state":999,
         "side":1,"orderType":1,"price":"1","vol":"1","dealVol":"1"},
        {"symbol":"not-a-contract","orderId":"2","externalOid":"web2","state":1,
         "side":1,"orderType":1,"price":"1","vol":"1","dealVol":"1"}
    ]"#;
    let batch = mexc::MexcFuturesExecutionResponseDecoder::decode_order_records(
        &scope,
        None,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the order-record answer decodes");
    assert_eq!(
        named(&batch.refused_rows),
        [Some("instrument://mexc/futures/BTCUSDT"), None],
        "a row that stated its symbol names it; a row refused before reading it names none"
    );
}

// Rule: KuCoin's open-order read names the instrument it reads, so every row
// it refuses names that instrument. Module/interface: the KuCoin open-order
// decoder. Control: the same decoder over a row it can express.
#[test]
fn kucoin_open_order_refusals_name_the_requested_instrument() {
    let instrument = instrument(v1::ExiVenue::Kucoin, v1::MarketType::Spot, "ETHUSDT");
    let request = open_orders(
        scope(v1::ExiVenue::Kucoin, v1::WalletKind::Spot, "case-uid"),
        Some(instrument.clone()),
    );
    let body = br#"{"code":"200000","data":[{"id":"row-with-no-identity"}]}"#;
    let page = kucoin::KucoinExecutionResponseDecoder::decode_open_orders_page(
        &request,
        1,
        body,
        OBSERVED_AT_MS,
    )
    .expect("the open-order page decodes");
    assert_eq!(
        named(&page.refused_rows),
        [Some("instrument://kucoin/spot/ETHUSDT")],
        "a row the named read refuses names the read's instrument"
    );
}
