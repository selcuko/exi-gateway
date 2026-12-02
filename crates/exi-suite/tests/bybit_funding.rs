//! UTA funding requests follow Bybit's documented parameters and native cursors.
//! The retained response is a documentation example, not an account capture.
#![cfg(feature = "corpora")]

use exi_contract::{v1, ValidateContract};
use exi_venues::venue::format_venue_decimal;
use exi_venues::venue_registry::bybit::{BybitExecutionCodec, BybitExecutionResponseDecoder};
use serde_json::Value;
use std::collections::BTreeMap;

fn time(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    }
}

#[test]
fn bybit_funding_uses_unified_settlement_pages_and_seven_day_windows() {
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Bybit as i32,
        account_uid: "suite".to_owned(),
    };
    let start = 1_672_128_000_000;
    let week = 7 * 24 * 60 * 60 * 1000;
    let end = start + 2 * week + 2;
    let request = v1::GetFundingIncomeRequest {
        context: Some(v1::ReadContext {
            whole_account: true,
            context: Some(Box::new(v1::ExecutionContext {
                account: Some(account.clone()),
                namespace: "gamma".to_owned(),
            })),
            ..Default::default()
        }),
        account_scope: Some(v1::ExecutionAccountScope {
            account: Some(account),
            wallet: v1::WalletKind::Unified as i32,
        }),
        instrument: Some(v1::InstrumentIdentity {
            instrument_id: "instrument://bybit/futures/XRPUSDT".to_owned(),
            venue: v1::ExiVenue::Bybit as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "XRPUSDT".to_owned(),
        }),
        start_time: Some(time(start)),
        end_time_inclusive: Some(time(end)),
    };
    request.validate_contract().unwrap();
    let windows = BybitExecutionCodec::funding_income_windows(&request)
        .unwrap()
        .collect::<Vec<_>>();
    // Bybit: "endTime - startTime <= 7 days". The windows cover the inclusive
    // request exactly, with no gap and no overlap.
    assert_eq!(windows.first().unwrap().0, start);
    assert_eq!(windows.last().unwrap().1, end);
    for (from, to) in &windows {
        assert!(from <= to && to - from <= week, "{from}..={to}");
    }
    for pair in windows.windows(2) {
        assert_eq!(pair[1].0, pair[0].1 + 1);
    }
    for coin in ["USDC", "USDT"] {
        for (from, to) in &windows {
            let plan = BybitExecutionCodec::get_funding_income_page(coin, *from, *to, Some("next"));
            assert_eq!(plan.endpoint().path(), "/v5/account/transaction-log");
            let parameters = plan
                .parameters()
                .iter()
                .map(|(key, value)| (key.as_str(), value.query_value()))
                .collect::<BTreeMap<_, _>>();
            assert_eq!(parameters["accountType"], "UNIFIED");
            assert_eq!(parameters["category"], "linear");
            assert_eq!(parameters["type"], "SETTLEMENT");
            assert_eq!(parameters["currency"], coin);
            let limit = parameters["limit"].parse::<u32>().unwrap();
            assert!((1..=50).contains(&limit), "Bybit limit is 1 to 50");
            assert_eq!(parameters["startTime"], from.to_string());
            assert_eq!(parameters["endTime"], to.to_string());
            assert_eq!(parameters["cursor"], "next");
        }
    }
    let mut body: Value = serde_json::from_slice(&exi_test::corpora::read(
        "bybit/funding-example-20261022/transaction-log.json",
    ))
    .unwrap();
    // Select the documented SETTLEMENT row, as the native type filter does.
    body["result"]["list"]
        .as_array_mut()
        .unwrap()
        .retain(|row| row["type"] == "SETTLEMENT");
    let page = BybitExecutionResponseDecoder::decode_funding_income_page(
        &request,
        &serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    page.batch.validate_contract().unwrap();
    assert!(page.batch.refused_rows.is_empty());
    assert_eq!(page.batch.records.len(), 1);
    let record = &page.batch.records[0];
    assert_eq!(record.asset, "USDT");
    assert_eq!(record.income_type, "SETTLEMENT");
    assert_eq!(
        format_venue_decimal(record.income.as_ref().unwrap()).unwrap(),
        "-0.003676"
    );
    assert_eq!(record.transact_time.as_ref().unwrap(), &time(start));
    assert_eq!(
        page.next_page_cursor.as_deref(),
        Some("21963%3A1%2C14954%3A1")
    );
    // Bybit answers an empty window with `"nextPageCursor": null`: a production
    // EXI logged that value for this endpoint, category and type. It is an
    // empty, final page.
    body["result"]["list"] = Value::Array(Vec::new());
    body["result"]["nextPageCursor"] = Value::Null;
    let page = BybitExecutionResponseDecoder::decode_funding_income_page(
        &request,
        &serde_json::to_vec(&body).unwrap(),
    )
    .unwrap();
    assert!(page.batch.records.is_empty());
    assert!(page.batch.refused_rows.is_empty());
    assert!(page.next_page_cursor.is_none());
}
