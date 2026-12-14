//! Cases over the synthetic sets `corpora/okx/deterministic/` and
//! `corpora/kraken/deterministic/`.
//!
//! Each set holds answers, frames and catalogs hand-authored in its venue's
//! documented shape, and the Kraken set also Kraken's documented throttle
//! envelope; none is a venue capture. A case reads only these sets, so these
//! cases compile without the `corpora` feature. A venue's catalog is
//! process-wide, and loading one replaces its market's instruments. The cases
//! therefore run in a test binary of their own, where no case loads a retained
//! catalog over the set's catalog another case reads.

mod support;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use exi_contract::{format_instrument_id, v1, ValidateContract};
use exi_venues::clock::WallClock;
use exi_venues::venue::dispatch::{OrderIdCache, MAX_RETIRED_ORDER_IDS};
use exi_venues::venue_registry;
use exi_venues::{
    RestAuthority, SafetyReservations, SecretValue, VenueConfig, VenueCredentials,
    VenueHttpSettings,
};
use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::Path;
use support::{
    config_for, decimal_text, endpoints, exact_decimal, execution_for, serve_http_once,
    serve_http_sequence, NoRecordedOrders,
};

/// The bytes of `name` in the synthetic set of `venue`.
fn deterministic_fixture(venue: &str, name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora")
        .join(venue)
        .join("deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

/// The receive time the cases give a synthetic catalog.
fn catalog_observed_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn order_client_ids(orders: &[v1::OrderRecord]) -> Vec<Option<&str>> {
    orders
        .iter()
        .map(|order| {
            order
                .order
                .as_ref()
                .and_then(|reference| reference.client_order_id.as_deref())
        })
        .collect()
}

fn fill_owners(fills: &[v1::FillRecord]) -> Vec<(&str, &str, Option<&str>)> {
    fills
        .iter()
        .map(|fill| {
            (
                fill.trade_id.as_str(),
                fill.client_order_id.as_str(),
                fill.namespace.as_deref(),
            )
        })
        .collect()
}

fn refusal_details(rows: &[v1::RowRefusal]) -> Vec<&str> {
    rows.iter()
        .map(|row| {
            row.problem
                .as_ref()
                .map_or("", |problem| problem.detail.as_str())
        })
        .collect()
}

/// A decoded private frame's events as fill owners and order client order IDs,
/// in frame order, with the reasons for the rows it rejected.
fn private_frame_owners(outcome: exi_venues::PrivateFrameOutcome) -> (Vec<String>, Vec<String>) {
    use v1::private_event_payload::Payload;
    let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
        panic!("the private frame invalidated its source")
    };
    let events = frame
        .events
        .iter()
        .map(|event| match event.payload.payload.as_ref() {
            Some(Payload::Fill(fill)) => {
                format!("fill {:?} {:?}", fill.client_order_id, fill.namespace)
            }
            Some(Payload::Order(order)) => format!(
                "order {:?}",
                order
                    .order
                    .as_ref()
                    .and_then(|reference| reference.client_order_id.as_deref())
            ),
            other => format!("{other:?}"),
        })
        .collect();
    (events, frame.rejected)
}

fn whole_account_read() -> v1::ReadContext {
    v1::ReadContext {
        namespace: None,
        whole_account: true,
        venue_fresh: Some(true),
        context: None,
    }
}

fn milliseconds(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    }
}

/// The OKX Spot instrument the OKX fixtures name, with the set's Spot catalog
/// loaded.
fn okx_spot_instrument() -> v1::InstrumentIdentity {
    venue_registry::okx::decode_catalog(
        v1::MarketType::Spot,
        &deterministic_fixture("okx", "catalog_spot.json"),
        catalog_observed_at(),
    )
    .expect("the synthetic OKX Spot catalog decodes");
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(v1::ExiVenue::Okx, v1::MarketType::Spot, "ETHUSDT"),
        venue: v1::ExiVenue::Okx as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    }
}

fn okx_unified_scope() -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Okx as i32,
            account_uid: "fixture-okx-uid".to_owned(),
        }),
        wallet: v1::WalletKind::Unified as i32,
    }
}

/// The scope and instrument the Kraken fixtures of `market` name, with the
/// set's catalog of that market loaded.
fn kraken_case(market: v1::MarketType) -> (v1::ExecutionAccountScope, v1::InstrumentIdentity) {
    let (catalog, symbol, wallet) = if market == v1::MarketType::Spot {
        ("spot-asset-pairs.body", "ETHUSDT", v1::WalletKind::Spot)
    } else {
        (
            "futures-instruments.body",
            "PFETHUSD",
            v1::WalletKind::Futures,
        )
    };
    let instrument = venue_registry::kraken::decode_catalog(
        market,
        &deterministic_fixture("kraken", catalog),
        catalog_observed_at(),
    )
    .expect("the synthetic Kraken catalog decodes")
    .instruments
    .into_iter()
    .find_map(|record| {
        record
            .instrument
            .filter(|instrument| instrument.venue_symbol == symbol)
    })
    .unwrap_or_else(|| panic!("the synthetic Kraken catalog lists {symbol}"));
    let scope = v1::ExecutionAccountScope {
        account: Some(v1::AccountIdentity {
            venue: v1::ExiVenue::Kraken as i32,
            account_uid: "documented-example-account".to_owned(),
        }),
        wallet: wallet as i32,
    };
    (scope, instrument)
}

fn kraken_order_selector(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    exchange_order_id: &str,
) -> v1::GetOrderRequest {
    v1::GetOrderRequest {
        context: Some(whole_account_read()),
        order: Some(v1::OrderSelector {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                exchange_order_id.to_owned(),
            )),
        }),
    }
}

/// Run one call through a venue's execution, for the account
/// `documented-example-account`, against loopback, which answers each request
/// with the next fixture from `corpora/<corpus>/deterministic/` in turn.
/// Returns the reply and the requests EXI sent.
async fn venue_loopback(
    venue: v1::ExiVenue,
    corpus: &str,
    credentials: VenueCredentials,
    call: exi_venues::venue::language::ExecutionCall,
    mutation: Option<exi_venues::venue::language::MutationDispatch>,
    fixtures: &[&str],
) -> (exi_venues::venue::language::ExecutionReply, Vec<Vec<u8>>) {
    use exi_venues::venue::language::{CallScope, DispatchFailure};
    let name = venue.as_str_name();
    let bodies = fixtures
        .iter()
        .map(|fixture| {
            String::from_utf8(deterministic_fixture(corpus, fixture))
                .unwrap_or_else(|_| panic!("the {name} fixture {fixture} is UTF-8"))
        })
        .collect::<Vec<_>>();
    let (origin, server) = serve_http_sequence(bodies).await;
    let account = v1::AccountIdentity {
        venue: venue as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let mut config = config_for(venue, &account.account_uid, credentials, origin);
    // OKX's execution requires the venue's own account ID; Kraken's ignores it.
    if let Some(venue_account) = config.account.as_mut() {
        venue_account.venue_account_id = Some("documented-venue-account".to_owned());
    }
    let execution = execution_for(venue, &config, &account, WallClock::System);
    execution
        .validate(&call)
        .unwrap_or_else(|error| panic!("the {name} call is not a valid request: {error:?}"));
    let reply = match execution
        .execute(
            CallScope::new("offline-venue-call", None),
            &account,
            &call,
            mutation,
            &mut None,
            &NoRecordedOrders,
        )
        .await
    {
        Ok(reply) => reply,
        Err(
            DispatchFailure::Operation(failure)
            | DispatchFailure::RetryableNotApplied { failure, .. },
        ) => panic!("the {name} call failed: {failure:?}"),
        Err(DispatchFailure::Ambiguous(problem)) => {
            panic!("the {name} call's outcome is unknown: {problem:?}")
        }
    };
    let requests = server.await.expect("the loopback server finishes");
    assert_eq!(
        requests.len(),
        fixtures.len(),
        "the {name} call did not make the expected requests"
    );
    (reply, requests)
}

/// Run one Kraken call through the venue's execution against loopback, which
/// answers each request with the next fixture in turn.
async fn kraken_loopback(
    call: exi_venues::venue::language::ExecutionCall,
    mutation: Option<exi_venues::venue::language::MutationDispatch>,
    fixtures: &[&str],
) -> exi_venues::venue::language::ExecutionReply {
    kraken_loopback_requests(call, mutation, fixtures).await.0
}

/// `kraken_loopback`, keeping the requests EXI sent.
async fn kraken_loopback_requests(
    call: exi_venues::venue::language::ExecutionCall,
    mutation: Option<exi_venues::venue::language::MutationDispatch>,
    fixtures: &[&str],
) -> (exi_venues::venue::language::ExecutionReply, Vec<Vec<u8>>) {
    let credentials = VenueCredentials {
        api_key: SecretValue::new("offline-kraken-key".to_owned()),
        api_secret: SecretValue::new(BASE64.encode(b"offline Kraken signing example")),
        api_passphrase: None,
    };
    venue_loopback(
        v1::ExiVenue::Kraken,
        "kraken",
        credentials,
        call,
        mutation,
        fixtures,
    )
    .await
}

fn kraken_order_history_page(
    reply: exi_venues::venue::language::ExecutionReply,
) -> v1::OrderHistoryPage {
    let exi_venues::venue::language::ExecutionReply::GetOrderHistory(result) = reply else {
        panic!("an order-history read answers with order history")
    };
    let Some(v1::get_order_history_result::Outcome::Page(page)) = result.outcome else {
        panic!("the order-history read answers with a page")
    };
    page
}

fn namespace_order_history(
    scope: v1::ExecutionAccountScope,
    namespace: &str,
    start_ms: i64,
    end_ms: i64,
) -> exi_venues::venue::language::ExecutionCall {
    exi_venues::venue::language::ExecutionCall::GetOrderHistory(v1::GetOrderHistoryRequest {
        context: Some(v1::ReadContext {
            namespace: Some(namespace.to_owned()),
            whole_account: false,
            venue_fresh: None,
            context: Some(Box::new(v1::ExecutionContext {
                account: scope.account.clone(),
                namespace: namespace.to_owned(),
            })),
        }),
        account_scope: Some(scope),
        instrument: None,
        start_time: Some(milliseconds(start_ms)),
        end_time_exclusive: Some(milliseconds(end_ms)),
        page_size: 50,
        continuation: None,
        native_kinds: Vec::new(),
    })
}

/// Rule: OKX's open-order read reports every row OKX lists. An order whose `clOrdId` lies in no
/// registered space, or is empty, is an order; a row of a product EXI does not declare is
/// refused on its own with its `instType`.
/// Owner: the OKX open-order decoder.
/// Interface: `OkxExecutionResponseDecoder::decode_open_orders` for an account-wide read.
/// Inputs: `corpora/okx/deterministic/rest_open_orders_unregistered.json`: pending orders with a
/// `clOrdId` under a registered prefix, one in no space, an empty one, and an option order.
/// Must observe: the three Spot orders, the third with no client order ID, and the option row
/// refused.
/// Proof limit: decoding of a hand-authored fixture; no OKX account is read.
#[test]
fn okx_open_orders_report_orders_outside_the_registered_spaces() {
    okx_spot_instrument();
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(okx_unified_scope()),
        instrument: None,
    };
    let batch = venue_registry::okx::OkxExecutionResponseDecoder::decode_open_orders(
        &request,
        &deterministic_fixture("okx", "rest_open_orders_unregistered.json"),
        1_700_000_000_100,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        order_client_ids(&batch.orders),
        [Some("gam0123456789abcde"), Some("web72"), None],
        "every Spot order is reported"
    );
    assert_eq!(
        refusal_details(&batch.refused_rows),
        ["OKX response field instType is unsupported: OPTION"],
        "the option row is refused with its product"
    );
}

/// Rule: an OKX read that names an instrument compares a row's `instType` with the instrument's
/// market, so a row of another product is refused with its `instType` instead of being reported
/// as the requested instrument.
/// Owner: the OKX response instrument resolver.
/// Interface: `OkxExecutionResponseDecoder::decode_open_orders` for a read that names a Spot
/// instrument.
/// Inputs: `corpora/okx/deterministic/rest_open_orders_inst_type_mismatch.json`: a Spot ETH-USDT
/// order and a MARGIN ETH-USDT order.
/// Must observe: the Spot order, and the MARGIN row refused with its `instType`.
/// Proof limit: decoding of a hand-authored fixture; no OKX account is read.
#[test]
fn okx_named_instrument_orders_refuse_a_row_of_another_product() {
    let instrument = okx_spot_instrument();
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(okx_unified_scope()),
        instrument: Some(instrument),
    };
    let batch = venue_registry::okx::OkxExecutionResponseDecoder::decode_open_orders(
        &request,
        &deterministic_fixture("okx", "rest_open_orders_inst_type_mismatch.json"),
        1_700_000_000_100,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        order_client_ids(&batch.orders),
        [Some("web75")],
        "the Spot order is reported"
    );
    assert_eq!(
        refusal_details(&batch.refused_rows),
        ["OKX response field instType is unsupported: MARGIN"],
        "the margin row is refused with its product"
    );
}

/// Rule: OKX's `orders` channel reports every order and fill. A fill of an order whose `clOrdId`
/// lies in no registered space keeps that ID; a fill of an order placed without one is foreign.
/// Owner: the OKX private-stream decoder.
/// Interface: `OkxPrivateFrameDecoder::decode`.
/// Inputs: `corpora/okx/deterministic/private_orders_unregistered.json`: two Spot order rows that
/// each carry a fill, one with a `clOrdId` in no space and one with an empty `clOrdId`.
/// Must observe: a fill and an order for each row, and no rejected row.
/// Proof limit: decoding of a hand-authored fixture; no OKX private session is opened.
#[test]
fn okx_private_orders_report_fills_outside_the_registered_spaces() {
    okx_spot_instrument();
    let outcome = venue_registry::okx::OkxPrivateFrameDecoder::new("fixture-okx-uid".to_owned())
        .decode(
            &okx_unified_scope(),
            &deterministic_fixture("okx", "private_orders_unregistered.json"),
        )
        .expect("the orders frame decodes");
    let (events, rejected) = private_frame_owners(outcome);
    assert_eq!(rejected, Vec::<String>::new(), "no row is rejected");
    assert_eq!(
        events,
        [
            r#"fill "web81" None"#,
            r#"order Some("web81")"#,
            r#"fill "" Some("foreign")"#,
            "order None",
        ],
        "each row is a fill and an order"
    );
}

/// Rule: Kraken's Spot open-order read reports an order whose `cl_ord_id` lies in no registered
/// space, or that has none, like any other.
/// Owner: the Kraken Spot order decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_open_orders`.
/// Inputs: `corpora/kraken/deterministic/spot-open-orders-unregistered.body`: an order under a
/// registered prefix, an order with a `cl_ord_id` in no space, and an order with none.
/// Must observe: all three orders and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_spot_open_orders_report_orders_outside_the_registered_spaces() {
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
    };
    let batch = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_open_orders(
        &request,
        &deterministic_fixture("kraken", "spot-open-orders-unregistered.body"),
        &mut OrderIdCache::default(),
        None,
        1_700_000_000_500,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        order_client_ids(&batch.orders),
        [Some("kra3mabcdefghijklm"), Some("web-order-1"), None]
    );
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
}

/// Rule: Kraken's Spot order read finds an order by its venue ID whatever its `cl_ord_id`.
/// Owner: the Kraken Spot order decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_order`.
/// Inputs: `corpora/kraken/deterministic/spot-query-orders-unregistered.body`: a `QueryOrders`
/// answer with an order whose `cl_ord_id` lies in no space and an order with none.
/// Must observe: each order found by its venue ID, with its client order ID or none.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_spot_order_read_finds_orders_outside_the_registered_spaces() {
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let body = deterministic_fixture("kraken", "spot-query-orders-unregistered.body");
    for (exchange_order_id, client_order_id) in [
        ("OKRBBB-BBBBB-BBBBBB", Some("web-order-1")),
        ("OKRCCC-CCCCC-CCCCCC", None),
    ] {
        let record = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_order(
            &kraken_order_selector(&scope, &instrument, exchange_order_id),
            &body,
            &mut OrderIdCache::default(),
            1_700_000_200_000,
        )
        .unwrap_or_else(|error| panic!("{exchange_order_id} is found: {error}"));
        assert_eq!(
            order_client_ids(std::slice::from_ref(&record)),
            [client_order_id],
            "{exchange_order_id}"
        );
    }
}

/// Rule: a Kraken Spot fills read reports every trade. Its order's client order ID comes from
/// `QueryOrders`: an ID in no registered space is kept, an order stated without one gives a
/// foreign fill, and a trade whose order the read does not state is refused.
/// Owner: Kraken Spot fills dispatch and decoder.
/// Interface: the Kraken `VenueExecution` over loopback `TradesHistory` and `QueryOrders`.
/// Inputs: `corpora/kraken/deterministic/spot-trades-unregistered.body` with three trades, and
/// `spot-query-orders-unregistered.body`, which states the first two trades' orders.
/// Must observe: two fills with their owners, and the third trade refused.
/// Proof limit: request dispatch and decoding of hand-authored fixtures; no Kraken account,
/// signature acceptance or record write.
#[tokio::test]
async fn kraken_spot_fills_report_trades_of_orders_outside_the_registered_spaces() {
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let reply = kraken_loopback(
        exi_venues::venue::language::ExecutionCall::GetFills(v1::GetFillsRequest {
            context: Some(whole_account_read()),
            account_scope: Some(scope),
            instrument: Some(instrument),
            client_order_id: None,
            exchange_order_id: None,
            start_time: Some(milliseconds(1_700_000_000_000)),
            end_time_exclusive: Some(milliseconds(1_700_000_200_000)),
            limit: 50,
        }),
        None,
        &[
            "spot-trades-unregistered.body",
            "spot-query-orders-unregistered.body",
        ],
    )
    .await;
    let exi_venues::venue::language::ExecutionReply::GetFills(result) = reply else {
        panic!("a fills read answers with fills")
    };
    let Some(v1::get_fills_result::Outcome::Batch(batch)) = result.outcome else {
        panic!("the fills read answers with a batch")
    };
    assert_eq!(
        fill_owners(&batch.fills),
        [
            ("TKRBBB-BBBBB-BBBBBB", "web-order-1", None),
            ("TKRCCC-CCCCC-CCCCCC", "", Some("foreign")),
        ]
    );
    assert_eq!(
        refusal_details(&batch.refused_rows),
        ["Kraken authenticated response omitted the trade's order"]
    );
    assert_eq!(
        batch.refused_rows[0]
            .problem
            .as_ref()
            .expect("the refusal carries a problem")
            .retry_disposition,
        v1::RetryDisposition::Terminal as i32
    );
}

/// Rule: a Kraken Spot order-history read scoped to the foreign namespace returns the orders whose
/// `cl_ord_id` lies in no registered space and those with none, and no other namespace's order.
/// Owner: Kraken account-history dispatch.
/// Interface: the Kraken `VenueExecution` over a loopback `ClosedOrders` answer.
/// Inputs: `corpora/kraken/deterministic/spot-closed-orders-unregistered.body`: an order under a
/// registered prefix, an order with a `cl_ord_id` in no space and an order with none.
/// Must observe: the second and third orders, and no refused row.
/// Proof limit: request dispatch and decoding of a hand-authored fixture; no Kraken account.
#[tokio::test]
async fn kraken_spot_order_history_scoped_to_foreign_returns_its_orders() {
    let (scope, _) = kraken_case(v1::MarketType::Spot);
    let page = kraken_order_history_page(
        kraken_loopback(
            namespace_order_history(scope, "foreign", 1_700_000_000_000, 1_700_000_200_000),
            None,
            &["spot-closed-orders-unregistered.body"],
        )
        .await,
    );
    assert_eq!(order_client_ids(&page.records), [Some("web-order-1"), None]);
    assert_eq!(refusal_details(&page.refused_rows), Vec::<&str>::new());
}

/// Rule: Kraken's Futures open-order read reports an order whose `cliOrdId` lies in no registered
/// space, or that has none, like any other.
/// Owner: the Kraken Futures order decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_open_orders`.
/// Inputs: `corpora/kraken/deterministic/futures-open-orders-unregistered.body`: an order under a
/// registered prefix, a partially filled order with a `cliOrdId` in no space, and an order with none; the partially
/// filled order's quote total.
/// Must observe: all three orders and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_open_orders_report_orders_outside_the_registered_spaces() {
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
    };
    let totals = venue_registry::kraken::FuturesFillTotals {
        totals: BTreeMap::from([(
            "f0000000-0000-4000-8000-00000000000b".to_owned(),
            exact_decimal("21"),
        )]),
        refused_orders: BTreeMap::new(),
    };
    let batch = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_open_orders(
        &request,
        &deterministic_fixture("kraken", "futures-open-orders-unregistered.body"),
        &mut OrderIdCache::default(),
        Some(&totals),
        1_700_000_010_000,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        order_client_ids(&batch.orders),
        [Some("kra3mabcdefghijklm"), Some("web-order-2"), None]
    );
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
}

/// Rule: Kraken's Futures open-order read reads the fills of every partially filled open order,
/// whatever its `cliOrdId`, so that order's quote total can be stated.
/// Owner: the Kraken Futures order decoder.
/// Interface: `KrakenExecutionResponseDecoder::futures_open_order_fill_scopes`.
/// Inputs: `corpora/kraken/deterministic/futures-open-orders-unregistered.body`, whose one
/// partially filled order has a `cliOrdId` in no registered space.
/// Must observe: one fills scope naming that order.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_open_order_fill_scopes_cover_orders_outside_the_registered_spaces() {
    let scopes =
        venue_registry::kraken::KrakenExecutionResponseDecoder::futures_open_order_fill_scopes(
            &deterministic_fixture("kraken", "futures-open-orders-unregistered.body"),
        )
        .expect("the open-order answer decodes");
    assert_eq!(
        scopes
            .iter()
            .map(|scope| (
                scope.native_symbol.as_str(),
                scope
                    .order_ids
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
            ))
            .collect::<Vec<_>>(),
        [("PF_ETHUSD", vec!["f0000000-0000-4000-8000-00000000000b"])]
    );
}

/// Rule: Kraken's Futures fill-quote page reports the executions it can express and charges each
/// execution it cannot to the order that element names; an element whose order cannot be read
/// names none.
/// Owner: the Kraken Futures execution-history page decoder.
/// Interface: `KrakenExecutionResponseDecoder::futures_fill_quote_rows_page`.
/// Inputs: `corpora/kraken/deterministic/futures-executions-undecodable.body`: one execution of
/// the partially filled order that decodes, one of that order that does not, one of an order
/// outside the snapshot, and one whose order carries no `uid`.
/// Must observe: the two decodable rows, a refusal naming the snapshot's order, and a refusal
/// naming no order.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_fill_quote_page_charges_undecodable_elements_to_their_orders() {
    // The decoder resolves each execution's instrument through the
    // process-wide Kraken catalog. Load the set's futures catalog here rather
    // than relying on another case in this parallel binary having loaded it.
    let _ = kraken_case(v1::MarketType::Futures);
    let page =
        venue_registry::kraken::KrakenExecutionResponseDecoder::futures_fill_quote_rows_page(
            &deterministic_fixture("kraken", "futures-executions-undecodable.body"),
        )
        .expect("the execution page decodes");
    assert_eq!(
        page.rows
            .iter()
            .map(|(execution_id, order_id, quote)| (
                execution_id.as_str(),
                order_id.as_str(),
                decimal_text(quote)
            ))
            .collect::<Vec<_>>(),
        [
            (
                "fill-b",
                "f0000000-0000-4000-8000-00000000000b",
                "21".to_owned()
            ),
            (
                "fill-d",
                "f0000000-0000-4000-8000-00000000000d",
                "38".to_owned()
            ),
        ]
    );
    assert_eq!(page.refused.len(), 2, "each undecodable element is refused");
    assert_eq!(
        page.refused[0].order_id.as_deref(),
        Some("f0000000-0000-4000-8000-00000000000b"),
        "the element that names an order is charged to it"
    );
    assert!(
        page.refused[0].reason.contains("execution-b-undecodable"),
        "the refusal names the element: {}",
        page.refused[0].reason
    );
    assert_eq!(
        page.refused[1].order_id, None,
        "an element whose order cannot be read is charged to no order"
    );
    assert!(
        page.continuation.is_none(),
        "the page states its continuation"
    );
}

/// Rule: a Kraken Futures open-order read refuses only the partially filled orders an
/// undecodable execution could change; the other rows of the snapshot still answer.
/// Owner: the Kraken Futures open-order decoder and execution dispatch.
/// Interface: the Kraken `VenueExecution` over an open-order answer and its execution history.
/// Inputs: `corpora/kraken/deterministic/futures-open-orders-unregistered.body` and
/// `futures-executions-undecodable.body`.
/// Must observe: the two unfilled orders and one refused row naming the partially filled order.
/// Proof limit: request dispatch and decoding of a hand-authored fixture; no Kraken account.
#[tokio::test]
async fn kraken_futures_open_order_read_refuses_only_the_orders_an_undecodable_execution_could_change(
) {
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
    };
    let reply = kraken_loopback(
        exi_venues::venue::language::ExecutionCall::GetOpenOrders(request),
        None,
        &[
            "futures-open-orders-unregistered.body",
            "futures-executions-undecodable.body",
        ],
    )
    .await;
    let exi_venues::venue::language::ExecutionReply::GetOpenOrders(result) = reply else {
        panic!("an open-order read answers with open orders")
    };
    let Some(v1::get_open_orders_result::Outcome::Batch(batch)) = result.outcome else {
        panic!("the open-order read answers with a batch")
    };
    assert_eq!(
        order_client_ids(&batch.orders),
        [Some("kra3mabcdefghijklm"), None],
        "the orders an undecodable execution cannot change still answer"
    );
    assert_eq!(
        refusal_details(&batch.refused_rows).len(),
        1,
        "only the charged order row is refused"
    );
    assert!(
        refusal_details(&batch.refused_rows)[0].contains("could not be decoded"),
        "the refusal states the undecodable execution: {:?}",
        refusal_details(&batch.refused_rows)
    );
}

/// Rule: Kraken's Futures order read finds an order in its order history by venue ID whatever
/// its `clientId`.
/// Owner: the Kraken Futures order-history decoder.
/// Interface: `KrakenExecutionResponseDecoder::futures_order_history_match` and
/// `decode_futures_order_history_page`.
/// Inputs: `corpora/kraken/deterministic/futures-order-history-unregistered.body`: placements of
/// an order with a `clientId` in no space and of an order with an empty `clientId`.
/// Must observe: each order matched on the page and decoded with its client order ID or none.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_order_read_finds_orders_outside_the_registered_spaces() {
    use venue_registry::kraken::{FuturesOrderHistoryMatch, KrakenExecutionResponseDecoder};
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let body = deterministic_fixture("kraken", "futures-order-history-unregistered.body");
    for (exchange_order_id, client_order_id) in [
        ("f0000000-0000-4000-8000-00000000000b", Some("web-order-2")),
        ("f0000000-0000-4000-8000-00000000000c", None),
    ] {
        let request = kraken_order_selector(&scope, &instrument, exchange_order_id);
        let (matched, _) =
            KrakenExecutionResponseDecoder::futures_order_history_match(&request, &body)
                .expect("the order history decodes");
        assert!(
            matches!(matched, FuturesOrderHistoryMatch::Unfilled),
            "{exchange_order_id} is matched on the page"
        );
        let (record, _) = KrakenExecutionResponseDecoder::decode_futures_order_history_page(
            &request,
            &body,
            &mut OrderIdCache::default(),
            &venue_registry::kraken::FuturesFillTotals::default(),
            1_700_000_010_000,
        )
        .expect("the order history decodes");
        let record = record.unwrap_or_else(|| panic!("{exchange_order_id} is decoded"));
        assert_eq!(
            order_client_ids(std::slice::from_ref(&record)),
            [client_order_id],
            "{exchange_order_id}"
        );
    }
}

/// Rule: Kraken's order decoders remember identities through the cache's
/// retiring path: a terminal read retires the order, a live read keeps it, and
/// the identity-only QueryOrders read retires a terminal order it names. The
/// retirement window stays capped, so terminal reads cannot grow the map for
/// the life of the process.
/// Owner: the Kraken Spot order decoders and the shared order-ID cache.
/// Interface: `decode_order`, `decode_open_orders`,
/// `remember_spot_query_orders` and `OrderIdCache`.
/// Inputs: `corpora/kraken/deterministic/spot-query-orders-unregistered.body`
/// (a closed order with a client order ID and one without) and
/// `spot-open-orders-unregistered.body` (two open orders with an ID and one
/// without).
/// Must observe: the terminal reads enter the retirement FIFO, the open orders
/// stay live, and the FIFO evicts identities past its stated cap.
/// Proof limit: decoding of hand-authored fixtures; no Kraken account is read.
#[test]
fn kraken_order_reads_retire_terminal_identities() {
    use venue_registry::kraken::KrakenExecutionResponseDecoder;
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let closed = deterministic_fixture("kraken", "spot-query-orders-unregistered.body");

    let mut cache = OrderIdCache::default();
    let record = KrakenExecutionResponseDecoder::decode_order(
        &kraken_order_selector(&scope, &instrument, "OKRBBB-BBBBB-BBBBBB"),
        &closed,
        &mut cache,
        1_700_000_200_000,
    )
    .expect("the closed order decodes");
    assert_eq!(record.state, v1::OrderState::Terminal as i32);
    assert!(cache.retired.contains("OKRBBB-BBBBB-BBBBBB"));
    assert_eq!(cache.retirement_order.len(), 1);

    let mut query_orders = OrderIdCache::default();
    let mut unnamed = std::collections::BTreeSet::new();
    KrakenExecutionResponseDecoder::remember_spot_query_orders(
        &closed,
        &mut query_orders,
        &mut unnamed,
    )
    .expect("the QueryOrders answer decodes");
    assert!(query_orders.retired.contains("OKRBBB-BBBBB-BBBBBB"));
    assert_eq!(query_orders.retirement_order.len(), 1);
    assert!(unnamed.contains("OKRCCC-CCCCC-CCCCCC"));

    let open = deterministic_fixture("kraken", "spot-open-orders-unregistered.body");
    let request = v1::GetOpenOrdersRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
    };
    let mut live = OrderIdCache::default();
    let batch = KrakenExecutionResponseDecoder::decode_open_orders(
        &request,
        &open,
        &mut live,
        None,
        1_700_000_000_500,
    )
    .expect("the open-order answer decodes");
    assert_eq!(batch.orders.len(), 3);
    assert!(live.retired.is_empty(), "an open order must not be retired");
    assert_eq!(live.client_order_ids.len(), 2);

    // Past the cap the oldest terminal identity leaves the map, including the
    // one this cache retired first.
    for index in 0..=MAX_RETIRED_ORDER_IDS {
        cache.observe(&format!("terminal-{index}"), Some("client"), true);
    }
    assert_eq!(cache.retirement_order.len(), MAX_RETIRED_ORDER_IDS);
    assert_eq!(cache.client_order_ids.len(), MAX_RETIRED_ORDER_IDS);
    assert!(!cache.retired.contains("OKRBBB-BBBBB-BBBBBB"));
    assert!(!cache.client_order_ids.contains_key("OKRBBB-BBBBB-BBBBBB"));
}

/// Rule: a Kraken Futures order-history read scoped to the foreign namespace returns the orders
/// whose `clientId` lies in no registered space and those with none.
/// Owner: Kraken account-history dispatch.
/// Interface: the Kraken `VenueExecution` over a loopback order-history answer.
/// Inputs: `corpora/kraken/deterministic/futures-order-history-unregistered.body`.
/// Must observe: both orders and no refused row.
/// Proof limit: request dispatch and decoding of a hand-authored fixture; no Kraken account.
#[tokio::test]
async fn kraken_futures_order_history_scoped_to_foreign_returns_its_orders() {
    let (scope, _) = kraken_case(v1::MarketType::Futures);
    let page = kraken_order_history_page(
        kraken_loopback(
            namespace_order_history(scope, "foreign", 1_700_000_000_000, 1_700_000_010_000),
            None,
            &["futures-order-history-unregistered.body"],
        )
        .await,
    );
    assert_eq!(order_client_ids(&page.records), [Some("web-order-2"), None]);
    assert_eq!(refusal_details(&page.refused_rows), Vec::<&str>::new());
}

/// Rule: Kraken's Futures fills read reports every execution. A fill of an order whose `clientId`
/// lies in no registered space keeps that ID; a fill of an order with an empty `clientId` is
/// foreign.
/// Owner: the Kraken Futures fills decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_futures_fills`.
/// Inputs: `corpora/kraken/deterministic/futures-fills-unregistered.body`: one execution of each
/// such order.
/// Must observe: both fills with their owners, and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_fills_report_fills_of_orders_outside_the_registered_spaces() {
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let request = v1::GetFillsRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
        client_order_id: None,
        exchange_order_id: None,
        start_time: Some(milliseconds(1_700_000_000_000)),
        end_time_exclusive: Some(milliseconds(1_700_000_010_000)),
        limit: 50,
    };
    let (batch, _) = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_futures_fills(
        &request,
        &deterministic_fixture("kraken", "futures-fills-unregistered.body"),
    )
    .expect("the fills answer decodes");
    assert_eq!(
        fill_owners(&batch.fills),
        [
            ("fill-b", "web-order-2", None),
            ("fill-c", "", Some("foreign")),
        ]
    );
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
}

/// Rule: a Kraken Futures execution whose `orderData` is null carries no fee,
/// so decoding refuses it permanently as a contract refusal rather than a
/// retryable dependency failure.
/// Owner: the Kraken Futures fills decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_futures_fills`.
/// Inputs: `corpora/kraken/deterministic/futures-fills-unregistered.body` with `orderData` replaced
/// by `null` on the foreign execution.
/// Must observe: the first fill decoded, the second refused with `Contract` / `Terminal` and
/// `execution.orderData`.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_futures_execution_without_order_data_is_a_terminal_contract_refusal() {
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let request = v1::GetFillsRequest {
        context: Some(whole_account_read()),
        account_scope: Some(scope),
        instrument: Some(instrument),
        client_order_id: None,
        exchange_order_id: None,
        start_time: Some(milliseconds(1_700_000_000_000)),
        end_time_exclusive: Some(milliseconds(1_700_000_010_000)),
        limit: 50,
    };
    let fixture =
        String::from_utf8(deterministic_fixture("kraken", "futures-fills-unregistered.body"))
            .expect("the fixture is UTF-8")
            .replacen(
                r#""orderData":{"fee":"0.0076","positionSize":"0.01","feeCalculationInfo":[{"percentageFee":"0.02","userFeeDiscountApplied":null,"marketShareRebateCredited":null}]}"#,
                r#""orderData":null"#,
                1,
            );
    assert!(
        fixture.contains(r#""orderData":null"#),
        "the replacement must target one execution"
    );
    let (batch, _) = venue_registry::kraken::KrakenExecutionResponseDecoder::decode_futures_fills(
        &request,
        fixture.as_bytes(),
    )
    .expect("an unexpressible row refuses the row inside the batch");
    assert_eq!(batch.fills.len(), 1);
    assert_eq!(batch.refused_rows.len(), 1);
    let problem = batch.refused_rows[0]
        .problem
        .as_ref()
        .expect("the refusal carries a problem");
    assert_eq!(
        (problem.category, problem.retry_disposition),
        (
            v1::ProblemCategory::Contract as i32,
            v1::RetryDisposition::Terminal as i32,
        )
    );
    assert!(
        problem.detail.contains("execution.orderData"),
        "unexpected refusal detail: {}",
        problem.detail
    );
}

/// Rule: Kraken's Spot `executions` channel reports every trade. A trade row that omits
/// `cl_ord_id` takes the ID the order's earlier event on the connection stated; an order the
/// connection never named states none and is foreign.
/// Owner: the Kraken private-stream decoder.
/// Interface: `KrakenPrivateFrameDecoder::decode_spot`.
/// Inputs: `corpora/kraken/deterministic/spot-executions-unregistered.json`: an order event that
/// states a `cl_ord_id` in no registered space whose later trade row omits it, and a trade of an
/// order the frame never names.
/// Must observe: both fills with their owners, and no rejected row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken private session is opened.
#[test]
fn kraken_spot_executions_report_fills_outside_the_registered_spaces() {
    let (scope, _) = kraken_case(v1::MarketType::Spot);
    let outcome = venue_registry::kraken::KrakenPrivateFrameDecoder::default()
        .decode_spot(
            &scope,
            &deterministic_fixture("kraken", "spot-executions-unregistered.json"),
        )
        .expect("the executions frame decodes");
    let (events, rejected) = private_frame_owners(outcome);
    assert_eq!(rejected, Vec::<String>::new());
    assert_eq!(
        events,
        [r#"fill "web-order-1" None"#, r#"fill "" Some("foreign")"#]
    );
}

/// Rule: Kraken's Futures `fills` feed reports every fill. A fill of an order whose `cli_ord_id`
/// lies in no registered space keeps that ID; a fill of an order with none is foreign.
/// Owner: the Kraken private-stream decoder.
/// Interface: `KrakenPrivateFrameDecoder::decode_futures`.
/// Inputs: `corpora/kraken/deterministic/futures-fills-unregistered.json`: one fill of each such
/// order.
/// Must observe: both fills with their owners, and no rejected row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken private session is opened.
#[test]
fn kraken_futures_fills_feed_reports_fills_outside_the_registered_spaces() {
    let (scope, _) = kraken_case(v1::MarketType::Futures);
    let outcome = venue_registry::kraken::KrakenPrivateFrameDecoder::default()
        .decode_futures(
            &scope,
            &deterministic_fixture("kraken", "futures-fills-unregistered.json"),
        )
        .expect("the fills frame decodes");
    let (events, rejected) = private_frame_owners(outcome);
    assert_eq!(rejected, Vec::<String>::new());
    assert_eq!(
        events,
        [r#"fill "web-order-2" None"#, r#"fill "" Some("foreign")"#]
    );
}

/// Rule: Kraken's Futures `open_orders_verbose` feed reports an order whose `cli_ord_id` lies in
/// no registered space, or that has none, like any other.
/// Owner: the Kraken private-stream decoder.
/// Interface: `KrakenPrivateFrameDecoder::decode_futures`.
/// Inputs: `corpora/kraken/deterministic/futures-open-orders-verbose-unregistered.json`: a
/// snapshot with one such order of each kind.
/// Must observe: both orders with their client order IDs or none, and no rejected row.
/// Proof limit: decoding of a hand-authored fixture; no Kraken private session is opened.
#[test]
fn kraken_futures_open_orders_feed_reports_orders_outside_the_registered_spaces() {
    let (scope, _) = kraken_case(v1::MarketType::Futures);
    let outcome = venue_registry::kraken::KrakenPrivateFrameDecoder::default()
        .decode_futures(
            &scope,
            &deterministic_fixture("kraken", "futures-open-orders-verbose-unregistered.json"),
        )
        .expect("the open-orders snapshot decodes");
    let (events, rejected) = private_frame_owners(outcome);
    assert_eq!(rejected, Vec::<String>::new());
    assert_eq!(events, [r#"order Some("web-order-2")"#, "order None"]);
}

/// Rule: a Kraken Spot order-history read scoped to a registered namespace returns that
/// namespace's orders and neither an order whose `cl_ord_id` lies in no registered space nor one
/// with none.
/// Owner: Kraken account-history dispatch.
/// Interface: the Kraken `VenueExecution` over a loopback `ClosedOrders` answer.
/// Inputs: `corpora/kraken/deterministic/spot-closed-orders-unregistered.body`.
/// Must observe: the order under a registered prefix alone, and no refused row.
/// Proof limit: request dispatch and decoding of a hand-authored fixture; no Kraken account.
#[tokio::test]
async fn kraken_spot_order_history_scoped_to_a_namespace_returns_only_its_orders() {
    let (scope, _) = kraken_case(v1::MarketType::Spot);
    let page = kraken_order_history_page(
        kraken_loopback(
            namespace_order_history(scope, "alpha", 1_700_000_000_000, 1_700_000_200_000),
            None,
            &["spot-closed-orders-unregistered.body"],
        )
        .await,
    );
    assert_eq!(
        order_client_ids(&page.records),
        [Some("kra3mabcdefghijklm")]
    );
    assert_eq!(refusal_details(&page.refused_rows), Vec::<&str>::new());
}

/// A cancel of one Kraken order by its venue ID, sent by the operator.
fn kraken_cancel_by_venue_id(
    scope: v1::ExecutionAccountScope,
    instrument: v1::InstrumentIdentity,
    exchange_order_id: &str,
) -> exi_venues::venue::language::ExecutionCall {
    exi_venues::venue::language::ExecutionCall::CancelOrder(v1::CancelOrderRequest {
        mutation: Some(v1::MutationIdentity {
            command_id: "cancel-unregistered".to_owned(),
            namespace: Some("beta".to_owned()),
            context: Some(Box::new(v1::ExecutionContext {
                account: scope.account.clone(),
                namespace: "beta".to_owned(),
            })),
        }),
        order: Some(v1::OrderSelector {
            account_scope: Some(scope),
            instrument: Some(instrument),
            order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                exchange_order_id.to_owned(),
            )),
        }),
    })
}

fn kraken_canceled_order(reply: exi_venues::venue::language::ExecutionReply) -> v1::OrderRecord {
    let exi_venues::venue::language::ExecutionReply::CancelOrder(result) = reply else {
        panic!("a cancel answers with a cancel result")
    };
    let Some(v1::cancel_order_result::Outcome::Canceled(success)) = result.outcome else {
        panic!("the cancel answers with the canceled order")
    };
    success.order.expect("the canceled order is stated")
}

/// Rule: a Kraken Spot cancel of an order placed without a client order ID, named by its venue
/// ID, answers with the order the venue's read states after the cancel.
/// Owner: Kraken cancel dispatch and its acknowledgement decoder.
/// Interface: the Kraken `VenueExecution` over loopback `QueryOrders`, `CancelOrder` and
/// `QueryOrders` answers.
/// Inputs: `corpora/kraken/deterministic/spot-query-open-order-unregistered.body`,
/// `spot-cancel-order.body` and `spot-query-canceled-order-unregistered.body`.
/// Must observe: the canceled order, terminal, with its venue ID and no client order ID.
/// Proof limit: request dispatch and decoding of hand-authored fixtures; no Kraken account or
/// cancel acceptance.
#[tokio::test]
async fn kraken_spot_cancel_of_an_order_without_a_client_order_id_answers_with_its_order() {
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let order = kraken_canceled_order(
        kraken_loopback(
            kraken_cancel_by_venue_id(scope, instrument, "OKRCCC-CCCCC-CCCCCC"),
            Some(exi_venues::venue::language::MutationDispatch::RiskReducing),
            &[
                "spot-query-open-order-unregistered.body",
                "spot-cancel-order.body",
                "spot-query-canceled-order-unregistered.body",
            ],
        )
        .await,
    );
    assert_eq!(
        order.order.as_ref().map(|reference| (
            reference.client_order_id.as_deref(),
            reference.exchange_order_id.as_deref()
        )),
        Some((None, Some("OKRCCC-CCCCC-CCCCCC")))
    );
    assert_eq!(order.state, v1::OrderState::Terminal as i32);
    assert_eq!(order.venue_status.as_deref(), Some("canceled"));
}

/// Rule: a Kraken Futures cancel of an order placed without a client order ID, named by its venue
/// ID, answers with the order the venue's order history states after the cancel.
/// Owner: Kraken cancel dispatch and its acknowledgement decoder.
/// Interface: the Kraken `VenueExecution` over loopback order-history, `cancelorder` and
/// order-history answers.
/// Inputs: `corpora/kraken/deterministic/futures-order-history-unregistered.body`,
/// `futures-cancel-order-unregistered.body` and `futures-order-cancelled-unregistered.body`.
/// Must observe: the canceled order, terminal, with its venue ID and no client order ID.
/// Proof limit: request dispatch and decoding of hand-authored fixtures; no Kraken account or
/// cancel acceptance.
#[tokio::test]
async fn kraken_futures_cancel_of_an_order_without_a_client_order_id_answers_with_its_order() {
    let (scope, instrument) = kraken_case(v1::MarketType::Futures);
    let order = kraken_canceled_order(
        kraken_loopback(
            kraken_cancel_by_venue_id(scope, instrument, "f0000000-0000-4000-8000-00000000000c"),
            Some(exi_venues::venue::language::MutationDispatch::RiskReducing),
            &[
                "futures-order-history-unregistered.body",
                "futures-cancel-order-unregistered.body",
                "futures-order-cancelled-unregistered.body",
            ],
        )
        .await,
    );
    assert_eq!(
        order.order.as_ref().map(|reference| (
            reference.client_order_id.as_deref(),
            reference.exchange_order_id.as_deref()
        )),
        Some((None, Some("f0000000-0000-4000-8000-00000000000c")))
    );
    assert_eq!(order.state, v1::OrderState::Terminal as i32);
    assert_eq!(order.venue_status.as_deref(), Some("cancelled_by_user"));
}

fn order_sizes(orders: &[v1::OrderRecord]) -> Vec<String> {
    orders
        .iter()
        .map(|order| {
            match order
                .original_size
                .as_ref()
                .and_then(|size| size.size.as_ref())
            {
                Some(v1::order_size::Size::BaseQuantity(value)) => {
                    format!("base {}", decimal_text(value))
                }
                Some(v1::order_size::Size::QuoteQuantity(value)) => {
                    format!("quote {}", decimal_text(value))
                }
                None => "none".to_owned(),
            }
        })
        .collect()
}

/// Rule: OKX sizes a Spot market order in the unit its `tgtCcy` names: `quote_ccy` is a quote
/// quantity and `base_ccy` a base quantity. A Spot market order that omits `tgtCcy`, or states it
/// empty, is sized in quote for a buy and base for a sell. A Spot limit order stays a base
/// quantity.
/// Owner: the OKX order decoder.
/// Interface: `OkxExecutionResponseDecoder::decode_open_orders`.
/// Inputs: `corpora/okx/deterministic/rest_open_orders_quote_sized.json`: a market buy sized in
/// quote, a market sell sized in base, a market buy with an empty `tgtCcy`, a market sell with no
/// `tgtCcy`, and a limit buy with no `tgtCcy`.
/// Must observe: quote sizes of 20, base sizes of 0.01, 0.02 and 0.03, and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no OKX account is read.
#[test]
fn okx_orders_state_their_size_in_the_unit_tgt_ccy_names() {
    okx_spot_instrument();
    let batch = venue_registry::okx::OkxExecutionResponseDecoder::decode_open_orders(
        &v1::GetOpenOrdersRequest {
            context: Some(whole_account_read()),
            account_scope: Some(okx_unified_scope()),
            instrument: None,
        },
        &deterministic_fixture("okx", "rest_open_orders_quote_sized.json"),
        1_700_000_000_100,
    )
    .expect("the open-order answer decodes");
    assert_eq!(
        order_sizes(&batch.orders),
        [
            "quote 20",
            "base 0.01",
            "quote 20",
            "base 0.02",
            "base 0.03"
        ]
    );
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
}

/// Rule: OKX's `orders` channel sizes a Spot market order in the unit its `tgtCcy` names; the
/// fill keeps the `fillSz` the row states.
/// Owner: the OKX private-stream decoder.
/// Interface: `OkxPrivateFrameDecoder::decode`.
/// Inputs: `corpora/okx/deterministic/private_orders_quote_sized.json`: a filled market buy
/// sized 30 in quote, with `fillSz` 0.01.
/// Must observe: a fill of 0.01 and an order sized 30 in quote.
/// Proof limit: decoding of a hand-authored fixture; no OKX private session is opened. The unit
/// OKX states `fillSz` in for a `quote_ccy` order is not established here.
#[test]
fn okx_private_orders_state_their_size_in_the_unit_tgt_ccy_names() {
    use v1::private_event_payload::Payload;
    okx_spot_instrument();
    let outcome = venue_registry::okx::OkxPrivateFrameDecoder::new("fixture-okx-uid".to_owned())
        .decode(
            &okx_unified_scope(),
            &deterministic_fixture("okx", "private_orders_quote_sized.json"),
        )
        .expect("the orders frame decodes");
    let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
        panic!("the private frame invalidated its source")
    };
    assert_eq!(frame.rejected, Vec::<String>::new());
    let fills = frame
        .events
        .iter()
        .filter_map(|event| match event.payload.payload.as_ref() {
            Some(Payload::Fill(fill)) => fill.quantity.as_ref().map(decimal_text),
            _ => None,
        })
        .collect::<Vec<_>>();
    let orders = frame
        .events
        .iter()
        .filter_map(|event| match event.payload.payload.as_ref() {
            Some(Payload::Order(order)) => Some(order.as_ref().clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(fills, ["0.01"]);
    assert_eq!(order_sizes(&orders), ["quote 30"]);
}

/// Rule: OKX documents `tgtCcy` for Spot market orders only. Every other order is sized in base
/// units on Spot and in contracts on swaps, whatever `tgtCcy` it states.
/// Owner: the OKX order decoder.
/// Interface: `OkxExecutionResponseDecoder::decode_open_orders`.
/// Inputs: `corpora/okx/deterministic/rest_open_orders_tgt_ccy_elsewhere.json`: a Spot limit buy
/// of 0.01 and a swap market buy of 2 contracts, each stating `tgtCcy` `quote_ccy`. The swap's
/// contract value, 0.01 ETH, is the set's swap catalog's (`catalog_swap.json`).
/// Must observe: base sizes of 0.01 and 0.02, and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no OKX account is read.
#[test]
fn okx_orders_other_than_spot_market_ignore_tgt_ccy() {
    okx_spot_instrument();
    venue_registry::okx::decode_catalog(
        v1::MarketType::Futures,
        &deterministic_fixture("okx", "catalog_swap.json"),
        catalog_observed_at(),
    )
    .expect("the synthetic OKX swap catalog decodes");
    let batch = venue_registry::okx::OkxExecutionResponseDecoder::decode_open_orders(
        &v1::GetOpenOrdersRequest {
            context: Some(whole_account_read()),
            account_scope: Some(okx_unified_scope()),
            instrument: None,
        },
        &deterministic_fixture("okx", "rest_open_orders_tgt_ccy_elsewhere.json"),
        1_700_000_000_200,
    )
    .expect("the open-order answer decodes");
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
    assert_eq!(order_sizes(&batch.orders), ["base 0.01", "base 0.02"]);
}

/// Rule: an OKX `orders` row sizes a Spot market order in the unit its `tgtCcy` names; an order
/// that omits it, or states it empty, is sized in quote for a buy and base for a sell, and its fill
/// keeps the base `fillSz` the row states. A row whose order EXI cannot express still reports its
/// fill and remembers its deduplication key; the order is refused on its own beside it, and a
/// hedge-mode row (`posSide` `long` or `short`) is refused whole.
/// Owner: the OKX private-stream decoder.
/// Interface: `OkxPrivateFrameDecoder::decode`.
/// Inputs: `corpora/okx/deterministic/private_orders_tgt_ccy.json`: a filled Spot market buy that
/// states an empty `tgtCcy` and one that names a `tgtCcy` EXI does not read, decoded twice on the
/// same decoder, plus a linear-swap row stating `posSide: "long"`.
/// Must observe: on the first decode, both fills with their trade IDs and economics
/// (`position_side` `None`), the first order sized 30 in quote, and the second order rejected
/// naming `tgtCcy`; on the second decode, no event (the trade rows are deduplicated); and the
/// hedge-mode row refused whole with `posSide`.
/// Proof limit: decoding of hand-authored fixtures; no OKX private session is opened.
#[test]
fn okx_private_orders_apply_the_tgt_ccy_default_beside_a_refused_order() {
    okx_spot_instrument();
    venue_registry::okx::decode_catalog(
        v1::MarketType::Futures,
        &deterministic_fixture("okx", "catalog_swap.json"),
        catalog_observed_at(),
    )
    .expect("the synthetic OKX Swap catalog decodes");

    let mut decoder =
        venue_registry::okx::OkxPrivateFrameDecoder::new("fixture-okx-uid".to_owned());
    let payload = deterministic_fixture("okx", "private_orders_tgt_ccy.json");
    let first = decoder
        .decode(&okx_unified_scope(), &payload)
        .expect("the orders frame decodes");
    let exi_venues::PrivateFrameOutcome::Data(frame) = first else {
        panic!("the orders frame is data")
    };
    assert_eq!(frame.events.len(), 3, "two fills and the expressible order");
    let fills = frame
        .events
        .iter()
        .filter_map(|event| match event.payload.payload.as_ref()? {
            v1::private_event_payload::Payload::Fill(fill) => Some((
                fill.trade_id.as_str(),
                fill.client_order_id.as_str(),
                fill.price.as_ref().map(decimal_text),
                fill.quantity.as_ref().map(decimal_text),
                fill.commission.as_ref().map(decimal_text),
                fill.commission_asset.as_str(),
                fill.position_side,
            )),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        fills,
        [
            (
                "9096",
                "web96",
                Some("3000".to_owned()),
                Some("0.01".to_owned()),
                Some("0.00001".to_owned()),
                "ETH",
                None,
            ),
            (
                "9097",
                "web97",
                Some("3000".to_owned()),
                Some("0.01".to_owned()),
                Some("0.00001".to_owned()),
                "ETH",
                None,
            ),
        ],
        "both fills keep their base quantity and stated economics"
    );
    let orders = frame
        .events
        .iter()
        .filter_map(|event| match event.payload.payload.as_ref()? {
            v1::private_event_payload::Payload::Order(order) => Some(order.as_ref().clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(order_sizes(&orders), ["quote 30"]);
    assert_eq!(
        frame.rejected,
        ["OKX response field tgtCcy is unsupported: other_ccy"],
        "only the order that names an unread unit is refused"
    );

    let second = decoder
        .decode(&okx_unified_scope(), &payload)
        .expect("replaying the refused-order frame decodes");
    let exi_venues::PrivateFrameOutcome::Data(replay) = second else {
        panic!("replaying the orders frame is data")
    };
    assert!(
        replay.events.is_empty(),
        "the remembered trade rows are deduplicated across replays even though an order was refused"
    );
    assert!(
        replay.rejected.is_empty(),
        "deduplicating the remembered trade rows skips re-reporting them: {:?}",
        replay.rejected
    );

    let hedge_payload = serde_json::json!({
        "arg": { "channel": "orders", "instType": "SWAP", "uid": "fixture-okx-uid" },
        "data": [{
            "instType": "SWAP",
            "instId": "ETH-USDT-SWAP",
            "ordId": "98",
            "clOrdId": "web98",
            "state": "filled",
            "ordType": "limit",
            "side": "buy",
            "posSide": "long",
            "reduceOnly": "false",
            "sz": "1",
            "px": "3000",
            "accFillSz": "1",
            "avgPx": "3000",
            "fillSz": "1",
            "fillPx": "3000",
            "fillTime": "1700000000098",
            "fillFee": "-0.01",
            "fillFeeCcy": "USDT",
            "fillPnl": "0",
            "execType": "T",
            "tradeId": "9098",
            "uTime": "1700000000100"
        }]
    })
    .to_string();
    let hedge = decoder
        .decode(&okx_unified_scope(), hedge_payload.as_bytes())
        .expect("hedge-mode frame decodes with per-row refusal");
    let exi_venues::PrivateFrameOutcome::Data(hedge_frame) = hedge else {
        panic!("hedge-mode orders frame is data")
    };
    assert!(
        hedge_frame.events.is_empty(),
        "a hedge-mode row emits neither fill nor order"
    );
    assert_eq!(hedge_frame.rejected.len(), 1);
    assert!(
        hedge_frame.rejected[0].contains("posSide"),
        "hedge-mode refusal names posSide: {:?}",
        hedge_frame.rejected
    );
}

/// Rule: OKX's `orders` channel reports a fill's fee as the venue states it. A zero commission,
/// including a maker rebate, keeps its `fillFeeCcy`; the fill is not refused.
/// Owner: the OKX private-stream decoder.
/// Interface: `OkxPrivateFrameDecoder::decode`.
/// Inputs: `corpora/okx/deterministic/private_orders_zero_fee.json`: a fill whose `fillFee` is
/// zero and a fill whose positive `fillFee` is a maker rebate.
/// Must observe: both fills with commission zero, their stated fee asset, and the rebate beside
/// its asset; no rejected row.
/// Proof limit: decoding of a hand-authored fixture; no OKX private session is opened.
#[test]
fn okx_private_orders_report_a_zero_commission_fill_with_its_fee_asset() {
    okx_spot_instrument();
    let outcome = venue_registry::okx::OkxPrivateFrameDecoder::new("fixture-okx-uid".to_owned())
        .decode(
            &okx_unified_scope(),
            &deterministic_fixture("okx", "private_orders_zero_fee.json"),
        )
        .expect("the orders frame decodes");
    let exi_venues::PrivateFrameOutcome::Data(frame) = outcome else {
        panic!("the orders frame is data")
    };
    assert_eq!(frame.rejected, Vec::<String>::new(), "no row is rejected");
    let fills: Vec<&v1::FillRecord> = frame
        .events
        .iter()
        .filter_map(|event| match event.payload.payload.as_ref()? {
            v1::private_event_payload::Payload::Fill(fill) => Some(fill.as_ref()),
            _ => None,
        })
        .collect();
    let facts: Vec<(&str, String, &str, Option<String>)> = fills
        .iter()
        .map(|fill| {
            (
                fill.trade_id.as_str(),
                decimal_text(
                    fill.commission
                        .as_ref()
                        .expect("a fill states its commission"),
                ),
                fill.commission_asset.as_str(),
                fill.rebate.as_ref().map(decimal_text),
            )
        })
        .collect();
    assert_eq!(
        facts,
        [
            ("9083", "0".to_owned(), "USDT", None),
            ("9084", "0".to_owned(), "ETH", Some("0.0001".to_owned())),
        ],
        "each fill states its own commission and fee asset"
    );
}

/// Rule: a Spot conditional order's market leg is sent with `tgtCcy` `base_ccy`, as a plain Spot
/// market order is, so OKX sizes it in the base asset. OKX's place-algo-order request documents
/// `tgtCcy` for a Spot market buy conditional order, with quote as a buy's default.
/// Owner: OKX conditional placement.
/// Interface: the OKX `VenueExecution` over a loopback `trade/order-algo` answer.
/// Inputs: `corpora/okx/deterministic/rest_algo_order_placed.json`: an algo-order
/// acknowledgement in OKX's documented shape.
/// Must observe: one request whose body states `tgtCcy` `base_ccy`, `sz` 0.01 and the market
/// leg's `slOrdPx` -1.
/// Proof limit: the request EXI sends; OKX's acceptance and what the triggered child order's row
/// states are not established.
#[tokio::test]
async fn okx_spot_conditional_market_leg_is_sent_sized_in_base() {
    use exi_venues::venue::language::{ExecutionCall, MutationDispatch};
    let instrument = okx_spot_instrument();
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Okx as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Unified as i32,
    };
    let mutation = v1::MutationIdentity {
        command_id: "okx-conditional-example".to_owned(),
        namespace: Some("alpha".to_owned()),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account),
            namespace: "alpha".to_owned(),
        })),
    };
    let leg = v1::PlaceOrderRequest {
        mutation: Some(mutation.clone()),
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Market as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(exact_decimal("0.01"))),
        }),
        price: None,
        execution_constraint: None,
        reduce_only: false,
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: "oka1ETHUSDTt0123456789abcdef".to_owned(),
        risk_reducing_exit: None,
        margin_mode: v1::MarginMode::Unspecified as i32,
        read_back: false,
    };
    let call = ExecutionCall::PlaceConditionalOrder(v1::PlaceConditionalOrderRequest {
        mutation: Some(mutation),
        account_scope: Some(scope),
        instrument: Some(instrument),
        specification: Some(v1::ConditionalOrderSpecification {
            form: Some(v1::conditional_order_specification::Form::PriceTrigger(
                v1::PriceTrigger {
                    reference: v1::TriggerReference::Last as i32,
                    comparator: v1::TriggerComparator::AtOrAbove as i32,
                    price: Some(exact_decimal("3000")),
                },
            )),
            triggered_legs: vec![v1::ConditionalOrderLeg {
                client_item_id: "entry".to_owned(),
                order: Some(leg),
                trigger: None,
            }],
        }),
        client_conditional_id: "oka1ETHUSDTt0123456789abcdee".to_owned(),
    });
    let (_, requests) = venue_loopback(
        v1::ExiVenue::Okx,
        "okx",
        VenueCredentials {
            api_key: SecretValue::new("offline-okx-key".to_owned()),
            api_secret: SecretValue::new("offline-okx-secret".to_owned()),
            api_passphrase: Some(SecretValue::new("offline-okx-passphrase".to_owned())),
        },
        call,
        Some(MutationDispatch::RiskIncreasing),
        &["rest_algo_order_placed.json"],
    )
    .await;
    let request = &requests[0];
    let body_start = request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("the request has a body")
        + 4;
    let body: serde_json::Value =
        serde_json::from_slice(&request[body_start..]).expect("the request body is JSON");
    assert_eq!(
        (
            body["ordType"].as_str(),
            body["tgtCcy"].as_str(),
            body["sz"].as_str(),
            body["slOrdPx"].as_str(),
        ),
        (
            Some("conditional"),
            Some("base_ccy"),
            Some("0.01"),
            Some("-1")
        ),
        "the algo order {body}"
    );
}

/// Run one OKX conditional placement through loopback and return the request body.
async fn okx_conditional_body(
    call: exi_venues::venue::language::ExecutionCall,
) -> serde_json::Value {
    let (_, requests) = venue_loopback(
        v1::ExiVenue::Okx,
        "okx",
        VenueCredentials {
            api_key: SecretValue::new("offline-okx-key".to_owned()),
            api_secret: SecretValue::new("offline-okx-secret".to_owned()),
            api_passphrase: Some(SecretValue::new("offline-okx-passphrase".to_owned())),
        },
        call,
        Some(exi_venues::venue::language::MutationDispatch::RiskIncreasing),
        &["rest_algo_order_placed.json"],
    )
    .await;
    let request = &requests[0];
    let body_start = request
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("the request has a body")
        + 4;
    serde_json::from_slice(&request[body_start..]).expect("the request body is JSON")
}

/// Rule: an OKX OCO body carries the side, size, margin and position settings both legs share,
/// and a Spot market leg's `tgtCcy` is the body's unit whichever leg comes first.
/// Owner: OKX conditional placement.
/// Interface: the OKX `VenueExecution` over a loopback `trade/order-algo` answer.
/// Inputs: `corpora/okx/deterministic/rest_algo_order_placed.json`: an algo-order
/// acknowledgement in OKX's documented shape, requested for a Spot OCO whose legs are a GTC
/// limit and a market order, once for each leg order.
/// Must observe: two OCO bodies that both state `tgtCcy` `base_ccy`, `sz` 0.1, the limit leg's
/// `slOrdPx` 3100 and the market leg's `tpOrdPx` -1.
/// Proof limit: the requests EXI sends; OKX's acceptance is not established.
#[tokio::test]
async fn okx_oco_keeps_a_market_legs_target_currency_in_either_leg_order() {
    use exi_venues::venue::language::ExecutionCall;

    let instrument = okx_spot_instrument();
    let account = v1::AccountIdentity {
        venue: v1::ExiVenue::Okx as i32,
        account_uid: "documented-example-account".to_owned(),
    };
    let scope = v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: v1::WalletKind::Unified as i32,
    };
    let mutation = v1::MutationIdentity {
        command_id: "okx-oco-example".to_owned(),
        namespace: Some("alpha".to_owned()),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account),
            namespace: "alpha".to_owned(),
        })),
    };
    let leg = |client_item_id: &str,
               client_order_id: &str,
               order_type: v1::OrderType,
               price: Option<&str>,
               comparator: v1::TriggerComparator,
               trigger_price: &str|
     -> v1::ConditionalOrderLeg {
        v1::ConditionalOrderLeg {
            client_item_id: client_item_id.to_owned(),
            order: Some(v1::PlaceOrderRequest {
                mutation: Some(mutation.clone()),
                account_scope: Some(scope.clone()),
                instrument: Some(instrument.clone()),
                side: v1::OrderSide::Sell as i32,
                order_type: order_type as i32,
                size: Some(v1::OrderSize {
                    size: Some(v1::order_size::Size::BaseQuantity(exact_decimal("0.1"))),
                }),
                price: price.map(exact_decimal),
                execution_constraint: (order_type == v1::OrderType::Limit)
                    .then_some(v1::OrderExecutionConstraint::Gtc as i32),
                reduce_only: false,
                position_side: v1::PositionSide::OneWay as i32,
                margin_side_effect: v1::MarginSideEffect::None as i32,
                client_order_id: client_order_id.to_owned(),
                risk_reducing_exit: None,
                margin_mode: v1::MarginMode::Unspecified as i32,
                read_back: false,
            }),
            trigger: Some(v1::conditional_order_leg::Trigger::PriceTrigger(
                v1::PriceTrigger {
                    reference: v1::TriggerReference::Last as i32,
                    comparator: comparator as i32,
                    price: Some(exact_decimal(trigger_price)),
                },
            )),
        }
    };
    let limit = leg(
        "stop-loss",
        "oka1ETHUSDTt0123456789abcde1",
        v1::OrderType::Limit,
        Some("3100"),
        v1::TriggerComparator::AtOrBelow,
        "3050",
    );
    let market = leg(
        "take-profit",
        "oka1ETHUSDTt0123456789abcde2",
        v1::OrderType::Market,
        None,
        v1::TriggerComparator::AtOrAbove,
        "3150",
    );
    let call = |legs: Vec<v1::ConditionalOrderLeg>| {
        ExecutionCall::PlaceConditionalOrder(v1::PlaceConditionalOrderRequest {
            mutation: Some(mutation.clone()),
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            specification: Some(v1::ConditionalOrderSpecification {
                form: Some(v1::conditional_order_specification::Form::Linked(
                    v1::LinkedOrderGroup {
                        kind: v1::LinkedOrderKind::Oco as i32,
                        legs,
                    },
                )),
                triggered_legs: Vec::new(),
            }),
            client_conditional_id: "oka1ETHUSDTt0123456789abcdee".to_owned(),
        })
    };
    let bodies = [
        okx_conditional_body(call(vec![market.clone(), limit.clone()])).await,
        okx_conditional_body(call(vec![limit, market])).await,
    ];
    for body in &bodies {
        assert_eq!(
            (
                body["ordType"].as_str(),
                body["side"].as_str(),
                body["tgtCcy"].as_str(),
                body["sz"].as_str(),
                body["tpOrdPx"].as_str(),
                body["slOrdPx"].as_str(),
            ),
            (
                Some("oco"),
                Some("sell"),
                Some("base_ccy"),
                Some("0.1"),
                Some("-1"),
                Some("3100"),
            ),
            "the OCO body {body}"
        );
    }
}

/// Rule: Kraken sizes an order whose `oflags` carry `viqc` in the quote asset; any other order is
/// sized in the base asset.
/// Owner: the Kraken Spot order decoder.
/// Interface: `KrakenExecutionResponseDecoder::decode_order`.
/// Inputs: `corpora/kraken/deterministic/spot-query-market-orders.body`: a market buy with
/// `viqc` and a market sell without it.
/// Must observe: a quote size of 20 and a base size of 0.01.
/// Proof limit: decoding of a hand-authored fixture; no Kraken account is read.
#[test]
fn kraken_spot_orders_state_their_size_in_the_unit_viqc_names() {
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let body = deterministic_fixture("kraken", "spot-query-market-orders.body");
    let orders = ["OKRMKB-BBBBB-BBBBBB", "OKRMKS-SSSSS-SSSSSS"].map(|exchange_order_id| {
        venue_registry::kraken::KrakenExecutionResponseDecoder::decode_order(
            &kraken_order_selector(&scope, &instrument, exchange_order_id),
            &body,
            &mut OrderIdCache::default(),
            1_700_000_600_000,
        )
        .unwrap_or_else(|error| panic!("{exchange_order_id} is found: {error}"))
    });
    assert_eq!(order_sizes(&orders), ["quote 20", "base 0.01"]);
}

/// Rule: OKX's fills read reports a fill of an order placed without a client order ID as foreign,
/// and keeps a client order ID in no registered space.
/// Owner: the OKX fills decoder.
/// Interface: `OkxExecutionResponseDecoder::decode_fills`.
/// Inputs: `corpora/okx/deterministic/rest_fills_unregistered.json`: one fill of each such order.
/// Must observe: both fills with their owners, and no refused row.
/// Proof limit: decoding of a hand-authored fixture; no OKX account is read.
#[test]
fn okx_fills_report_fills_of_orders_outside_the_registered_spaces() {
    let instrument = okx_spot_instrument();
    let batch = venue_registry::okx::OkxExecutionResponseDecoder::decode_fills(
        &v1::GetFillsRequest {
            context: Some(whole_account_read()),
            account_scope: Some(okx_unified_scope()),
            instrument: Some(instrument),
            client_order_id: None,
            exchange_order_id: None,
            start_time: Some(milliseconds(1_700_000_000_000)),
            end_time_exclusive: Some(milliseconds(1_700_000_010_000)),
            limit: 50,
        },
        &deterministic_fixture("okx", "rest_fills_unregistered.json"),
    )
    .expect("the fills answer decodes");
    assert_eq!(
        fill_owners(&batch.fills),
        [("9081", "web81", None), ("9082", "", Some("foreign"))]
    );
    assert_eq!(refusal_details(&batch.refused_rows), Vec::<&str>::new());
}

/// Rule: Kraken's absolute `EService:Throttled` timestamp defers public reads.
/// Owner: Kraken's REST failure mapping and public history adapter.
/// Interface: public history through a loopback Kraken response and the shared REST authority.
/// Inputs: `corpora/kraken/deterministic/throttled.body`, Kraken's documented throttle envelope
/// with a future Unix timestamp.
/// Must observe: the refusal and a public deferral ending at the stated timestamp.
/// Proof limit: refusal mapping and local authority state; no venue request or credential acceptance.
#[tokio::test]
async fn kraken_public_history_records_the_stated_throttle_deadline() {
    use exi_venues::venue::history_acquisition::{
        HistoryAcquisition, HistorySources, PublicHistoryCall,
    };
    use exi_venues::venue::language::CallScope;
    use exi_venues::{RestAuthorityError, RestWorkClass};
    let deadline_s = 4_102_444_800_u64;
    let response = String::from_utf8(deterministic_fixture("kraken", "throttled.body"))
        .expect("the Kraken throttle fixture is text");
    let (origin, server) = serve_http_once(response).await;
    let adapter = venue_registry::venue(v1::ExiVenue::Kraken)
        .expect("venue registry exposes the Kraken adapter");
    let config = VenueConfig {
        venue: v1::ExiVenue::Kraken,
        http: VenueHttpSettings {
            spot_receive_window_ms: 5_000,
            futures_receive_window_ms: 5_000,
            timeout_ms: 5_000,
            pool_max_idle_per_host: 1,
            pool_idle_timeout_ms: 1_000,
            connect_timeout_ms: 1_000,
            tcp_keepalive_ms: 1_000,
        },
        settings: adapter
            .settings(&BTreeMap::new(), None)
            .expect("Kraken public settings need no credentials"),
        credentials: None,
        account: None,
        endpoints_override: Some(endpoints(origin.clone())),
    };
    let authority = RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("Kraken public REST authority builds without venue contact");
    let endpoints = endpoints(origin.clone());
    let client = reqwest::Client::new();
    let request = PublicHistoryCall::GetHistoricalTrades(v1::HistoricalTradeRequest {
        instrument: Some(kraken_case(v1::MarketType::Spot).1),
        start_time: Some(v1::Timestamp {
            epoch_value: 1_700_000_000_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }),
        end_time_exclusive: Some(v1::Timestamp {
            epoch_value: 1_700_000_060_000,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::SourceEvent as i32,
        }),
        page_size: 100,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        kind: v1::HistoricalTradeKind::Individual as i32,
        native_start_id: None,
    });
    let mut acquisition = HistoryAcquisition::new(
        &client,
        &authority,
        CallScope::new("offline-kraken-throttle-client", None),
        v1::ExiVenue::Kraken,
        v1::MarketType::Spot,
        HistorySources {
            endpoints: &endpoints,
            credential: None,
            catalog: None,
        },
    );
    assert!(
        adapter
            .history(&request, &origin, &mut acquisition)
            .await
            .is_err(),
        "Kraken throttle response was not returned as a refusal"
    );
    server.await.expect("Kraken throttle response was served");

    match authority.acquire_public(
        "offline-kraken-throttle-follow-up",
        RestWorkClass::HistoricalBackfill,
        v1::ExiVenue::Kraken,
        v1::MarketType::Spot,
        1,
    ) {
        Err(RestAuthorityError::VenueDeferred { deferral }) => {
            assert_eq!(
                deferral.expires_at_epoch_ms.div_euclid(1_000),
                i64::try_from(deadline_s).expect("test deadline fits the contract clock"),
                "Kraken throttle timestamp did not become the public deferral deadline"
            );
            assert!(
                deferral.venue_evidence.contains("EService:Throttled:"),
                "Kraken public deferral lost the venue's throttle evidence"
            );
        }
        _ => panic!("Kraken throttle response did not defer the next public read"),
    }
}

/// Rule: a Kraken Spot whole-account cancel-all cancels every open order it can express and
/// answers each row it cannot express with the decoder's own disposition, instead of sending no
/// cancel at all.
/// Owner: Kraken execution dispatch.
/// Interface: the Kraken `VenueExecution` over loopback `OpenOrders`, `CancelOrder` and
/// `QueryOrders` answers.
/// Inputs: `corpora/kraken/deterministic/spot-open-orders-cancel-all.body`: two expressible
/// limit orders and one stop-loss row EXI cannot express; the documented CancelOrder answer and
/// `spot-query-canceled-orders-cancel-all.body` for each cancel's identity read.
/// Must observe: two cancelled results in the list's order, one terminal row failure carrying
/// the contract row-refusal problem with the decoder's order-type reason, every result valid,
/// and cancel requests for both expressible orders and none for the refused row.
/// Proof limit: synthetic answers only; no Kraken account is read or changed.
#[tokio::test]
async fn kraken_spot_cancel_all_cancels_expressible_orders_beside_a_refused_row() {
    use exi_venues::venue::language::{ExecutionCall, ExecutionReply};
    let (scope, instrument) = kraken_case(v1::MarketType::Spot);
    let call = ExecutionCall::CancelAllOrders(v1::CancelAllOrdersRequest {
        mutation: Some(v1::MutationIdentity {
            namespace: Some("alpha".to_owned()),
            command_id: "offline-kraken-cancel-all".to_owned(),
            context: Some(Box::new(v1::ExecutionContext {
                account: scope.account.clone(),
                namespace: "alpha".to_owned(),
            })),
        }),
        account_scope: Some(scope),
        instrument: Some(instrument),
        whole_account: Some(true),
    });
    let (reply, requests) = kraken_loopback_requests(
        call,
        None,
        &[
            "spot-open-orders-cancel-all.body",
            "spot-cancel-order.body",
            "spot-query-canceled-orders-cancel-all.body",
            "spot-cancel-order.body",
            "spot-query-canceled-orders-cancel-all.body",
        ],
    )
    .await;
    let ExecutionReply::CancelAllOrders(result) = reply else {
        panic!("Kraken cancel-all answered another operation")
    };
    let Some(v1::cancel_all_orders_result::Outcome::Canceled(success)) = result.outcome else {
        panic!("Kraken cancel-all reported a command failure")
    };
    success
        .validate_contract()
        .expect("the cancel-all answer satisfies the contract");
    let cancelled = success
        .results
        .iter()
        .filter_map(|result| match &result.outcome {
            Some(v1::cancel_order_result::Outcome::Canceled(success)) => success
                .order
                .as_ref()
                .and_then(|order| order.order.as_ref())
                .and_then(|reference| reference.exchange_order_id.as_deref()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        cancelled,
        ["OKRAAA-AAAAA-AAAAAA", "OKRCCC-CCCCC-CCCCCC"],
        "every expressible order is cancelled in the list's order"
    );
    let refused = success
        .results
        .iter()
        .filter_map(|result| match &result.outcome {
            Some(v1::cancel_order_result::Outcome::Failure(failure)) => Some(failure),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(refused.len(), 1, "the unexpressible row is reported once");
    refused[0]
        .validate_contract()
        .expect("the row refusal satisfies the contract");
    let Some(v1::operation_failure::Failure::Terminal(terminal)) = &refused[0].failure else {
        panic!("a row the contract cannot express answers terminal")
    };
    let problem = terminal.problem.as_ref().expect("a terminal problem");
    assert_eq!(
        (
            problem.error_id,
            problem.category,
            problem.retry_disposition
        ),
        (
            exi_venues::venue::dispatch::ROW_REFUSAL_ERROR_ID,
            v1::ProblemCategory::Contract as i32,
            v1::RetryDisposition::Terminal as i32
        ),
        "the row keeps the decoder's contract refusal"
    );
    assert!(
        problem.detail.contains("OKRDDD-DDDDD-DDDDDD")
            && problem.detail.contains("order_type")
            && problem.detail.contains("stop-loss")
            && problem.detail.contains("sent no cancel"),
        "the refusal names the row, the decoder's order-type reason and that no cancel was \
         sent: {}",
        problem.detail
    );
    assert_eq!(
        requests.len(),
        5,
        "one open-order read, then a cancel and an identity read per expressible order"
    );
    for request in requests {
        let request = String::from_utf8_lossy(&request);
        assert!(
            !request.contains("OKRDDD-DDDDD-DDDDDD"),
            "no cancel is sent for the refused row"
        );
    }
}
