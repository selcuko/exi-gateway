//! Gate's retained decimal REST answers, judged against their raw size tokens.
use crate::capture_format::file_digest;
use crate::decimal::Decimal;
use crate::rest_format::{self, interval, Origins, Output, Reader};
use exi_contract::{parse_feed_id, v1};
use exi_venues::venue::historical::KlinePageRequest;
use exi_venues::venue::history_acquisition::{PublicHistoryCall, PublicHistoryReply};
use exi_venues::venue::RawVenueFrame;
use exi_venues::venue_registry;
use exi_venues::{RestAuthority, VenueEndpoints};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn number(value: &Value) -> Decimal {
    let text = value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string());
    Decimal::parse(&text).expect("retained Gate decimal")
}

fn same(actual: Option<&v1::ExactDecimal>, expected: Decimal) {
    assert_eq!(
        Decimal::from_contract(actual.expect("Gate states this value"))
            .expect("exact contract decimal")
            .key(),
        expected.key()
    );
}

fn source_timestamp(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Seconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}

fn size_keys(values: impl IntoIterator<Item = Decimal>) -> Vec<(i128, u32)> {
    let mut keys: Vec<_> = values.into_iter().map(|value| value.key()).collect();
    keys.sort_unstable();
    keys
}

fn absolute(value: Decimal) -> Decimal {
    Decimal {
        unscaled: value.unscaled.abs(),
        scale: value.scale,
    }
}

fn truncated(value: Decimal) -> Decimal {
    let divisor = 10_i128.pow(value.scale);
    Decimal::integer(value.unscaled / divisor)
}

fn output_sizes(output: &Output, label: &str) -> Vec<(i128, u32)> {
    let values: Vec<Decimal> = match output {
        Output::History(PublicHistoryReply::GetHistoricalTrades(result)) => {
            match result.outcome.as_ref() {
                Some(v1::historical_trade_result::Outcome::Page(page)) => page
                    .records
                    .iter()
                    .map(|record| {
                        Decimal::from_contract(
                            record
                                .quantity
                                .as_ref()
                                .and_then(|quantity| quantity.value.as_ref())
                                .expect("Gate historical trade quantity"),
                        )
                        .expect("exact Gate historical trade quantity")
                    })
                    .collect(),
                Some(v1::historical_trade_result::Outcome::Problem(problem)) => {
                    panic!(
                        "finding: Gate {label} reader refused the retained body: {}",
                        problem.detail
                    )
                }
                None => panic!("finding: Gate {label} reader returned no outcome"),
            }
        }
        Output::History(PublicHistoryReply::GetHistoricalOpenInterest(result)) => {
            match result.outcome.as_ref() {
                Some(v1::historical_open_interest_result::Outcome::Page(page)) => page
                    .records
                    .iter()
                    .map(|record| {
                        Decimal::from_contract(
                            record
                                .open_interest
                                .as_ref()
                                .and_then(|quantity| quantity.value.as_ref())
                                .expect("Gate historical open-interest quantity"),
                        )
                        .expect("exact Gate historical open-interest quantity")
                    })
                    .collect(),
                Some(v1::historical_open_interest_result::Outcome::Problem(problem)) => {
                    panic!(
                        "finding: Gate {label} reader refused the retained body: {}",
                        problem.detail
                    )
                }
                None => panic!("finding: Gate {label} reader returned no outcome"),
            }
        }
        Output::History(PublicHistoryReply::GetHistoricalTakerVolumes(result)) => {
            match result.outcome.as_ref() {
                Some(v1::historical_taker_volume_result::Outcome::Page(page)) => page
                    .records
                    .iter()
                    .flat_map(|record| match record.volumes.as_ref() {
                        Some(v1::historical_taker_volume::Volumes::LongShort(volumes)) => {
                            [volumes.long_volume.as_ref(), volumes.short_volume.as_ref()]
                                .into_iter()
                        }
                        _ => panic!("Gate historical taker volume is not long/short"),
                    })
                    .flatten()
                    .map(|quantity| {
                        Decimal::from_contract(
                            quantity
                                .value
                                .as_ref()
                                .expect("Gate historical taker quantity"),
                        )
                        .expect("exact Gate historical taker quantity")
                    })
                    .collect(),
                Some(v1::historical_taker_volume_result::Outcome::Problem(problem)) => {
                    panic!(
                        "finding: Gate {label} reader refused the retained body: {}",
                        problem.detail
                    )
                }
                None => panic!("finding: Gate {label} reader returned no outcome"),
            }
        }
        _ => panic!("Gate {label} returned the wrong history result"),
    };
    size_keys(values)
}

fn judge_history_sizes(output: &Output, expected: &[Decimal], label: &str) -> Result<(), String> {
    let expected = size_keys(expected.iter().copied());
    let decoded = output_sizes(output, label);
    if decoded == expected {
        Ok(())
    } else {
        Err(format!("finding: Gate {label} sizes were not preserved"))
    }
}

fn assert_history_sizes(output: &Output, expected: &[Decimal], label: &str) {
    if let Err(finding) = judge_history_sizes(output, expected, label) {
        panic!("{finding}");
    }
}

fn assert_gate_usd_history_asset(output: &Output) {
    let Output::History(PublicHistoryReply::GetHistoricalOpenInterest(result)) = output else {
        panic!("Gate historical open-interest reader returned the wrong result");
    };
    let Some(v1::historical_open_interest_result::Outcome::Page(page)) = result.outcome.as_ref()
    else {
        panic!("Gate historical open-interest reader returned no page");
    };
    let values: Vec<_> = page
        .records
        .iter()
        .flat_map(|record| &record.additional_values)
        .collect();
    assert!(
        !values.is_empty(),
        "Gate history omitted its stated USD value"
    );
    assert!(
        values.iter().all(|quantity| {
            quantity.unit == v1::HistoricalValueUnit::QuoteAsset as i32
                && quantity.asset.as_deref() == Some("USD")
        }),
        "Gate history did not label its stated USD value as QuoteAsset USD"
    );
}

fn truncate_first_trade_size(body: &[u8]) -> Vec<u8> {
    let mut rows: Value = serde_json::from_slice(body).unwrap();
    let size = number(&rows[0]["size"]);
    rows[0]["size"] = Value::String(truncated(size).render());
    serde_json::to_vec(&rows).unwrap()
}

fn history_instrument(catalog: &v1::CatalogSnapshot) -> v1::InstrumentIdentity {
    catalog
        .instruments
        .iter()
        .filter_map(|record| record.instrument.as_ref())
        .find(|instrument| instrument.venue_symbol == "ETHUSDT")
        .expect("Gate catalog contains ETHUSDT")
        .clone()
}

fn query_pairs(url: &url::Url) -> Vec<(String, String)> {
    let mut pairs: Vec<_> = url
        .query_pairs()
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    pairs.sort_unstable();
    pairs
}

fn matches_retained_request(
    request: &[u8],
    expected_url: &url::Url,
    expected_headers: &BTreeMap<String, String>,
) -> bool {
    let request = String::from_utf8_lossy(request);
    let mut lines = request.lines();
    let mut request_line = lines.next().unwrap_or_default().split_whitespace();
    if request_line.next() != Some("GET") {
        return false;
    }
    let Some(target) = request_line.next() else {
        return false;
    };
    let Ok(actual_url) = url::Url::parse(&format!("http://localhost{target}")) else {
        return false;
    };
    if actual_url.path() != expected_url.path()
        || query_pairs(&actual_url) != query_pairs(expected_url)
    {
        return false;
    }
    let actual_headers: BTreeMap<_, _> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_owned()))
        .filter(|(name, _)| name == "x-gate-size-decimal" || expected_headers.contains_key(name))
        .collect();
    actual_headers == *expected_headers
}

fn manifest_request(manifest: &Value, file: &str) -> (url::Url, BTreeMap<String, String>) {
    let response = manifest["responses"]
        .as_array()
        .unwrap()
        .iter()
        .find(|response| response["file"] == file)
        .unwrap();
    let expected_url = url::Url::parse(response["url"].as_str().unwrap()).unwrap();
    let recorded = if response["request_headers"].is_null() {
        &manifest["request_headers"]
    } else {
        &response["request_headers"]
    };
    let expected_headers = recorded
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| {
            (
                name.to_ascii_lowercase(),
                value.as_str().unwrap().to_owned(),
            )
        })
        .collect();
    (expected_url, expected_headers)
}

async fn serve_history_body(
    body: Vec<u8>,
    expected_url: url::Url,
    expected_headers: BTreeMap<String, String>,
) -> url::Url {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0; 1];
            if stream.read_exact(&mut byte).await.is_err() {
                return;
            }
            request.push(byte[0]);
        }
        let (status, body) = if matches_retained_request(&request, &expected_url, &expected_headers)
        {
            ("200 OK", body)
        } else {
            (
                "400 Bad Request",
                br#"{"label":"invalid request","message":"request did not match retained Gate request"}"#.to_vec(),
            )
        };
        let mut response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .into_bytes();
        response.extend(body);
        stream.write_all(&response).await.unwrap();
    });
    url::Url::parse(&format!("http://{address}/")).unwrap()
}

fn loopback_origins(url: &url::Url) -> Origins {
    let mut ws = url.clone();
    ws.set_scheme("ws").unwrap();
    let production = VenueEndpoints {
        spot_rest: url.clone(),
        futures_rest: url.clone(),
        spot_public_ws: ws.clone(),
        futures_public_ws: ws.clone(),
        spot_business_ws: ws.clone(),
        futures_business_ws: ws.clone(),
        spot_private_ws: ws.clone(),
        futures_private_ws: ws,
    };
    Origins {
        spot: url.clone(),
        futures: url.clone(),
        production,
    }
}

async fn drive_history(
    reader: Reader,
    body: Vec<u8>,
    manifest: &Value,
    response_file: &str,
    catalog: &v1::CatalogSnapshot,
    client: &reqwest::Client,
    authority: &RestAuthority,
) -> Output {
    let (expected_url, expected_headers) = manifest_request(manifest, response_file);
    let url = serve_history_body(body, expected_url, expected_headers).await;
    let origins = loopback_origins(&url);
    rest_format::drive(
        v1::ExiVenue::Gateio,
        v1::MarketType::Futures,
        &reader,
        &origins,
        catalog,
        client,
        authority,
    )
    .await
    .unwrap()
}

#[test]
fn gate_futures_rest_preserves_decimal_sizes() {
    let root = exi_test::corpora::root().join("rest/gateio-futures-size-decimal-20261022");
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(root.join("manifest.json")).unwrap()).unwrap();
    for response in manifest["responses"].as_array().unwrap() {
        let digest = file_digest(&root.join(response["file"].as_str().unwrap())).unwrap();
        assert_eq!(digest.bytes, response["bytes"].as_u64().unwrap());
        assert_eq!(digest.sha256, response["sha256"].as_str().unwrap());
    }
    let load = |file: &str| std::fs::read(root.join(file)).unwrap();
    let json = |file: &str| serde_json::from_slice::<Value>(&load(file)).unwrap();
    let received = |file: &str| {
        let response = manifest["responses"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["file"] == file)
            .unwrap();
        let time = time::OffsetDateTime::parse(
            response["observed_at"].as_str().unwrap(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        v1::Timestamp {
            epoch_value: i64::try_from(time.unix_timestamp_nanos()).unwrap(),
            unit: v1::TimeUnit::Nanoseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    };
    let venue = venue_registry::venue(v1::ExiVenue::Gateio).unwrap();
    let market = v1::MarketType::Futures;
    let catalog = venue
        .decode_catalog(market, &[&load("catalog.body")], received("catalog.body"))
        .unwrap();
    let raw_catalog = json("catalog.body");
    for raw in raw_catalog
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["enable_decimal"] == true)
    {
        let symbol = raw["name"].as_str().unwrap().replace('_', "");
        let record = catalog
            .instruments
            .iter()
            .find(|r| r.instrument.as_ref().unwrap().venue_symbol == symbol)
            .unwrap();
        let factor = number(&raw["quanto_multiplier"]);
        same(
            record.filters.as_ref().unwrap().min_quantity.as_ref(),
            number(&raw["order_size_min"]).multiply(factor).unwrap(),
        );
    }
    let eth = raw_catalog
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "ETH_USDT")
        .unwrap();
    let factor = number(&eth["quanto_multiplier"]);
    let supplement = venue.supplement().unwrap();
    for (file, suffix) in [
        ("depth.body", "depth_snapshot?depth_levels=100"),
        ("poll.body", "taker_volume?interval=5m&snap_ns=300000000000"),
        ("poll.body", "oi_history?interval=5m&snap_ns=300000000000"),
    ] {
        let body = load(file);
        let receive = received(file);
        let feed = parse_feed_id(&format!("feed://gateio/futures/ETHUSDT/{suffix}")).unwrap();
        let frame = RawVenueFrame::new(v1::ExiVenue::Gateio, market, 1, &receive, &body).unwrap();
        let events = supplement.decode(frame, None, &feed).unwrap();
        let raw: Value = serde_json::from_slice(&body).unwrap();
        use v1::normalized_event_payload::Payload as P;
        let mut judged = 0;
        for event in &events {
            match event
                .contract()
                .payload
                .as_ref()
                .and_then(|payload| payload.payload.as_ref())
            {
                Some(P::DepthSnapshot(book)) => {
                    let sides = [(&book.bid_levels, "bids"), (&book.ask_levels, "asks")];
                    for (levels, side) in sides {
                        let rows = raw[side].as_array().unwrap();
                        assert_eq!(levels.len(), rows.len());
                        for (level, row) in levels.iter().zip(rows) {
                            same(
                                level.quantity.as_ref(),
                                number(&row["s"]).multiply(factor).unwrap(),
                            );
                        }
                    }
                }
                Some(P::TakerVolume(volume)) => {
                    same(
                        volume.buy_volume.as_ref(),
                        number(&raw[0]["long_taker_size"]).multiply(factor).unwrap(),
                    );
                    same(
                        volume.sell_volume.as_ref(),
                        number(&raw[0]["short_taker_size"])
                            .multiply(factor)
                            .unwrap(),
                    );
                }
                Some(P::OiHistory(oi)) => {
                    same(
                        oi.open_interest.as_ref(),
                        number(&raw[0]["open_interest"]).multiply(factor).unwrap(),
                    );
                    assert!(oi.open_interest_quote.is_none());
                    assert!(oi.open_interest_quote_origin.is_none());
                    same(
                        oi.open_interest_usd.as_ref(),
                        number(&raw[0]["open_interest_usd"]),
                    );
                }
                _ => continue,
            }
            judged += 1;
        }
        assert!(judged > 0, "{suffix} published no sized event");
    }

    // Gate answered one candle request twice, with and without the decimal-size
    // header, and the manifest records each request's headers. Serve EXI the
    // answer that its own futures request headers select, then judge the
    // decoded volumes against the decimal answer's raw sizes.
    let responses = manifest["responses"].as_array().unwrap();
    let entry = |file: &str| responses.iter().find(|r| r["file"] == file).unwrap();
    let asked = |file: &str| {
        let mut recorded = &entry(file)["request_headers"];
        if recorded.is_null() {
            recorded = &manifest["request_headers"];
        }
        let mut headers = BTreeMap::new();
        for (name, value) in recorded.as_object().unwrap() {
            headers.insert(name.to_ascii_lowercase(), value.as_str().unwrap());
        }
        headers
    };
    let answers = ["klines.body", "klines_without_header.body"];
    assert_eq!(entry(answers[0])["url"], entry(answers[1])["url"]);
    let mut selecting = BTreeSet::new();
    for file in answers {
        selecting.extend(asked(file).into_keys());
    }
    let headers = venue.rest_headers(market);
    let mut selected = Vec::new();
    for file in answers {
        let recorded = asked(file);
        let matches = selecting.iter().all(|name| {
            let sent = headers.get(name.as_str()).and_then(|v| v.to_str().ok());
            sent == recorded.get(name).copied()
        });
        if matches {
            selected.push(file);
        }
    }
    let &[served] = selected.as_slice() else {
        panic!("EXI's Gate candle request selected {selected:?}");
    };
    let url = url::Url::parse(entry(served)["url"].as_str().unwrap()).unwrap();
    let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    let from_ms = query["from"].parse::<i64>().unwrap() * 1_000;
    let to_ms = query["to"].parse::<i64>().unwrap() * 1_000 + 999;
    let instrument = catalog
        .instruments
        .iter()
        .filter_map(|record| record.instrument.as_ref())
        .find(|instrument| instrument.venue_symbol == "ETHUSDT")
        .unwrap();
    let sizes = |file: &str| {
        let mut sizes: Vec<_> = json(file)
            .as_array()
            .unwrap()
            .iter()
            .map(|row| number(&row["v"]).multiply(factor).unwrap().key())
            .collect();
        sizes.sort_unstable();
        sizes
    };
    let expected = sizes("klines.body");
    assert_ne!(
        expected,
        sizes("klines_without_header.body"),
        "the retained candle answers do not distinguish the header"
    );
    let rows = u32::try_from(expected.len()).unwrap();
    let request = KlinePageRequest {
        instrument,
        market,
        interval: interval(v1::ExiVenue::Gateio, market, &query["interval"], false).unwrap(),
        cursor_ms: from_ms,
        end_inclusive_ms: to_ms,
        page_end_exclusive_ms: to_ms + 1,
        page_size: rows,
        wire_page_size: rows,
    };
    let (klines, _) = venue.decode_klines(&load(served), &request).unwrap();
    let mut decoded: Vec<_> = klines
        .iter()
        .map(|kline| {
            let volume = kline.value.as_ref().and_then(|v| v.volume.as_ref());
            Decimal::from_contract(volume.expect("Gate states candle volume"))
                .expect("exact contract decimal")
                .key()
        })
        .collect();
    decoded.sort_unstable();
    assert_eq!(
        decoded, expected,
        "Gate futures candle volumes lost their decimal contract sizes"
    );
}

#[test]
fn gate_futures_history_preserves_decimal_sizes() {
    let root = exi_test::corpora::root().join("rest/gateio-futures-size-decimal-20261022");
    let manifest: Value =
        serde_json::from_slice(&std::fs::read(root.join("manifest.json")).unwrap()).unwrap();
    let load = |file: &str| std::fs::read(root.join(file)).unwrap();
    let response_time = |file: &str| {
        let response = manifest["responses"]
            .as_array()
            .unwrap()
            .iter()
            .find(|response| response["file"] == file)
            .unwrap();
        let time = time::OffsetDateTime::parse(
            response["observed_at"].as_str().unwrap(),
            &time::format_description::well_known::Rfc3339,
        )
        .unwrap();
        v1::Timestamp {
            epoch_value: i64::try_from(time.unix_timestamp_nanos()).unwrap(),
            unit: v1::TimeUnit::Nanoseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        }
    };
    let venue = venue_registry::venue(v1::ExiVenue::Gateio).unwrap();
    let catalog = venue
        .decode_catalog(
            v1::MarketType::Futures,
            &[&load("catalog.body")],
            response_time("catalog.body"),
        )
        .unwrap();
    let instrument = history_instrument(&catalog);
    let trade_request = v1::HistoricalTradeRequest {
        instrument: Some(instrument.clone()),
        start_time: Some(source_timestamp(1_792_692_600)),
        end_time_exclusive: Some(source_timestamp(1_792_692_602)),
        page_size: 1_000,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        kind: v1::HistoricalTradeKind::Individual as i32,
        native_start_id: None,
    };
    let stats_scope = v1::HistoricalStatisticsScope {
        scope: Some(v1::historical_statistics_scope::Scope::Instrument(
            instrument,
        )),
    };
    let stats_window = (1_792_689_000, 1_792_692_601);
    let open_interest_request = v1::HistoricalOpenInterestRequest {
        scope: Some(stats_scope.clone()),
        start_time: Some(source_timestamp(stats_window.0)),
        end_time_exclusive: Some(source_timestamp(stats_window.1)),
        page_size: 1_000,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        interval: "5m".to_owned(),
    };
    let taker_request = v1::HistoricalTakerVolumeRequest {
        scope: Some(stats_scope),
        start_time: Some(source_timestamp(stats_window.0)),
        end_time_exclusive: Some(source_timestamp(stats_window.1)),
        page_size: 1_000,
        continuation: None,
        demand_class: v1::DemandClass::Ordinary as i32,
        credential_account: None,
        interval: "5m".to_owned(),
    };
    let raw_trades: Vec<Value> = serde_json::from_slice(&load("history_trades.body")).unwrap();
    let raw_stats: Vec<Value> = serde_json::from_slice(&load("history_stats.body")).unwrap();
    let in_stats_window = |row: &Value| {
        let time = row["time"].as_i64().expect("Gate statistic time");
        (stats_window.0..stats_window.1).contains(&time)
    };
    let expected_trades: Vec<Decimal> = raw_trades
        .iter()
        .map(|row| absolute(number(&row["size"])))
        .collect();
    let expected_open_interest: Vec<Decimal> = raw_stats
        .iter()
        .filter(|row| in_stats_window(row))
        .map(|row| number(&row["open_interest"]))
        .collect();
    let expected_taker: Vec<Decimal> = raw_stats
        .iter()
        .filter(|row| in_stats_window(row))
        .flat_map(|row| {
            [
                number(&row["long_taker_size"]),
                number(&row["short_taker_size"]),
            ]
        })
        .collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let authority = rest_format::public_authority(
            v1::ExiVenue::Gateio,
            exi_venues::clock::WallClock::System,
        )
        .unwrap();
        let trades_body = load("history_trades.body");
        let trades = drive_history(
            Reader::History(PublicHistoryCall::GetHistoricalTrades(
                trade_request.clone(),
            )),
            trades_body.clone(),
            &manifest,
            "history_trades.body",
            &catalog,
            &client,
            &authority,
        )
        .await;
        assert_history_sizes(&trades, &expected_trades, "historical trades");
        let control = drive_history(
            Reader::History(PublicHistoryCall::GetHistoricalTrades(trade_request)),
            truncate_first_trade_size(&trades_body),
            &manifest,
            "history_trades.body",
            &catalog,
            &client,
            &authority,
        )
        .await;
        assert!(
            judge_history_sizes(&control, &expected_trades, "historical trades").is_err(),
            "Gate historical trades planted truncation control was not caught"
        );
        let open_interest = drive_history(
            Reader::History(PublicHistoryCall::GetHistoricalOpenInterest(
                open_interest_request,
            )),
            load("history_stats.body"),
            &manifest,
            "history_stats.body",
            &catalog,
            &client,
            &authority,
        )
        .await;
        assert_gate_usd_history_asset(&open_interest);
        assert_history_sizes(
            &open_interest,
            &expected_open_interest,
            "historical open interest",
        );
        let taker = drive_history(
            Reader::History(PublicHistoryCall::GetHistoricalTakerVolumes(taker_request)),
            load("history_stats.body"),
            &manifest,
            "history_stats.body",
            &catalog,
            &client,
            &authority,
        )
        .await;
        assert_history_sizes(&taker, &expected_taker, "historical taker volume");
    });
}
