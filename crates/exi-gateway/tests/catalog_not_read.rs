//! The historical service answers a candle, funding or risk-tier request whose
//! catalog it has not read yet with the retryable problem 7614.
//!
//! Governing rules: `docs/governance.md` § What EXI holds ("A copy never
//! stands for 'the venue has nothing here'") and `docs/implementation/runtime.md`.
//! No catalog is read in this test process. A candle read first syncs the
//! venue's clock, so OKX's REST origin is a loopback that answers its time;
//! every other venue endpoint refuses connections.

use exi_contract::{format_instrument_id, v1};
use exi_gateway::scheduler::SafetyReservations;
use exi_gateway::venue::CATALOG_NOT_DISCOVERED_ERROR_ID;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, TcpListener};
use std::time::{SystemTime, UNIX_EPOCH};

fn instrument(venue: v1::ExiVenue, market: v1::MarketType) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format_instrument_id(venue, market, "ETHUSDT"),
        venue: venue as i32,
        market_type: market as i32,
        venue_symbol: "ETHUSDT".to_owned(),
    }
}

fn now_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after the epoch")
            .as_millis(),
    )
    .expect("the clock fits milliseconds")
}

/// A loopback origin that answers every request with OKX's server time.
fn okx_time_origin() -> url::Url {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let address = listener.local_addr().expect("the loopback address");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut request = [0_u8; 4096];
            let _ = stream.read(&mut request);
            let body = format!(
                r#"{{"code":"0","msg":"","data":[{{"ts":"{}"}}]}}"#,
                now_ms()
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    url::Url::parse(&format!("http://{address}")).expect("a loopback URL")
}

fn service() -> exi_gateway::HistoricalKlineService {
    let mut config = exi_gateway::ExiConfig::public().expect("the public configuration builds");
    let okx = okx_time_origin();
    for venue in &mut config.venues {
        let http = if venue.venue == v1::ExiVenue::Okx {
            okx.clone()
        } else {
            url::Url::parse("http://127.0.0.1:1").expect("a loopback URL")
        };
        let ws = url::Url::parse("ws://127.0.0.1:1").expect("a loopback URL");
        venue.endpoints_override = Some(exi_gateway::VenueEndpoints {
            spot_rest: http.clone(),
            futures_rest: http,
            spot_public_ws: ws.clone(),
            futures_public_ws: ws.clone(),
            spot_business_ws: ws.clone(),
            futures_business_ws: ws.clone(),
            spot_private_ws: ws.clone(),
            futures_private_ws: ws,
        });
    }
    let authority = exi_gateway::RestAuthority::new(
        &config.venues,
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .expect("a REST authority builds without venue contact");
    exi_gateway::HistoricalKlineService::new(&config, authority).expect("the service builds")
}

fn source(epoch_value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}

fn hour_ago() -> (i64, i64) {
    let hour = 3_600_000;
    let end = now_ms() / hour * hour - hour;
    (end - hour, end)
}

fn catalog_not_read(problem: Option<&v1::Problem>) -> bool {
    problem.is_some_and(|problem| {
        problem.error_id == CATALOG_NOT_DISCOVERED_ERROR_ID
            && problem.retry_disposition == v1::RetryDisposition::Retryable as i32
    })
}

#[tokio::test]
async fn requests_before_the_first_catalog_read_answer_the_catalog_problem() {
    let service = service();
    let (start, end) = hour_ago();

    let candles = service
        .get(
            "catalog-not-read",
            None,
            &v1::HistoricalKlineRequest {
                instrument: Some(instrument(v1::ExiVenue::Okx, v1::MarketType::Spot)),
                interval: "1h".into(),
                start_time: Some(source(start)),
                end_time_exclusive: Some(source(end)),
                page_size: 1,
                demand_class: v1::DemandClass::Ordinary as i32,
                continuation: None,
            },
        )
        .await;
    let problem = match &candles.outcome {
        Some(v1::historical_kline_result::Outcome::Problem(problem)) => Some(problem),
        _ => None,
    };
    assert!(
        catalog_not_read(problem),
        "OKX candles before the catalog is read: {candles:?}"
    );

    let funding = service
        .get_funding_rates(
            "catalog-not-read",
            None,
            &v1::HistoricalFundingRateRequest {
                instrument: Some(instrument(v1::ExiVenue::Kucoin, v1::MarketType::Futures)),
                start_time: Some(source(start)),
                end_time_exclusive: Some(source(end)),
                page_size: 1,
                continuation: None,
                demand_class: v1::DemandClass::Ordinary as i32,
            },
        )
        .await;
    let problem = match &funding.outcome {
        Some(v1::historical_funding_rate_result::Outcome::Problem(problem)) => Some(problem),
        _ => None,
    };
    assert!(
        catalog_not_read(problem),
        "KuCoin funding before the catalog is read: {funding:?}"
    );

    let tiers = service
        .get_risk_tiers(
            "catalog-not-read",
            None,
            &v1::GetRiskTiersRequest {
                instrument: Some(instrument(v1::ExiVenue::Gateio, v1::MarketType::Futures)),
                demand_class: v1::DemandClass::Ordinary as i32,
            },
        )
        .await;
    let problem = match &tiers.outcome {
        Some(v1::get_risk_tiers_result::Outcome::Problem(problem)) => Some(problem),
        _ => None,
    };
    assert!(
        catalog_not_read(problem),
        "Gate risk tiers before the catalog is read: {tiers:?}"
    );
}
