//! Binance refusal evidence, the history share of Binance's limits, and
//! restart admission through the ordinary EXI binary.
// The helpers and imports only the capture tests use are unused without `corpora`.
#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

use exi_contract::v1;
use exi_gateway::{
    rest_share_from_settings, ExiConfig, RestAuthority, RestAuthorityError, RestWorkClass,
    SafetyReservations, REST_IP_SHARE_DIVISOR_KEY, TRADING_HEADROOM_DIVISOR_KEY,
};
use exi_venues::venue_registry;
use serde_json::json;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn authority(wall: exi_gateway::WallClock) -> RestAuthority {
    RestAuthority::new(
        &ExiConfig::public().unwrap().venues,
        "127.0.0.1".parse().unwrap(),
        SafetyReservations::default(),
        wall,
    )
    .unwrap()
}

#[cfg(feature = "corpora")]
fn ban_evidence() -> String {
    exi_test::corpora::read_to_string("binance/rest-refusals-20261022/responses.txt")
        .lines()
        .find(|line| line.starts_with("HTTP 418"))
        .unwrap()
        .to_owned()
}

#[cfg(feature = "corpora")]
#[test]
fn binance_ban_blocks_public_and_signed_paths_and_keeps_the_later_deadline() {
    let rest = authority(exi_gateway::WallClock::System);
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(reqwest::header::RETRY_AFTER, "3600".parse().unwrap());
    rest.record_public_rate_refusal(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        reqwest::StatusCode::IM_A_TEAPOT,
        &headers,
        "catalog",
    )
    .unwrap();
    // A later, shorter ban on the same market must not shorten the first.
    rest.record_ip_ban(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        Duration::from_secs(1),
        &ban_evidence(),
    )
    .unwrap();
    let public = rest.acquire_public(
        "binance-limits",
        RestWorkClass::HistoricalBackfill,
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        1,
    );
    let signed = rest.acquire_authenticated(
        "binance-limits",
        RestWorkClass::Reconciliation,
        &v1::AccountIdentity {
            venue: v1::ExiVenue::Binance as i32,
            account_uid: "account-a".to_owned(),
        },
        v1::MarketType::Futures,
        1,
    );
    for result in [public, signed] {
        let Err(RestAuthorityError::VenueDeferred { deferral }) = result else {
            panic!("an IP ban must defer both paths");
        };
        assert!(deferral.remaining(tokio::time::Instant::now()) > Duration::from_secs(3500));
    }
    drop(
        rest.acquire_public(
            "other-venue",
            RestWorkClass::HistoricalBackfill,
            v1::ExiVenue::Bybit,
            v1::MarketType::Futures,
            1,
        )
        .unwrap(),
    );
}

/// History spends `1 / EXI_REST_IP_SHARE_DIVISOR` of the venue's per-IP window
/// less the `1 / EXI_TRADING_HEADROOM_DIVISOR` kept for trading. Without the
/// settings that is the whole window with a quarter kept.
#[tokio::test]
async fn binance_funding_history_spends_the_declared_share_of_its_five_minute_window() {
    // https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History
    // shares 500 requests per five minutes per IP with fundingInfo.
    let documented_requests = 500;
    let documented_window = Duration::from_secs(300);
    let adapter = venue_registry::venue(v1::ExiVenue::Binance).unwrap();
    let url = "https://fapi.binance.com/fapi/v1/fundingRate"
        .parse()
        .unwrap();
    let pool = adapter
        .public_rate_pool(&url)
        .expect("fundingRate is paced by its own window");
    let (venue, market) = (v1::ExiVenue::Binance, v1::MarketType::Futures);
    // Unset: all 500, of which 125 are kept. A third: 166, of which 41 are kept.
    for (ip_share_divisor, history_requests) in [(None, 375), (Some("3"), 125)] {
        let share = rest_share_from_settings(|key| {
            (key == REST_IP_SHARE_DIVISOR_KEY)
                .then_some(ip_share_divisor)
                .flatten()
                .map(OsString::from)
        })
        .unwrap();
        let rest = RestAuthority::with_share(
            &ExiConfig::public().unwrap().venues,
            "127.0.0.1".parse().unwrap(),
            &[],
            share,
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap();
        let started = Instant::now();
        let mut admitted = 0;
        let retry_after = loop {
            match rest
                .acquire_history("", None, venue, market, 0, Some(pool))
                .await
            {
                Ok(_permit) => admitted += 1,
                Err(RestAuthorityError::RateLimited { retry_after }) => break retry_after,
                Err(error) => panic!("unexpected funding refusal: {error}"),
            }
            assert!(
                admitted <= documented_requests,
                "more than Binance's window admits"
            );
        };
        assert_eq!(admitted, history_requests, "{ip_share_divisor:?}");
        assert!(retry_after + started.elapsed() >= documented_window);
    }
}

/// Both the scheduler window budgets and the decaying weight pool honor
/// `EXI_REST_IP_SHARE_DIVISOR=3` and `EXI_TRADING_HEADROOM_DIVISOR=4`: on
/// Binance USD-M's 2,400-weight/minute limit, a process gets a share of 800,
/// reserves 200 for trading headroom, and stops history at 600.
#[tokio::test]
async fn binance_usdm_history_stops_at_share_less_trading_headroom_for_divisor_3() {
    let venue = v1::ExiVenue::Binance;
    let market = v1::MarketType::Futures;
    for (ip_share_divisor, headroom_divisor, expected_history) in
        [(None, None, 1_797), (Some("3"), Some("4"), 600)]
    {
        let share = rest_share_from_settings(|key| {
            if key == REST_IP_SHARE_DIVISOR_KEY {
                ip_share_divisor.map(OsString::from)
            } else if key == TRADING_HEADROOM_DIVISOR_KEY {
                headroom_divisor.map(OsString::from)
            } else {
                None
            }
        })
        .unwrap();
        let rest = RestAuthority::with_share(
            &ExiConfig::public().unwrap().venues,
            "127.0.0.1".parse().unwrap(),
            &[],
            share,
            SafetyReservations::default(),
            exi_gateway::WallClock::System,
        )
        .unwrap();
        let mut admitted = 0;
        let retry_after = loop {
            match rest.acquire_history("", None, venue, market, 1, None).await {
                Ok(_permit) => admitted += 1,
                Err(RestAuthorityError::RateLimited { retry_after }) => break retry_after,
                Err(error) => panic!("unexpected USD-M history refusal: {error}"),
            }
            assert!(admitted <= 2_400, "exceeded documented USD-M weight limit");
        };
        assert_eq!(
            admitted, expected_history,
            "divisor={ip_share_divisor:?} headroom={headroom_divisor:?}"
        );
        assert!(retry_after > Duration::ZERO);
    }
}

/// A divisor that is not a positive integer, or a profile receiver that is not
/// an http or https URL, stops EXI at boot, before it binds a listener, and the
/// exit names the setting. A rejected receiver URL is never repeated: it may
/// carry credentials. An empty receiver means no profiling: the divisor cases
/// run with one, and still stop on the divisor.
#[test]
fn exi_refuses_to_start_with_a_malformed_setting() {
    const PYROSCOPE_URL_KEY: &str = "EXI_PYROSCOPE_URL";
    let root = std::env::temp_dir().join(format!("exi-settings-{}", std::process::id()));
    let mut cases = Vec::new();
    for key in [REST_IP_SHARE_DIVISOR_KEY, TRADING_HEADROOM_DIVISOR_KEY] {
        for value in ["0", "-3", "three", ""] {
            cases.push((key, value, "is not a positive integer"));
        }
    }
    for value in [
        "not a url",
        "localhost:9999",
        "ftp://127.0.0.1:9999",
        "ftp://operator:super-secret@127.0.0.1:9999/profiles?token=super-secret",
    ] {
        cases.push((PYROSCOPE_URL_KEY, value, "is not an http or https URL"));
    }
    for (key, value, refusal) in cases {
        let output = Command::new(env!("CARGO_BIN_EXE_exi"))
            .env("EXI_SERVICE_BIND", "127.0.0.1:0")
            .env("EXI_MEASUREMENT_BIND", "127.0.0.1:0")
            .env("EXI_STATE_ROOT", &root)
            .env_remove(REST_IP_SHARE_DIVISOR_KEY)
            .env_remove(TRADING_HEADROOM_DIVISOR_KEY)
            .env(PYROSCOPE_URL_KEY, "")
            .env_remove("DATABASE_URL")
            .env(key, value)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{key}={value:?} started EXI");
        let stderr = String::from_utf8_lossy(&output.stderr);
        if key == PYROSCOPE_URL_KEY {
            assert!(
                stderr.contains(&format!("{key} {refusal}")),
                "{key}={value:?}: {stderr}"
            );
            assert!(
                stderr.contains("value redacted"),
                "{key}={value:?}: {stderr}"
            );
            assert!(
                !stderr.contains(value),
                "{key}={value:?} echoed its rejected value: {stderr}"
            );
        } else {
            assert!(
                stderr.contains(&format!("{key}={value} {refusal}")),
                "{key}={value:?}: {stderr}"
            );
        }
        assert!(
            !String::from_utf8_lossy(&output.stdout).contains("listening"),
            "{key}={value:?} bound a listener"
        );
    }
    // A receiver value that is not Unicode is refused without echoing its
    // bytes either.
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        let output = Command::new(env!("CARGO_BIN_EXE_exi"))
            .env("EXI_SERVICE_BIND", "127.0.0.1:0")
            .env("EXI_MEASUREMENT_BIND", "127.0.0.1:0")
            .env("EXI_STATE_ROOT", &root)
            .env_remove(REST_IP_SHARE_DIVISOR_KEY)
            .env_remove(TRADING_HEADROOM_DIVISOR_KEY)
            .env_remove("DATABASE_URL")
            .env(
                PYROSCOPE_URL_KEY,
                std::ffi::OsString::from_vec(vec![0xff, b'x']),
            )
            .output()
            .unwrap();
        assert!(
            !output.status.success(),
            "a non-Unicode receiver started EXI"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("is not valid Unicode"), "{stderr}");
        assert!(stderr.contains("value redacted"), "{stderr}");
        assert!(!stderr.contains("\\xFF"), "receiver bytes echoed: {stderr}");
    }
}

struct Process {
    child: Child,
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct StateDirectory(PathBuf);

impl Drop for StateDirectory {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[cfg(feature = "corpora")]
#[tokio::test]
async fn restarted_exi_sends_no_binance_request_before_the_stored_ban_expires() {
    let root = StateDirectory(std::env::temp_dir().join(format!(
        "exi-binance-ban-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )));
    std::fs::create_dir(&root.0).unwrap();
    let rest = authority(exi_gateway::WallClock::System);
    let writer = rest
        .attach_persistent_rate_cache(root.0.join("rest-rate-cache.json"))
        .unwrap();
    rest.record_ip_ban(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        Duration::from_secs(3600),
        &ban_evidence(),
    )
    .unwrap();
    drop(writer);
    drop(rest);

    // Every configured endpoint is loopback. Only the banned market, Binance
    // futures, uses the observed listener; Binance Spot is not banned.
    let venue = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    venue.set_nonblocking(true).unwrap();
    let rejected = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut origins = serde_json::Map::new();
    for declaration in venue_registry::declarations() {
        let mut endpoints = serde_json::Map::new();
        for market in ["spot", "futures"] {
            let banned = declaration.venue == v1::ExiVenue::Binance && market == "futures";
            let address = if banned {
                venue.local_addr().unwrap()
            } else {
                rejected.local_addr().unwrap()
            };
            endpoints.insert(format!("{market}_rest"), json!(format!("http://{address}")));
            for kind in ["public", "business", "private"] {
                endpoints.insert(
                    format!("{market}_{kind}_ws"),
                    json!(format!("ws://{address}/{kind}")),
                );
            }
        }
        origins.insert(
            exi_contract::venue_label(declaration.venue).to_ascii_uppercase(),
            json!(endpoints),
        );
    }
    let origin_file = root.0.join("origin.json");
    std::fs::write(&origin_file, serde_json::to_vec(&origins).unwrap()).unwrap();
    for _ in 0..2 {
        // EXI binds on a port the kernel assigns and logs the bound address. A
        // port the test chose and released could be taken before EXI binds it.
        // EXI's default `info` filter keeps that line under any caller filter.
        let log = root.0.join("exi.log");
        let mut process = Process {
            child: Command::new(env!("CARGO_BIN_EXE_exi"))
                .arg("--controlled-origin")
                .arg(&origin_file)
                .env("EXI_SERVICE_BIND", "127.0.0.1:0")
                .env("EXI_MEASUREMENT_BIND", "127.0.0.1:0")
                .env_remove("RUST_LOG")
                .env("EXI_STATE_ROOT", &root.0)
                .env_remove("DATABASE_URL")
                .stdout(std::fs::File::create(&log).unwrap())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        };
        let channel = loop {
            assert!(
                process.child.try_wait().unwrap().is_none(),
                "EXI must stay running"
            );
            let address = std::fs::read_to_string(&log)
                .unwrap()
                .lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .find(|record| record["fields"]["message"] == "EXI gRPC service listening")
                .and_then(|record| record["fields"]["address"].as_str().map(str::to_owned));
            if let Some(address) = address {
                if let Ok(channel) =
                    tonic::transport::Endpoint::from_shared(format!("http://{address}"))
                        .unwrap()
                        .connect()
                        .await
                {
                    break channel;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        };
        let mut client = v1::catalog_service_client::CatalogServiceClient::new(channel);
        let answer = client
            .get_exchange_time(v1::GetExchangeTimeRequest {
                scope: Some(v1::CatalogScope {
                    venue: v1::ExiVenue::Binance as i32,
                    market_type: v1::MarketType::Futures as i32,
                }),
            })
            .await
            .unwrap()
            .into_inner();
        // The stored venue deferral, not a local or transport failure.
        assert!(matches!(
            answer.outcome,
            Some(v1::get_exchange_time_result::Outcome::Problem(problem))
                if problem.category == v1::ProblemCategory::RateLimit as i32
        ));
        assert!(
            matches!(venue.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        drop(process);
    }
    // Expiry is read from the stored deadline; it is not restarted from the stored wait.
    // The restart comes 300 ms after the ban on a paused clock, and the stored
    // deadline is read on a stated wall clock that moves with it.
    tokio::time::pause();
    let wall = exi_gateway::WallClock::Stated {
        epoch: Duration::from_millis(1_800_000_000_000),
        at: tokio::time::Instant::now(),
    };
    let expiring = StateDirectory(root.0.with_extension("expiring"));
    std::fs::create_dir(&expiring.0).unwrap();
    let rest = authority(wall);
    let writer = rest
        .attach_persistent_rate_cache(expiring.0.join("rest-rate-cache.json"))
        .unwrap();
    rest.record_ip_ban(
        v1::ExiVenue::Binance,
        v1::MarketType::Futures,
        Duration::from_millis(200),
        &ban_evidence(),
    )
    .unwrap();
    drop(writer);
    drop(rest);
    tokio::time::advance(Duration::from_millis(300)).await;
    let rest = authority(wall);
    let writer = rest
        .attach_persistent_rate_cache(expiring.0.join("rest-rate-cache.json"))
        .unwrap();
    drop(
        rest.acquire_public(
            "expired",
            RestWorkClass::HistoricalBackfill,
            v1::ExiVenue::Binance,
            v1::MarketType::Futures,
            1,
        )
        .unwrap(),
    );
    drop(writer);
}
