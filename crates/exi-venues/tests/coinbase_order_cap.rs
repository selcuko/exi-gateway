//! Coinbase futures execution constraints carry the lowest documented
//! per-instrument open-order cap.
//!
//! Governing rules: `docs/venues/coinbase.md` and
//! <https://support.deribit.com/hc/en-us/articles/31424960796061-Account-order-and-size-limits-default>.
//! The synthetic global catalog is a deterministic fixture; nothing contacts a venue.

use exi_contract::{format_instrument_id, v1};
use exi_venues::clock::WallClock;
use exi_venues::venue::language::CallScope;
use exi_venues::venue_registry::coinbase;
use exi_venues::{
    RestAuthority, SafetyReservations, SecretValue, VenueAccount, VenueConfig, VenueCredentials,
    VenueDefinition, VenueHttpSettings,
};
use p256::pkcs8::{EncodePrivateKey, LineEnding};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;

fn receive_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn credentials() -> VenueCredentials {
    let pem = p256::SecretKey::from_slice(&[7; 32])
        .expect("a valid test scalar")
        .to_pkcs8_pem(LineEnding::LF)
        .expect("the test key encodes")
        .to_string();
    VenueCredentials {
        api_key: SecretValue::new("organizations/test/apiKeys/test".to_owned()),
        api_secret: SecretValue::new(pem),
        api_passphrase: None,
    }
}

fn serve_once(body: Vec<u8>) -> (url::Url, std::thread::JoinHandle<()>) {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener must bind");
    let address = listener
        .local_addr()
        .expect("loopback listener must have address");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("loopback request must arrive");
        let mut reader = BufReader::new(
            stream
                .try_clone()
                .expect("loopback request stream must clone"),
        );
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .expect("loopback request headers must read");
            if line == "\r\n" {
                break;
            }
        }
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("loopback response headers must write");
        stream
            .write_all(&body)
            .expect("loopback response body must write");
    });
    (
        url::Url::parse(&format!("http://{address}")).expect("loopback venue origin must parse"),
        server,
    )
}

#[tokio::test(flavor = "current_thread")]
async fn coinbase_execution_constraints_carry_the_documented_caps() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora/coinbase/deterministic/global_catalog_sample.json");
    let body = std::fs::read(&path).expect("the synthetic Coinbase global catalog is readable");
    coinbase::catalog::decode_catalog(v1::MarketType::Futures, &[&body], receive_at())
        .expect("the synthetic Coinbase global catalog decodes");
    let spot_row = r#"{"product_id":"BTC-USDT","product_type":"SPOT","base_currency_id":"BTC","quote_currency_id":"USDT","status":"online","price_increment":"0.01","base_increment":"0.00000001","base_min_size":"0.00000001","quote_min_size":"1","base_max_size":"100000"}"#;
    let spot_catalog = format!(r#"{{"products":[{spot_row}]}}"#);
    coinbase::catalog::decode_catalog(
        v1::MarketType::Spot,
        &[spot_catalog.as_bytes()],
        receive_at(),
    )
    .expect("the synthetic Coinbase spot catalog decodes");
    let (origin, server) = serve_once(spot_row.as_bytes().to_vec());

    let adapter = exi_venues::venue_registry::venue(v1::ExiVenue::Coinbase)
        .expect("Coinbase is a registered venue");
    let credentials = credentials();
    let settings = adapter
        .settings(&BTreeMap::new(), Some(&credentials))
        .expect("Coinbase test settings build");
    let mut endpoints = VenueDefinition::for_venue(v1::ExiVenue::Coinbase).production_endpoints();
    endpoints.spot_rest = origin;
    let config = VenueConfig {
        venue: v1::ExiVenue::Coinbase,
        http: VenueHttpSettings {
            spot_receive_window_ms: 5_000,
            futures_receive_window_ms: 5_000,
            timeout_ms: 5_000,
            pool_max_idle_per_host: 1,
            pool_idle_timeout_ms: 1_000,
            connect_timeout_ms: 1_000,
            tcp_keepalive_ms: 1_000,
        },
        settings,
        credentials: Some(credentials),
        account: Some(VenueAccount {
            account_uid: "account-a".to_owned(),
            venue_account_id: None,
        }),
        endpoints_override: Some(endpoints),
    };
    let authority = RestAuthority::new(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        SafetyReservations::default(),
        WallClock::System,
    )
    .expect("the loopback REST authority builds");
    let execution = adapter
        .execution(
            &config,
            reqwest::Client::new(),
            authority,
            exi_venues::namespaces::Namespaces::default(),
        )
        .expect("the Coinbase execution surface builds");
    let instrument = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Coinbase,
            v1::MarketType::Futures,
            "BTCUSDCPERP",
        ),
        venue: v1::ExiVenue::Coinbase as i32,
        market_type: v1::MarketType::Futures as i32,
        venue_symbol: "BTCUSDCPERP".to_owned(),
    };

    let constraints = execution
        .execution_constraints(CallScope::new("venue-tests", None), &instrument)
        .await
        .expect("Coinbase futures execution constraints read");
    assert_eq!(constraints.venue_symbol_live_order_cap, Some(100));

    let spot_instrument = v1::InstrumentIdentity {
        instrument_id: format_instrument_id(
            v1::ExiVenue::Coinbase,
            v1::MarketType::Spot,
            "BTCUSDT",
        ),
        venue: v1::ExiVenue::Coinbase as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: "BTCUSDT".to_owned(),
    };
    let spot_constraints = execution
        .execution_constraints(CallScope::new("venue-tests", None), &spot_instrument)
        .await
        .expect("Coinbase spot execution constraints read");
    assert_eq!(spot_constraints.venue_symbol_live_order_cap, Some(500));
    server
        .join()
        .expect("the loopback spot product request must finish");
}
