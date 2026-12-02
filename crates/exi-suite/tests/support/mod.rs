//! What the suite's test binaries share: exact decimals, a loopback HTTP venue,
//! and a venue execution built from dummy credentials against a loopback origin.
//! Nothing here reaches a venue.

use exi_contract::v1;
use exi_venues::clock::WallClock;
use exi_venues::namespaces::{Namespaces, Registrations};
use exi_venues::venue_registry;
use exi_venues::{
    RestAuthority, SafetyReservations, VenueAccount, VenueConfig, VenueCredentials, VenueEndpoints,
    VenueHttpSettings,
};
use std::collections::BTreeMap;
use std::net::IpAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

pub fn decimal_text(value: &v1::ExactDecimal) -> String {
    exi_venues::venue::format_venue_decimal(value)
        .expect("captured venue decimal has an exact wire representation")
}

pub fn exact_decimal(value: &str) -> v1::ExactDecimal {
    exi_venues::venue::parse_venue_decimal(value.as_bytes())
        .unwrap_or_else(|error| panic!("test decimal {value} is invalid: {error}"))
}

pub fn endpoints(origin: Url) -> VenueEndpoints {
    VenueEndpoints {
        spot_rest: origin.clone(),
        futures_rest: origin.clone(),
        spot_public_ws: origin.clone(),
        futures_public_ws: origin.clone(),
        spot_business_ws: origin.clone(),
        futures_business_ws: origin.clone(),
        spot_private_ws: origin.clone(),
        futures_private_ws: origin,
    }
}

pub async fn serve_http_once(
    response_body: impl Into<String>,
) -> (Url, tokio::task::JoinHandle<Vec<u8>>) {
    serve_http_once_with_status(200, "OK", response_body).await
}

pub async fn serve_http_once_with_status(
    status: u16,
    reason: &'static str,
    response_body: impl Into<String>,
) -> (Url, tokio::task::JoinHandle<Vec<u8>>) {
    let response_body = response_body.into();
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds for offline signer test");
    let address = listener
        .local_addr()
        .expect("loopback listener has an address");
    let origin = Url::parse(&format!("http://{address}")).expect("loopback URL parses");
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener
            .accept()
            .await
            .expect("venue client connects to loopback");
        let mut request = Vec::new();
        loop {
            let mut chunk = [0_u8; 2048];
            let count = stream
                .read(&mut chunk)
                .await
                .expect("loopback request read succeeds");
            assert!(count > 0, "venue client closes before sending its request");
            request.extend_from_slice(&chunk[..count]);
            if let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                let header =
                    std::str::from_utf8(&request[..header_end]).expect("HTTP headers are UTF-8");
                let content_length = header
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length").then(|| {
                            value
                                .trim()
                                .parse::<usize>()
                                .expect("Content-Length is numeric")
                        })
                    })
                    .unwrap_or(0);
                if request.len() >= header_end + 4 + content_length {
                    break;
                }
            }
        }
        let response = format!(
            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            response_body.len(), response_body,
        );
        stream
            .write_all(response.as_bytes())
            .await
            .expect("loopback response write succeeds");
        request
    });
    (origin, task)
}

pub async fn serve_http_sequence(
    response_bodies: Vec<impl AsRef<str> + Send + 'static>,
) -> (Url, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds for offline response-decoder test");
    let address = listener
        .local_addr()
        .expect("loopback listener has an address");
    let origin = Url::parse(&format!("http://{address}")).expect("loopback URL parses");
    let task = tokio::spawn(async move {
        let mut requests = Vec::with_capacity(response_bodies.len());
        for response_body in response_bodies {
            let response_body = response_body.as_ref();
            let (mut stream, _) = listener
                .accept()
                .await
                .expect("venue client connects to loopback");
            let mut request = Vec::new();
            loop {
                let mut chunk = [0_u8; 2048];
                let count = stream
                    .read(&mut chunk)
                    .await
                    .expect("loopback request read succeeds");
                assert!(count > 0, "venue client closes before sending its request");
                request.extend_from_slice(&chunk[..count]);
                if let Some(header_end) =
                    request.windows(4).position(|window| window == b"\r\n\r\n")
                {
                    let header = std::str::from_utf8(&request[..header_end])
                        .expect("HTTP headers are UTF-8");
                    let content_length = header
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length").then(|| {
                                value
                                    .trim()
                                    .parse::<usize>()
                                    .expect("Content-Length is numeric")
                            })
                        })
                        .unwrap_or(0);
                    if request.len() >= header_end + 4 + content_length {
                        break;
                    }
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(), response_body
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("loopback response write succeeds");
            requests.push(request);
        }
        requests
    });
    (origin, task)
}

pub fn config_for(
    venue_code: v1::ExiVenue,
    account_uid: &str,
    credentials: VenueCredentials,
    origin: Url,
) -> VenueConfig {
    let adapter = venue_registry::venue(venue_code).expect("configured test venue is registered");
    // Kraken's futures API signs with its own key pair beside the spot one.
    let values = if venue_code == v1::ExiVenue::Kraken {
        BTreeMap::from([
            (
                "EXI_KRAKEN_FUTURES_API_KEY".to_owned(),
                credentials.api_key.expose_secret().to_owned(),
            ),
            (
                "EXI_KRAKEN_FUTURES_API_SECRET".to_owned(),
                credentials.api_secret.expose_secret().to_owned(),
            ),
        ])
    } else {
        BTreeMap::new()
    };
    let settings = adapter
        .settings(&values, Some(&credentials))
        .unwrap_or_else(|error| {
            panic!(
                "{} test venue settings failed: {error}",
                venue_code.as_str_name()
            )
        });
    VenueConfig {
        venue: venue_code,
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
            account_uid: account_uid.to_owned(),
            venue_account_id: None,
        }),
        endpoints_override: Some(endpoints(origin)),
    }
}

pub fn authority_for(
    config: &VenueConfig,
    account: &v1::AccountIdentity,
    wall: WallClock,
) -> RestAuthority {
    RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(config),
        IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        std::slice::from_ref(account),
        SafetyReservations::default(),
        wall,
    )
    .expect("offline venue REST authority builds without contacting an exchange")
}

/// The registrations the private and command cases attribute their client order
/// IDs by: the prefixes those IDs start with, each under the namespace the
/// case asserts.
pub fn registrations() -> Namespaces {
    let namespaces = Namespaces::default();
    namespaces.replace(
        Registrations::from_rows(
            [
                (v1::ExiVenue::Binance, "bn_a1_", "alpha"),
                (v1::ExiVenue::Binance, "bn_a2_", "alpha"),
                (v1::ExiVenue::Binance, "bn_b1_", "beta"),
                (v1::ExiVenue::Bybit, "bb_a1_", "alpha"),
                (v1::ExiVenue::Mexc, "mx_a1_", "alpha"),
                (v1::ExiVenue::Okx, "oka1", "alpha"),
                (v1::ExiVenue::Kraken, "kra3", "alpha"),
                (v1::ExiVenue::Kucoin, "kc_a1_", "alpha"),
                (v1::ExiVenue::Coinbase, "cb_a1_", "alpha"),
                (v1::ExiVenue::Gateio, "gt_a1_", "alpha"),
                (v1::ExiVenue::Binance, "gam", "gamma"),
                (v1::ExiVenue::Bybit, "gam", "gamma"),
                (v1::ExiVenue::Okx, "gam", "gamma"),
                (v1::ExiVenue::Mexc, "gam", "gamma"),
            ]
            .map(|(venue, prefix, namespace)| (venue, prefix.to_owned(), namespace.to_owned())),
        )
        .expect("no two namespaces' prefixes overlap on a venue"),
    );
    namespaces
}

pub fn execution_for(
    venue_code: v1::ExiVenue,
    config: &VenueConfig,
    account: &v1::AccountIdentity,
    wall: WallClock,
) -> Box<dyn exi_venues::venue::execution_seam::VenueExecution> {
    venue_registry::venue(venue_code)
        .expect("venue is registered")
        .execution(
            config,
            reqwest::Client::new(),
            authority_for(config, account, wall),
            registrations(),
        )
        .unwrap_or_else(|error| {
            panic!(
                "{} execution adapter failed to build from dummy credentials: {error}",
                venue_code.as_str_name()
            )
        })
}

pub struct NoRecordedOrders;

impl exi_venues::venue::execution_seam::RecordedOrderIdentities for NoRecordedOrders {
    fn client_order_ids<'a>(
        &'a self,
        _scope: &'a v1::ExecutionAccountScope,
        _instrument: &'a v1::InstrumentIdentity,
        _exchange_order_ids: &'a [String],
    ) -> exi_venues::venue::execution_seam::VenueFuture<
        'a,
        Result<BTreeMap<String, String>, v1::Problem>,
    > {
        Box::pin(async { Ok(BTreeMap::new()) })
    }
}
