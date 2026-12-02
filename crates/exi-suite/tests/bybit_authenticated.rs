//! Bybit's rate-limit and error-code tables supply the response facts in these
//! cases. Loopback HTTP is used only to exercise the authenticated transport;
//! no request reaches Bybit.

use exi_contract::{v1, ValidateContract};
use exi_venues::venue::language::{CallScope, DispatchFailure, ExecutionCall, MutationDispatch};
use exi_venues::venue::parse_venue_decimal;
use exi_venues::venue_registry;
use exi_venues::venue_registry::bybit::{
    BybitEndpoint, BybitExecutionCodec, BybitFailureKind, BybitHttpMethod, BybitRestCall,
    BybitRestClient, BybitRestClientError, BybitScheduledRestClient, BybitScheduledRestError,
};
use exi_venues::{
    AuthenticatedTransportCallOrigin, RestAuthority, RestAuthorityError, RestWorkClass,
    SafetyReservations, SecretValue, VenueAccount, VenueConfig, VenueCredentials, VenueEndpoints,
    VenueHttpSettings,
};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use url::Url;

fn endpoints(origin: Url) -> VenueEndpoints {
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

/// The wall time, in Unix milliseconds, that a fixture's REST authority states
/// when it is built. Reset timestamps are placed against it, not the host clock.
const WALL_EPOCH_MS: u64 = 1_800_000_000_000;

struct Fixture {
    client: BybitRestClient,
    scheduled: BybitScheduledRestClient,
    authority: RestAuthority,
    account: v1::AccountIdentity,
}

fn fixture_for(origin: Url) -> Fixture {
    let credentials = VenueCredentials {
        api_key: SecretValue::new("loopback-key".to_owned()),
        api_secret: SecretValue::new("loopback-secret".to_owned()),
        api_passphrase: None,
    };
    let settings = venue_registry::venue(v1::ExiVenue::Bybit)
        .unwrap()
        .settings(&BTreeMap::new(), Some(&credentials))
        .unwrap();
    let config = VenueConfig {
        venue: v1::ExiVenue::Bybit,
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
        credentials: Some(credentials.clone()),
        account: Some(VenueAccount {
            account_uid: "suite".to_owned(),
            venue_account_id: None,
        }),
        endpoints_override: Some(endpoints(origin)),
    };
    let account = config.account_identity().unwrap();
    let authority = RestAuthority::new_with_authenticated_accounts(
        std::slice::from_ref(&config),
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        std::slice::from_ref(&account),
        SafetyReservations::default(),
        exi_venues::clock::WallClock::Stated {
            epoch: std::time::Duration::from_millis(WALL_EPOCH_MS),
            at: tokio::time::Instant::now(),
        },
    )
    .unwrap();
    let client = BybitRestClient::new(
        reqwest::Client::new(),
        config.endpoints(),
        &credentials,
        5_000,
    )
    .unwrap();
    Fixture {
        scheduled: BybitScheduledRestClient::new(client.clone(), authority.clone(), "suite"),
        client,
        authority,
        account,
    }
}

fn account_scope(
    account: &v1::AccountIdentity,
    market: v1::MarketType,
) -> v1::ExecutionAccountScope {
    v1::ExecutionAccountScope {
        account: Some(account.clone()),
        wallet: if market == v1::MarketType::Spot {
            v1::WalletKind::Spot as i32
        } else {
            v1::WalletKind::Futures as i32
        },
    }
}

fn instrument(market: v1::MarketType) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(v1::ExiVenue::Bybit, market, "BTCUSDT"),
        venue: v1::ExiVenue::Bybit as i32,
        market_type: market as i32,
        venue_symbol: "BTCUSDT".to_owned(),
    }
}

fn mutation(account: &v1::AccountIdentity, command_id: &str) -> v1::MutationIdentity {
    v1::MutationIdentity {
        command_id: command_id.to_owned(),
        namespace: Some("gamma".to_owned()),
        context: Some(Box::new(v1::ExecutionContext {
            account: Some(account.clone()),
            namespace: "gamma".to_owned(),
        })),
    }
}

fn place_request(
    account: &v1::AccountIdentity,
    market: v1::MarketType,
    command_id: &str,
) -> v1::PlaceOrderRequest {
    let request = v1::PlaceOrderRequest {
        mutation: Some(mutation(account, command_id)),
        account_scope: Some(account_scope(account, market)),
        instrument: Some(instrument(market)),
        side: v1::OrderSide::Buy as i32,
        order_type: v1::OrderType::Limit as i32,
        size: Some(v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(
                parse_venue_decimal(b"0.1").unwrap(),
            )),
        }),
        price: Some(parse_venue_decimal(b"15600").unwrap()),
        execution_constraint: Some(v1::OrderExecutionConstraint::Gtc as i32),
        position_side: v1::PositionSide::OneWay as i32,
        margin_side_effect: v1::MarginSideEffect::None as i32,
        client_order_id: format!("gam-{command_id}"),
        ..Default::default()
    };
    request.validate_contract().unwrap();
    request
}

fn cancel_request(
    account: &v1::AccountIdentity,
    market: v1::MarketType,
    command_id: &str,
) -> v1::CancelOrderRequest {
    let request = v1::CancelOrderRequest {
        mutation: Some(mutation(account, command_id)),
        order: Some(v1::OrderSelector {
            account_scope: Some(account_scope(account, market)),
            instrument: Some(instrument(market)),
            order_id: Some(v1::order_selector::OrderId::ClientOrderId(format!(
                "gam-{command_id}"
            ))),
        }),
    };
    request.validate_contract().unwrap();
    request
}

fn place_call(account: &v1::AccountIdentity, market: v1::MarketType) -> BybitRestCall {
    BybitExecutionCodec::place_order(&place_request(account, market, "deferral")).unwrap()
}

fn cancel_call(account: &v1::AccountIdentity, market: v1::MarketType) -> BybitRestCall {
    BybitExecutionCodec::cancel_order(&cancel_request(account, market, "deferral")).unwrap()
}

fn public_call() -> BybitRestCall {
    BybitRestCall::new_for_transport(
        BybitEndpoint::ServerTime,
        BybitHttpMethod::Get,
        v1::MarketType::Spot,
        Vec::new(),
        RestWorkClass::ClockCorrectness,
    )
}

async fn serve(
    status: &'static str,
    headers: Vec<(String, String)>,
    body: impl Into<String>,
) -> (Url, tokio::task::JoinHandle<Vec<u8>>) {
    let body = body.into();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            let mut chunk = [0_u8; 2_048];
            let count = stream.read(&mut chunk).await.unwrap();
            assert!(count > 0);
            request.extend_from_slice(&chunk[..count]);
            if let Some(header_end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                let header = std::str::from_utf8(&request[..header_end]).unwrap();
                let content_length = header
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                if request.len() >= header_end + 4 + content_length {
                    break;
                }
            }
        }
        let headers = headers
            .into_iter()
            .fold(String::new(), |mut headers, (name, value)| {
                write!(headers, "{name}: {value}\r\n").unwrap();
                headers
            });
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        request
    });
    (origin, server)
}

fn assert_post(request: &[u8], path: &str) {
    let request_line = std::str::from_utf8(request)
        .unwrap()
        .lines()
        .next()
        .unwrap();
    assert_eq!(request_line, format!("POST {path} HTTP/1.1"));
}

fn epoch_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

struct TemporaryDirectory(PathBuf);

impl TemporaryDirectory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "exi-suite-bybit-auth-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TemporaryDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Bybit states that code 10006 is the API limit and that
/// `X-Bapi-Limit-Reset-Timestamp` is when an exceeded limit resets.
#[tokio::test]
async fn bybit_uid_limit_defers_until_the_reset_timestamp() {
    let reset_timestamp_ms = WALL_EPOCH_MS + 120_000;
    let (origin, server) = serve(
        "200 OK",
        vec![
            (
                "X-Bapi-Limit-Reset-Timestamp".to_owned(),
                reset_timestamp_ms.to_string(),
            ),
            ("Retry-After".to_owned(), "17".to_owned()),
        ],
        r#"{"retCode":10006,"retMsg":"Too many visits!"}"#,
    )
    .await;
    let fixture = fixture_for(origin);
    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &place_call(&fixture.account, v1::MarketType::Spot),
        )
        .await
        .unwrap_err();
    assert_post(&server.await.unwrap(), "/v5/order/create");
    let BybitScheduledRestError::Client(BybitRestClientError::Api(context)) = failure else {
        panic!("documented rate response did not remain a Bybit API refusal")
    };
    assert_eq!(context.failure.kind, BybitFailureKind::RateLimited);
    assert!(matches!(context.rate_limit.retry_after_s, Some(119..=120)));

    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &cancel_call(&fixture.account, v1::MarketType::Futures),
        )
        .await
        .unwrap_err();
    let BybitScheduledRestError::Authority(RestAuthorityError::VenueDeferred { deferral }) =
        failure
    else {
        panic!("the next signed request was not deferred")
    };
    assert!(
        deferral
            .expires_at_epoch_ms
            .abs_diff(reset_timestamp_ms as i64)
            <= 1_000
    );
    assert!(deferral.venue_evidence.contains("retCode 10006"));
}

#[tokio::test]
async fn bybit_uid_limit_uses_retry_after_when_the_reset_has_expired() {
    let (origin, server) = serve(
        "200 OK",
        vec![
            (
                "X-Bapi-Limit-Reset-Timestamp".to_owned(),
                (WALL_EPOCH_MS - 1_000).to_string(),
            ),
            ("Retry-After".to_owned(), "37".to_owned()),
        ],
        r#"{"retCode":10006,"retMsg":"Too many visits!"}"#,
    )
    .await;
    let fixture = fixture_for(origin);
    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &place_call(&fixture.account, v1::MarketType::Spot),
        )
        .await
        .unwrap_err();
    assert_post(&server.await.unwrap(), "/v5/order/create");
    let BybitScheduledRestError::Client(BybitRestClientError::Api(context)) = failure else {
        panic!("documented rate response did not remain a Bybit API refusal")
    };
    assert_eq!(context.failure.kind, BybitFailureKind::RateLimited);
    assert_eq!(context.rate_limit.retry_after_s, Some(37));

    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &cancel_call(&fixture.account, v1::MarketType::Futures),
        )
        .await
        .unwrap_err();
    let BybitScheduledRestError::Authority(RestAuthorityError::VenueDeferred { deferral }) =
        failure
    else {
        panic!("the next command on the other market reached the venue")
    };
    assert_eq!(deferral.retry_after_ms, 37_000);
    assert!(deferral.venue_evidence.contains("retCode 10006"));
}

#[tokio::test]
async fn bybit_rate_limit_without_deadline_throttles_recovery_scope() {
    let (origin, server) = serve(
        "429 Too Many Requests",
        Vec::new(),
        r#"{"retMsg":"Too many visits!"}"#,
    )
    .await;
    let fixture = fixture_for(origin);
    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &place_call(&fixture.account, v1::MarketType::Spot),
        )
        .await
        .unwrap_err();
    let BybitScheduledRestError::Client(BybitRestClientError::Api(context)) = failure else {
        panic!("429 did not remain a Bybit API refusal")
    };
    assert_eq!(context.failure.kind, BybitFailureKind::RateLimited);
    assert_eq!(context.rate_limit.retry_after_s, None);

    let recovery = BybitScheduledRestClient::for_work_origin(
        fixture.client.clone(),
        fixture.authority.clone(),
        "suite",
        AuthenticatedTransportCallOrigin::ExiRecovery,
    );
    let failure = recovery
        .request(
            &fixture.account,
            &cancel_call(&fixture.account, v1::MarketType::Spot),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        failure,
        BybitScheduledRestError::Authority(RestAuthorityError::RateLimited { retry_after })
            if retry_after > std::time::Duration::ZERO
    ));
    assert_post(&server.await.unwrap(), "/v5/order/create");
}

/// Bybit states: `403, access too frequent` callers "wait for at least 10
/// minutes" and the ban is then lifted automatically.
#[tokio::test]
async fn bybit_ip_ban_defers_public_and_signed_calls_and_survives_restart() {
    let (origin, server) = serve(
        "403 Forbidden",
        Vec::new(),
        r#"{"retMsg":"access too frequent"}"#,
    )
    .await;
    let fixture = fixture_for(origin.clone());
    let directory = TemporaryDirectory::new();
    let writer = fixture
        .authority
        .attach_persistent_rate_cache(directory.path().join("rest-rate-cache.json"))
        .unwrap();
    let failure = fixture
        .scheduled
        .request(
            &fixture.account,
            &place_call(&fixture.account, v1::MarketType::Spot),
        )
        .await
        .unwrap_err();
    assert_post(&server.await.unwrap(), "/v5/order/create");
    let BybitScheduledRestError::Client(BybitRestClientError::Api(context)) = failure else {
        panic!("documented ban response did not remain a Bybit API refusal")
    };
    assert_eq!(context.failure.kind, BybitFailureKind::IpBan);
    assert_eq!(context.rate_limit.retry_after_s, Some(600));

    for failure in [
        fixture
            .scheduled
            .request(
                &fixture.account,
                &cancel_call(&fixture.account, v1::MarketType::Futures),
            )
            .await
            .unwrap_err(),
        fixture
            .scheduled
            .public_request(&public_call())
            .await
            .unwrap_err(),
    ] {
        let BybitScheduledRestError::Authority(RestAuthorityError::VenueDeferred { deferral }) =
            failure
        else {
            panic!("the in-memory ban did not cover both REST paths")
        };
        assert_eq!(deferral.retry_after_ms, 600_000);
        assert!(deferral.origin.is_none());
    }

    drop(fixture);
    drop(writer);
    let restarted = fixture_for(origin);
    let _restarted_writer = restarted
        .authority
        .attach_persistent_rate_cache(directory.path().join("rest-rate-cache.json"))
        .unwrap();
    for failure in [
        restarted
            .scheduled
            .request(
                &restarted.account,
                &cancel_call(&restarted.account, v1::MarketType::Futures),
            )
            .await
            .unwrap_err(),
        restarted
            .scheduled
            .public_request(&public_call())
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(
            failure,
            BybitScheduledRestError::Authority(RestAuthorityError::VenueDeferred { .. })
        ));
    }
}

/// Bybit's error table states:
/// - `170213 | Order does not exist.`
/// - `170141 | Duplicate clientOrderId`
/// - `110072 | OrderLinkedID is duplicate`
#[tokio::test]
async fn bybit_documented_order_identity_codes_run_place_and_cancel_paths() {
    enum Command {
        Place(v1::MarketType),
        Cancel(v1::MarketType),
    }

    for (code, message, command, path) in [
        (
            170_141,
            "Duplicate clientOrderId",
            Command::Place(v1::MarketType::Spot),
            "/v5/order/create",
        ),
        (
            110_072,
            "OrderLinkedID is duplicate",
            Command::Place(v1::MarketType::Futures),
            "/v5/order/create",
        ),
        (
            170_213,
            "Order does not exist.",
            Command::Cancel(v1::MarketType::Spot),
            "/v5/order/cancel",
        ),
    ] {
        let (origin, server) = serve(
            "200 OK",
            Vec::new(),
            format!(r#"{{"retCode":{code},"retMsg":"{message}"}}"#),
        )
        .await;
        let fixture = fixture_for(origin);
        let command_id = format!("code-{code}");
        let (call, mutation_kind) = match command {
            Command::Place(market) => (
                ExecutionCall::PlaceOrder(place_request(&fixture.account, market, &command_id)),
                MutationDispatch::RiskIncreasing,
            ),
            Command::Cancel(market) => (
                ExecutionCall::CancelOrder(cancel_request(&fixture.account, market, &command_id)),
                MutationDispatch::RiskReducing,
            ),
        };
        let mut fill_history = None;
        let failure = match venue_registry::bybit::dispatch::execute_bybit(
            &fixture.client,
            &fixture.authority,
            CallScope::new("suite", None),
            &fixture.account,
            &call,
            Some(mutation_kind),
            &mut fill_history,
            &exi_venues::namespaces::Namespaces::default(),
        )
        .await
        {
            Err(failure) => failure,
            Ok(_) => panic!("code {code} became a successful command"),
        };
        assert_post(&server.await.unwrap(), path);
        if code == 170_213 {
            let DispatchFailure::Operation(failure) = failure else {
                panic!("code {code} did not become a not-found command answer")
            };
            assert!(matches!(
                failure.failure,
                Some(v1::operation_failure::Failure::NotFound(_))
            ));
        } else {
            let DispatchFailure::Ambiguous(problem) = failure else {
                panic!("code {code} did not preserve ambiguous mutation acceptance")
            };
            assert_eq!(
                problem.retry_disposition,
                v1::RetryDisposition::Retryable as i32
            );
            assert!(problem.detail.contains(&code.to_string()));
        }
    }
}
