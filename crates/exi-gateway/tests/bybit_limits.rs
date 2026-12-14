//! Bybit's UID rate limit and its public REST ban stay on the scope the
//! venue states: one account's endpoint, and the markets its host serves.

use exi_contract::v1;
use exi_gateway::{
    ExiConfig, RestAuthority, RestAuthorityError, RestWorkClass, SafetyReservations,
};
use std::time::Duration;

fn authority() -> RestAuthority {
    RestAuthority::new(
        &ExiConfig::public().unwrap().venues,
        "127.0.0.1".parse().unwrap(),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap()
}

fn account(uid: &str) -> v1::AccountIdentity {
    v1::AccountIdentity {
        venue: v1::ExiVenue::Bybit as i32,
        account_uid: uid.to_owned(),
    }
}

fn recovery(
    authority: &RestAuthority,
    account: &v1::AccountIdentity,
    market: v1::MarketType,
) -> Result<exi_gateway::RestPermit, RestAuthorityError> {
    authority.acquire_recovery_authenticated(
        "bybit-limits",
        RestWorkClass::Reconciliation,
        account,
        market,
        1,
    )
}

/// A Bybit rate refusal is the account's UID limit on one endpoint, so it
/// exhausts that endpoint's budget and the account's own, never the venue-wide
/// and egress-IP budgets that pace every endpoint of the origin. A consumer
/// call is still attempted whatever the estimate says.
#[test]
fn a_bybit_uid_throttle_keeps_the_origin() {
    let endpoint_wide = authority();
    let first = account("bybit-account-a");
    let second = account("bybit-account-b");
    for account in [&first, &second] {
        endpoint_wide
            .register_authenticated_account(account)
            .unwrap();
    }
    endpoint_wide
        .throttle_authenticated_endpoint(&first, v1::MarketType::Futures, Duration::from_secs(30))
        .unwrap();
    assert!(matches!(
        recovery(&endpoint_wide, &first, v1::MarketType::Futures),
        Err(RestAuthorityError::RateLimited { .. })
    ));
    drop(
        endpoint_wide
            .acquire_authenticated(
                "bybit-limits",
                RestWorkClass::CancelRiskReduction,
                &first,
                v1::MarketType::Futures,
                1,
            )
            .expect("a consumer call is attempted whatever the estimate says"),
    );
    drop(
        recovery(&endpoint_wide, &second, v1::MarketType::Spot)
            .expect("the origin's other endpoint is not paced"),
    );

    // The origin-wide throttle still paces every endpoint, which is what this
    // venue's endpoint throttle must not do.
    let origin_wide = authority();
    for account in [&first, &second] {
        origin_wide.register_authenticated_account(account).unwrap();
    }
    origin_wide
        .throttle_authenticated_scope(&first, v1::MarketType::Futures, Duration::from_secs(30))
        .unwrap();
    assert!(matches!(
        recovery(&origin_wide, &second, v1::MarketType::Spot),
        Err(RestAuthorityError::RateLimited { .. })
    ));
}

/// Bybit states an IP ban as HTTP 403 with no retry-after and lifts it after at
/// least ten minutes; spot and futures share the host, so both markets stop.
#[test]
fn a_bybit_public_403_records_its_documented_ban() {
    let authority = authority();
    let headers = reqwest::header::HeaderMap::new();
    assert_eq!(
        authority
            .record_public_rate_refusal(
                v1::ExiVenue::Bybit,
                v1::MarketType::Spot,
                reqwest::StatusCode::UNAUTHORIZED,
                &headers,
                "catalog",
            )
            .unwrap(),
        None,
        "a status that is not the venue's ban records nothing"
    );
    let wait = authority
        .record_public_rate_refusal(
            v1::ExiVenue::Bybit,
            v1::MarketType::Spot,
            reqwest::StatusCode::FORBIDDEN,
            &headers,
            "catalog",
        )
        .unwrap();
    assert_eq!(wait, Some(Duration::from_secs(10 * 60)));
    for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
        let Err(RestAuthorityError::VenueDeferred { deferral }) = authority.acquire_public(
            "bybit-limits",
            RestWorkClass::HistoricalBackfill,
            v1::ExiVenue::Bybit,
            market,
            1,
        ) else {
            panic!("the shared host's ban must defer both markets");
        };
        assert!(deferral.remaining(tokio::time::Instant::now()) > Duration::from_secs(9 * 60));
    }
    drop(
        authority
            .acquire_public(
                "other-venue",
                RestWorkClass::HistoricalBackfill,
                v1::ExiVenue::Binance,
                v1::MarketType::Spot,
                1,
            )
            .expect("another venue is unaffected"),
    );
}
