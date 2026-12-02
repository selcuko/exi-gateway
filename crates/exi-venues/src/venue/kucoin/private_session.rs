//! KuCoin's spot private-stream lifecycle: the topics it subscribes, the
//! session configuration each worker generation connects with, and the
//! server-time check that precedes every private bullet token.

use super::{
    KucoinExecutionCodec, KucoinRestClient, KucoinSessionConfig, KucoinSessionError, KucoinWsRoute,
    KucoinWsTopic,
};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::v1;

pub const KUCOIN_SPOT_PRIVATE_TOPICS: [&str; 4] = [
    "/spotMarket/tradeOrdersV2",
    "/account/balance",
    "/margin/position",
    "/spotMarket/advancedOrders",
];

const PRIVATE_RECONNECT_FLOOR_MS: u64 = 1_000;

/// The spot private session one worker generation runs, first connection
/// epoch included.
pub fn spot_private_session(
    rest_client: KucoinRestClient,
    rest_authority: RestAuthority,
    client_id: String,
    first_connection_epoch: u64,
) -> Result<KucoinSessionConfig, KucoinSessionError> {
    let route = KucoinWsRoute::Spot;
    let topics = KUCOIN_SPOT_PRIVATE_TOPICS
        .iter()
        .map(|topic| KucoinWsTopic {
            route,
            topic: (*topic).to_owned(),
        })
        .collect();
    let mut config = KucoinSessionConfig::new(
        rest_client,
        rest_authority,
        client_id,
        route,
        topics,
        PRIVATE_RECONNECT_FLOOR_MS,
        first_connection_epoch,
    )?;
    config.private_channel = true;
    Ok(config)
}

/// Reads KuCoin's server time before a private bullet token is requested.
pub(super) async fn check_server_time(
    config: &KucoinSessionConfig,
) -> Result<(), KucoinSessionError> {
    let clock = KucoinExecutionCodec::server_time(config.route.market_type());
    // Session bootstrap is EXI's own maintenance work: EXI's own public
    // estimate paces it, and a venue-issued deferral defers it.
    let permit = config
        .rest_authority
        .acquire_recovery_public(
            &config.client_id,
            RestWorkClass::ClockCorrectness,
            v1::ExiVenue::Kucoin,
            config.route.market_type(),
            clock.rate_weight(),
        )
        .map_err(|_| KucoinSessionError::TokenRequest)?;
    let response = config.rest_client.request(&clock).await;
    drop(permit);
    response.map_err(|_| KucoinSessionError::TokenRequest)?;
    Ok(())
}
