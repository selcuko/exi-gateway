use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::RawVenueFrame;
use crate::{UnsequencedMarketEvent, VenueEndpoints};
use exi_contract::{v1, validate_public_feed_parameters, DepthAcquisition, ValidateContract};

impl SupplementVenue for super::Adapter {
    fn plan(
        &self,
        endpoints: &VenueEndpoints,
        feed: v1::FeedKey,
        connection_epoch: u64,
        _now_ms: i64,
    ) -> Result<SupplementRequest, SupplementError> {
        if feed.instrument.as_ref().is_some_and(|i| {
            i.market_type == v1::MarketType::Futures as i32
                && super::history::coin_symbol(&i.venue_symbol)
        }) {
            return Err(SupplementError::UnsupportedFeed);
        }
        if feed.family == v1::EventFamily::DepthSnapshot as i32 {
            return plan_depth(endpoints, feed, connection_epoch);
        }
        let feed_key = &feed;
        let admission = validate_public_feed_parameters(feed_key)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if !admission.support().rest_supplement {
            return Err(SupplementError::UnsupportedFeed);
        }
        let venue = admission.venue();
        let family = admission.family();

        let interval_token = admission.transport_parameters().interval_token();
        let (path, query) = match (venue, family) {
            (v1::ExiVenue::Binance, v1::EventFamily::OpenInterest) => (
                "/fapi/v1/openInterest",
                vec![("symbol", admission.venue_symbol().to_owned())],
            ),
            (v1::ExiVenue::Binance, v1::EventFamily::TakerVolume) => metric_query(
                "/futures/data/takerlongshortRatio",
                admission.venue_symbol(),
                interval_token.expect("admitted Binance metric has an interval token"),
                "1",
            ),
            (v1::ExiVenue::Binance, v1::EventFamily::LongShortRatio) => metric_query(
                "/futures/data/globalLongShortAccountRatio",
                admission.venue_symbol(),
                interval_token.expect("admitted Binance metric has an interval token"),
                "1",
            ),
            (v1::ExiVenue::Binance, v1::EventFamily::TopTraderRatio) => metric_query(
                "/futures/data/topLongShortAccountRatio",
                admission.venue_symbol(),
                interval_token.expect("admitted Binance metric has an interval token"),
                "1",
            ),
            // Binance states that a history row's timestamp is the end of its
            // period and that an omitted window returns the most recent data,
            // so the newest row is a closed bucket. Asking for a second row
            // republishes the bucket the previous read already returned.
            // https://developers.binance.com/legacy-docs/derivatives/usds-margined-futures/market-data/rest-api/Open-Interest-Statistics
            (v1::ExiVenue::Binance, v1::EventFamily::OiHistory) => metric_query(
                "/futures/data/openInterestHist",
                admission.venue_symbol(),
                interval_token.expect("admitted Binance metric has an interval token"),
                "1",
            ),
            _ => return Err(SupplementError::UnsupportedFeed),
        };
        let mut url = endpoints.futures_rest.clone();
        url.set_path(path);
        url.query_pairs_mut().clear().extend_pairs(query);
        Ok(SupplementRequest {
            venue,
            market_type: v1::MarketType::Futures,
            url,
            feed_keys: vec![feed_key.clone()],
            connection_epoch,
            weight: 1,
            companion: None,
        })
    }
    fn depth_snapshot_feed(
        &self,
        delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        delta_feed.validate_contract()?;
        let admission = validate_public_feed_parameters(delta_feed)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if admission.venue() != v1::ExiVenue::Binance
            || admission.family() != v1::EventFamily::DepthDelta
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let mut snapshot_feed = delta_feed.clone();
        snapshot_feed.family = v1::EventFamily::DepthSnapshot as i32;
        let seed = validate_public_feed_parameters(&snapshot_feed)
            .map_err(|_| SupplementError::UnsupportedFeed)?;
        if seed.transport_parameters().depth_acquisition() != Some(DepthAcquisition::RestSeed) {
            return Err(SupplementError::UnsupportedFeed);
        }
        Ok(snapshot_feed)
    }
    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        _companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let instrument = feed
            .instrument
            .as_ref()
            .expect("validated feed key always has an instrument");
        let family = v1::EventFamily::try_from(feed.family)
            .expect("validated feed key always has a known family");
        let parameters = feed
            .parameters
            .as_ref()
            .expect("validated feed key always has parameters");
        super::BinanceSupplementDecoder
            .decode(
                frame,
                super::BinanceRestSupplement {
                    family,
                    venue_symbol: &instrument.venue_symbol,
                    interval: parameters.interval.as_deref(),
                    depth_levels: parameters.depth_levels,
                },
            )
            .map_err(Into::into)
    }
}

fn plan_depth(
    endpoints: &VenueEndpoints,
    snapshot_feed: v1::FeedKey,
    connection_epoch: u64,
) -> Result<SupplementRequest, SupplementError> {
    let instrument = snapshot_feed
        .instrument
        .as_ref()
        .expect("validated depth seed always has an instrument");
    let market_type = v1::MarketType::try_from(instrument.market_type)
        .expect("validated depth seed always has a known market type");

    let mut url = match market_type {
        v1::MarketType::Spot => endpoints.spot_rest.clone(),
        v1::MarketType::Futures => endpoints.futures_rest.clone(),
        v1::MarketType::Unspecified => return Err(SupplementError::UnsupportedFeed),
    };
    url.set_path(match market_type {
        v1::MarketType::Spot => "/api/v3/depth",
        v1::MarketType::Futures => "/fapi/v1/depth",
        v1::MarketType::Unspecified => unreachable!(),
    });
    let depth_limit = snapshot_feed
        .parameters
        .as_ref()
        .expect("validated depth seed always has parameters")
        .depth_levels
        .expect("admitted depth seed always declares levels");
    url.query_pairs_mut().clear().extend_pairs([
        ("symbol", instrument.venue_symbol.as_str()),
        ("limit", depth_limit.to_string().as_str()),
    ]);
    // Binance charges a depth book by how deep it is read: spot `/api/v3/depth`
    // costs 50 request weight at `limit=1000` and 250 at `limit=5000` against a
    // 6000/minute IP budget, and futures `/fapi/v1/depth` costs 20 at
    // `limit=1000` against 2400/minute. That budget is shared with the
    // execution path, so the charge is declared as the venue counts it.
    let weight = match (market_type, depth_limit) {
        (v1::MarketType::Spot, 1_000) => 50,
        (v1::MarketType::Spot, 5_000) => 250,
        (v1::MarketType::Futures, 1_000) => 20,
        _ => return Err(SupplementError::UnsupportedFeed),
    };
    Ok(SupplementRequest {
        venue: v1::ExiVenue::Binance,
        market_type,
        url,
        feed_keys: vec![snapshot_feed],
        connection_epoch,
        weight,
        companion: None,
    })
}
fn metric_query<'a>(
    path: &'a str,
    venue_symbol: &str,
    interval_token: &str,
    limit: &str,
) -> (&'a str, Vec<(&'static str, String)>) {
    (
        path,
        vec![
            ("symbol", venue_symbol.to_owned()),
            ("period", interval_token.to_owned()),
            ("limit", limit.to_owned()),
        ],
    )
}
