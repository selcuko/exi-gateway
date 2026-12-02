//! Account shares from Kraken's `long-short-info` analytics.
//! https://docs.kraken.com/api/docs/futures-api/charts/market-analytics
//! https://support.kraken.com/articles/analytics-widgets-on-kraken-pro

use exi_contract::{v1, validate_public_feed_parameters};
use serde::Deserialize;

use crate::venue::catalog::CatalogLookup;
use crate::venue::supplement_seam::{SupplementError, SupplementRequest, SupplementVenue};
use crate::venue::{
    build_source_event, decimal_text, divide_venue_decimals_rounded, interval_parameters,
    source_timestamp, RawVenueFrame, VenueDecodeError,
};
use crate::{UnsequencedMarketEvent, VenueEndpoints};

impl SupplementVenue for super::Adapter {
    fn plan(
        &self,
        endpoints: &VenueEndpoints,
        feed: v1::FeedKey,
        connection_epoch: u64,
        now_ms: i64,
    ) -> Result<SupplementRequest, SupplementError> {
        let admission =
            validate_public_feed_parameters(&feed).map_err(|_| SupplementError::UnsupportedFeed)?;
        if admission.venue() != v1::ExiVenue::Kraken
            || admission.market_type() != v1::MarketType::Futures
            || admission.family() != v1::EventFamily::LongShortRatio
        {
            return Err(SupplementError::UnsupportedFeed);
        }
        let interval_s = match admission.transport_parameters().interval_token() {
            Some("1m") => 60,
            Some("5m") => 300,
            Some("15m") => 900,
            Some("30m") => 1_800,
            Some("1h") => 3_600,
            Some("4h") => 14_400,
            Some("12h") => 43_200,
            Some("1d") => 86_400,
            Some("1w") => 604_800,
            _ => return Err(SupplementError::UnsupportedFeed),
        };
        let native =
            match super::catalog::catalog_lookup(admission.market_type(), admission.venue_symbol())
                .map_err(SupplementError::catalog)?
            {
                CatalogLookup::Present(native) => native,
                CatalogLookup::NotLoaded => {
                    return Err(SupplementError::CatalogNotLoaded {
                        venue: "Kraken",
                        market: admission.market_type().as_str_name(),
                    });
                }
                CatalogLookup::Missing => {
                    return Err(SupplementError::InstrumentUnavailable {
                        venue: "Kraken",
                        title: "Kraken instrument metadata is unavailable",
                        symbol: admission.venue_symbol().to_owned(),
                    });
                }
            };
        let now_s = now_ms.div_euclid(1_000);
        let mut url = endpoints.futures_rest.clone();
        url.set_path(&format!(
            "/api/charts/v1/analytics/{}/long-short-info",
            native.native_symbol
        ));
        url.query_pairs_mut()
            .clear()
            .append_pair("since", &(now_s - interval_s).to_string())
            .append_pair("interval", &interval_s.to_string())
            .append_pair("to", &now_s.to_string());
        Ok(SupplementRequest {
            venue: v1::ExiVenue::Kraken,
            market_type: v1::MarketType::Futures,
            url,
            feed_keys: vec![feed],
            connection_epoch,
            weight: 1,
            companion: None,
        })
    }

    fn depth_snapshot_feed(
        &self,
        _delta_feed: &v1::FeedKey,
    ) -> Result<v1::FeedKey, SupplementError> {
        Err(SupplementError::UnsupportedFeed)
    }

    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        _companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError> {
        let response: Response = serde_json::from_slice(frame.payload())
            .map_err(|_| VenueDecodeError::MalformedFrame("invalid Kraken account analytics"))?;
        if !response.errors.is_empty() {
            return Err(VenueDecodeError::MalformedFrame("Kraken analytics failed").into());
        }
        let result = response.result;
        if result.timestamp.len() != result.data.long_percent.len()
            || result.timestamp.len() != result.data.short_percent.len()
        {
            return Err(VenueDecodeError::MalformedFrame("Kraken analytics columns differ").into());
        }
        let instrument = feed.instrument.as_ref().expect("admitted feed instrument");
        let interval = feed
            .parameters
            .as_ref()
            .expect("admitted feed parameters")
            .interval
            .as_deref()
            .expect("admitted metric interval");
        result
            .timestamp
            .into_iter()
            .zip(result.data.long_percent)
            .zip(result.data.short_percent)
            .map(|((time_s, long), short)| {
                let long = percentage(&long)?;
                let short = percentage(&short)?;
                // Kraken's `ratio` is a rounded long share in live responses.
                // EXI's ratio is long / short, derived from the stated shares.
                let ratio = divide_venue_decimals_rounded(&long, &short).map_err(|error| {
                    VenueDecodeError::InvalidDecimal {
                        field: "longPercent/shortPercent",
                        message: error.to_string(),
                    }
                })?;
                let time_ms = time_s
                    .checked_mul(1_000)
                    .ok_or(VenueDecodeError::MalformedFrame(
                        "invalid Kraken analytics timestamp",
                    ))?;
                build_source_event(
                    &frame,
                    instrument.venue_symbol.clone(),
                    v1::EventFamily::LongShortRatio,
                    interval_parameters(interval),
                    v1::SourceKind::RestPoll,
                    None,
                    v1::normalized_event_payload::Payload::LongShortRatio(
                        v1::LongShortRatioPayload {
                            ratio: Some(ratio),
                            long_account_percentage: Some(long),
                            short_account_percentage: Some(short),
                            ratio_origin: Some(v1::ValueOrigin::Derived as i32),
                            shares_origin: None,
                        },
                    ),
                    &[source_timestamp(time_ms, v1::TimestampKind::SourceEvent)],
                    None,
                )
                .map_err(Into::into)
            })
            .collect()
    }
}

#[derive(Deserialize)]
struct Response {
    result: AccountAnalytics,
    errors: Vec<serde_json::Value>,
}

#[derive(Deserialize)]
struct AccountAnalytics {
    timestamp: Vec<i64>,
    data: AccountShares,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AccountShares {
    long_percent: Vec<String>,
    short_percent: Vec<String>,
}

fn percentage(value: &str) -> Result<v1::ExactDecimal, VenueDecodeError> {
    divide_venue_decimals_rounded(
        &decimal_text(value, "account percentage")?,
        &decimal_text("100", "percentage divisor")?,
    )
    .map_err(|error| VenueDecodeError::InvalidDecimal {
        field: "account percentage",
        message: error.to_string(),
    })
}
