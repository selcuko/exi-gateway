//! Request planning and decoding for a venue's public REST supplements.

use exi_contract::{v1, ContractValidationError};
use thiserror::Error;
use url::Url;

use super::{RawVenueFrame, VenueDecodeError};
use crate::{UnsequencedMarketEvent, VenueEndpoints};

pub struct SupplementRequest {
    pub venue: v1::ExiVenue,
    pub market_type: v1::MarketType,
    pub url: Url,
    pub feed_keys: Vec<v1::FeedKey>,
    pub connection_epoch: u64,
    pub weight: u32,
    /// A second read the decode needs, made right after `url` at the same
    /// weight. The poller plans it again once `url` has answered, so a time
    /// window in it ends at EXI's clock after that answer. Its body reaches
    /// `decode` as `companion`.
    pub companion: Option<Url>,
}

#[derive(Debug, Error)]
pub enum SupplementError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error("feed is not an EXI public REST supplement")]
    UnsupportedFeed,
    #[error("{venue} catalog for {market} is still loading")]
    CatalogNotLoaded {
        venue: &'static str,
        market: &'static str,
    },
    #[error("{venue} catalog has no current instrument metadata for {symbol}")]
    InstrumentUnavailable {
        venue: &'static str,
        title: &'static str,
        symbol: String,
    },
    #[error(transparent)]
    Catalog(Box<dyn std::error::Error + Send + Sync>),
    #[error(transparent)]
    Decode(#[from] VenueDecodeError),
}

impl SupplementError {
    pub fn catalog(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Catalog(Box::new(error))
    }
}

pub trait SupplementVenue: Send + Sync {
    /// The read for `feed`. `now_ms` is the poller's wall time in Unix
    /// milliseconds; a plan whose time window ends now ends it there.
    fn plan(
        &self,
        endpoints: &VenueEndpoints,
        feed: v1::FeedKey,
        connection_epoch: u64,
        now_ms: i64,
    ) -> Result<SupplementRequest, SupplementError>;
    fn depth_snapshot_feed(&self, delta_feed: &v1::FeedKey)
        -> Result<v1::FeedKey, SupplementError>;
    fn decode(
        &self,
        frame: RawVenueFrame<'_>,
        companion: Option<&[u8]>,
        feed: &v1::FeedKey,
    ) -> Result<Vec<UnsequencedMarketEvent>, SupplementError>;
}
