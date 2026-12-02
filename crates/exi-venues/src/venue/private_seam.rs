//! The private connector and decoder each venue supplies to the account worker.

use exi_contract::v1;
use thiserror::Error;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

use super::private_runner::{PrivateSource, PrivateSourceEvent};
use crate::PrivateFrameOutcome;

#[derive(Debug, Error)]
pub enum PrivateConnectorError {
    #[error("private connector credentials are missing for {0}")]
    MissingCredentials(&'static str),
    #[error("private connector construction failed: {0}")]
    Build(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl PrivateConnectorError {
    pub fn new(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Build(Box::new(error))
    }
}

#[derive(Debug, Error)]
pub enum PrivateDecodeError {
    #[error("private frame source is outside this connector")]
    WrongSource,
    #[error("private frame decoding failed: {0}")]
    Frame(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl PrivateDecodeError {
    pub fn frame(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Frame(Box::new(error))
    }
}

pub trait PrivateDecoder: Send {
    /// Native frame kind and its markets, before value decoding can refuse it.
    /// Kinds are closed venue labels, never untrusted text from the payload.
    fn input_cell(
        &self,
        source: PrivateSource,
        payload: &[u8],
    ) -> (Vec<v1::MarketType>, &'static str);

    fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        source: PrivateSource,
        payload: &[u8],
        authoritative_fill: Option<&v1::FillRecord>,
    ) -> Result<PrivateFrameOutcome, PrivateDecodeError>;

    fn reset_connection(&mut self, source: PrivateSource);
}

pub trait PrivateConnector: Send + Sync {
    /// Additional kinds admitted by one source for the requested ownership scope.
    fn additional_event_kinds(
        &self,
        _source: PrivateSource,
        _namespace: Option<&str>,
    ) -> &'static [v1::AdditionalPrivateEventKind] {
        &[]
    }

    fn sources(&self) -> &'static [PrivateSource];

    fn decoder(&self, account: &v1::AccountIdentity) -> Box<dyn PrivateDecoder>;

    fn spawn(
        &self,
        sources: &[PrivateSource],
        account: v1::AccountIdentity,
        client_id: String,
        events: mpsc::Sender<PrivateSourceEvent>,
        shutdown: watch::Receiver<bool>,
    ) -> JoinSet<()>;
}
