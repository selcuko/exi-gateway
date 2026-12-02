//! Shared serialization of retained public capture provenance.

use base64::{engine::general_purpose::STANDARD, Engine};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::error::Error;
use std::io::Read;
use std::path::Path;

pub const CAPTURE_SCHEMA: &str = "exi-public-capture/1";
pub const CURRENT_CAPTURE_SCHEMA: &str = "exi-public-capture/2";
pub const AGREEMENT_SCHEMA: &str = "exi-public-agreement/1";

/// Raw public REST evidence paired with one immutable WebSocket capture.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AgreementManifest {
    pub agreement_schema: String,
    pub source_revision: String,
    /// The WebSocket capture's path relative to the corpora root.
    pub ws_capture: String,
    pub ws_manifest_sha256: String,
    pub venue: String,
    pub market: String,
    pub native_symbol: String,
    pub interval: String,
    pub confirmed_opens_ms: Vec<i64>,
    pub completion: Completion,
    pub failure: Option<String>,
    pub files: BTreeMap<String, FileDigest>,
    pub responses: Vec<HistoricalResponseRecord>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalResponseRecord {
    pub index: u32,
    pub file: String,
    pub kind: String,
    pub requested_url: String,
    pub effective_url: String,
    pub status: u16,
    pub observed_at: String,
}

pub fn encode_message<M: Message>(message: &M) -> String {
    STANDARD.encode(message.encode_to_vec())
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureManifest {
    pub capture_schema: String,
    pub venue: String,
    pub market: String,
    pub source_revision: String,
    pub requested_instrument: String,
    pub requested_duration_seconds: u64,
    pub completion: Completion,
    pub stop_detail: String,
    pub start_ms: Option<i64>,
    pub end_ms: i64,
    pub elapsed_ns: Option<String>,
    pub frame_count: u32,
    pub symbols: Vec<String>,
    pub per_stream: BTreeMap<String, u64>,
    pub files: BTreeMap<String, FileDigest>,
    pub catalogs: Vec<CatalogResponse>,
    pub feeds: Vec<FeedRequest>,
    pub sessions: Vec<SessionRequest>,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Completion {
    Completed,
    Interrupted,
    Failed,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FileDigest {
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogResponse {
    pub index: u32,
    pub file: String,
    pub requested_url: String,
    pub effective_url: String,
    pub status: u16,
    pub observed_at: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeedRequest {
    pub feed_key: String,
    pub family: String,
    pub session_id: Option<u64>,
    pub topic: Option<String>,
    pub mapping_failure: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRequest {
    pub session_id: u64,
    pub route: String,
    pub topics: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FrameRecord {
    pub index: u32,
    pub session_id: u64,
    pub session_frame_index: u64,
    pub route: String,
    pub connection_epoch: u64,
    pub receive_timestamp: Option<String>,
    pub receive_failure: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SessionRecord {
    pub session_id: u64,
    pub route: String,
    pub observed_at: String,
    #[serde(flatten)]
    pub outcome: SessionOutcome,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum SessionOutcome {
    ConnectionAttempt {
        attempt: u64,
        url: String,
    },
    Connected {
        connection_epoch: u64,
        reconnected: bool,
    },
    SubscriptionFailure {
        connection_epoch: u64,
        #[serde(default)]
        topics: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    SubscriptionHealthy {
        connection_epoch: u64,
    },
    PingSent {
        connection_epoch: u64,
    },
    PongReceived {
        connection_epoch: u64,
    },
    RateLimitedClose {
        connection_epoch: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<u16>,
    },
    ConnectionEnded {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        connection_epoch: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    RunEnded {
        failure: Option<String>,
    },
}

pub fn decode_message<M: Message + Default>(encoded: &str) -> Result<M, Box<dyn Error>> {
    let bytes = STANDARD.decode(encoded)?;
    Ok(M::decode(bytes.as_slice())?)
}

pub fn file_digest(path: &Path) -> Result<FileDigest, Box<dyn Error>> {
    let mut file = std::fs::File::open(path)?;
    let mut hash = Sha256::new();
    let mut bytes = 0_u64;
    let mut buffer = [0_u8; 65536];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
        bytes = bytes
            .checked_add(count as u64)
            .ok_or("artifact size overflow")?;
    }
    Ok(FileDigest {
        bytes,
        sha256: format!("{:x}", hash.finalize()),
    })
}
