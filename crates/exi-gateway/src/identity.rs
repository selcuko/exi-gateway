use exi_contract::v1;
use exi_contract::{contract_version, ContractValidationError, ValidateContract};
use serde::Serialize;
use std::time::{SystemTime, SystemTimeError, UNIX_EPOCH};
use thiserror::Error;

const UNKNOWN_LOCAL_SOURCE_SHA: &str = "0000000000000000000000000000000000000000";
const COMPILED_TARGET_TRIPLE: &str = env!("EXI_TARGET_TRIPLE");

/// The file an image writes the source revision it was built from into.
///
/// The revision is read from here instead of being compiled in. As a
/// compile-time input it made every commit a new input to this crate, so a
/// commit that changed no Rust still recompiled exi-gateway and relinked it under
/// fat LTO — which was the entire cost of a documentation-only commit. Read
/// from the image, the same revision is reported and the compiler never sees
/// it. The contract still owns the shape of the value: a stamp that is not a
/// full lowercase SHA fails `validate_contract` below rather than being
/// reported.
const IMAGE_SOURCE_SHA_PATH: &str = "/etc/exi/source-sha";
/// The stamp of a native bundle, which its service unit names. When it is set,
/// that file is the authority and must be readable.
const SOURCE_SHA_FILE_KEY: &str = "EXI_SOURCE_SHA_FILE";

#[derive(Debug, Error)]
pub enum RuntimeIdentityError {
    #[error("EXI build timestamp is outside the supported range")]
    TimestampOverflow,
    #[error("cannot read the local EXI build clock: {0}")]
    LocalClock(#[from] SystemTimeError),
    #[error("cannot encode the EXI build identity report: {0}")]
    ReportJson(#[from] serde_json::Error),
    #[error("invalid EXI build identity: {0}")]
    Contract(#[from] ContractValidationError),
    #[error("cannot read the EXI source revision from {path}: {source}")]
    SourceShaRead {
        path: String,
        #[source]
        source: std::io::Error,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BuildIdentityReport {
    pub contract_version: String,
    pub source_git_sha: String,
    pub target_triple: String,
    pub built_at: i64,
}

pub fn runtime_build_identity() -> Result<v1::BuildIdentity, RuntimeIdentityError> {
    let built_at_epoch_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()
        .map_err(|_| RuntimeIdentityError::TimestampOverflow)?;
    let identity = local_build_identity(
        image_source_sha()?,
        COMPILED_TARGET_TRIPLE,
        built_at_epoch_ms,
    );
    identity.validate_contract()?;
    Ok(identity)
}

fn local_build_identity(
    source_git_sha: String,
    target_triple: &str,
    built_at_epoch_ms: i64,
) -> v1::BuildIdentity {
    v1::BuildIdentity {
        contract_version: Some(contract_version()),
        source_git_sha,
        target_triple: target_triple.to_owned(),
        built_at: Some(v1::Timestamp {
            epoch_value: built_at_epoch_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Producer as i32,
        }),
    }
}

pub fn new_runtime_instance_id(
    identity: &v1::BuildIdentity,
) -> Result<String, RuntimeIdentityError> {
    identity.validate_contract()?;
    Ok(format!(
        "exi:{}:{}",
        &identity.source_git_sha[..12],
        uuid::Uuid::new_v4().simple()
    ))
}

pub fn build_identity_report(
    identity: &v1::BuildIdentity,
) -> Result<BuildIdentityReport, RuntimeIdentityError> {
    identity.validate_contract()?;
    let built_at = identity
        .built_at
        .as_ref()
        .expect("validated build identity has a timestamp");
    let contract_version = identity
        .contract_version
        .as_ref()
        .expect("validated build identity has a contract version");
    Ok(BuildIdentityReport {
        contract_version: format!(
            "{}.{}.{}",
            contract_version.major, contract_version.minor, contract_version.patch
        ),
        source_git_sha: identity.source_git_sha.clone(),
        target_triple: identity.target_triple.clone(),
        built_at: built_at.epoch_value,
    })
}

/// The source revision this EXI reports, preferring the image's own stamp.
///
/// An absent stamp is the documented non-image case, not a defect: a build made
/// outside an image has no file to read, so it reports the revision the
/// compiler saw or that it saw none. A stamp that is present but unreadable is
/// a defect and is reported as one, never silently replaced by the compiled
/// value — the image's stamp is the authority for an image build.
fn image_source_sha() -> Result<String, RuntimeIdentityError> {
    if let Some(path) = std::env::var_os(SOURCE_SHA_FILE_KEY) {
        return std::fs::read_to_string(&path)
            .map(|text| text.trim().to_owned())
            .map_err(|source| RuntimeIdentityError::SourceShaRead {
                path: path.to_string_lossy().into_owned(),
                source,
            });
    }
    match std::fs::read_to_string(IMAGE_SOURCE_SHA_PATH) {
        Ok(text) => Ok(text.trim().to_owned()),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            Ok(compiled_source_sha().to_owned())
        }
        Err(source) => Err(RuntimeIdentityError::SourceShaRead {
            path: IMAGE_SOURCE_SHA_PATH.to_owned(),
            source,
        }),
    }
}

fn compiled_source_sha() -> &'static str {
    option_env!("EXI_GIT_SHA").unwrap_or(UNKNOWN_LOCAL_SOURCE_SHA)
}

// True only for a non-Docker dev build: image builds write the revision above.
pub fn source_sha_is_unknown(sha: &str) -> bool {
    sha == UNKNOWN_LOCAL_SOURCE_SHA
}
