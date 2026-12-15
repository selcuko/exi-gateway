use prost::Message;
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

const PROTO_ROOT: &str = "proto/exi/v1";
const PROTO_INCLUDE: &str = "proto";
const DESCRIPTOR_NAME: &str = "exi_v1_descriptor";
const GENERATED_METADATA_NAME: &str = "exi_contract_metadata.rs";
const CONTRACT_PACKAGE: &str = "exi.v1";
const CONTRACT_VERSION_FILE: &str = "contract-version.txt";
const EXPECTED_PROTOC_VERSION: &str = "libprotoc 28.2";

fn main() -> ExitCode {
    match generate_contract() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("exi-contract build failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn generate_contract() -> Result<(), String> {
    println!("cargo:rerun-if-changed=build.rs");

    let manifest_dir = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR")
            .ok_or_else(|| "CARGO_MANIFEST_DIR is not set".to_string())?,
    );
    let proto_root = manifest_dir.join(PROTO_ROOT);
    let version_path = manifest_dir.join(CONTRACT_VERSION_FILE);
    println!("cargo:rerun-if-changed={}", version_path.display());
    let contract_version = fs::read_to_string(&version_path)
        .map_err(|error| format!("failed to read {}: {error}", version_path.display()))?;
    let (version_major, version_minor, version_patch, contract_version) =
        parse_contract_version(&contract_version)?;
    let mut proto_files = Vec::new();
    collect_proto_files(&proto_root, &mut proto_files)?;
    proto_files.sort();
    if proto_files.is_empty() {
        return Err(format!(
            "no .proto files found under {}",
            proto_root.display()
        ));
    }
    println!("cargo:rerun-if-changed={PROTO_INCLUDE}");

    let protoc = protoc_bin_vendored::protoc_bin_path()
        .map_err(|error| format!("vendored protoc is unavailable: {error}"))?;
    assert_protoc_version(&protoc)?;
    // SAFETY: Cargo runs each build script as a single-threaded process before
    // tonic-build spawns protoc, and no other code reads or writes PROTOC here.
    unsafe { env::set_var("PROTOC", &protoc) };

    let out_dir =
        PathBuf::from(env::var_os("OUT_DIR").ok_or_else(|| "OUT_DIR is not set".to_string())?);
    let descriptor_path = out_dir.join(format!("{DESCRIPTOR_NAME}.bin"));
    tonic_build::configure()
        .build_client(true)
        .build_server(true)
        .build_transport(false)
        .boxed(".exi.v1.GetOpenOrdersResult.outcome.failure")
        .boxed(".exi.v1.GetBorrowInterestResult.outcome.failure")
        .boxed(".exi.v1.CancelReplaceOrderResult.outcome.replaced")
        .boxed(".exi.v1.CancelReplaceOrderResult.outcome.failure")
        .boxed(".exi.v1.PrivateStreamItem.item.event")
        .boxed(".exi.v1.FeedConnectionStatus.succession")
        .boxed(".exi.v1.PlaceOrderResult.outcome.accepted")
        .boxed(".exi.v1.PlaceOrderResult.outcome.acknowledged")
        .boxed(".exi.v1.PlaceOrderResult.outcome.failure")
        .boxed(".exi.v1.EditOrderResult.outcome.observed_order")
        .boxed(".exi.v1.EditOrderResult.outcome.submitted")
        .boxed(".exi.v1.EditOrderResult.outcome.failure")
        .boxed(".exi.v1.DerivativesConfigurationResult.outcome.configuration")
        .boxed(".exi.v1.DerivativesConfigurationResult.outcome.failure")
        .boxed(".exi.v1.CancelOrderResult.outcome.canceled")
        .boxed(".exi.v1.CancelOrderResult.outcome.submitted")
        .boxed(".exi.v1.PrivateStreamItem.item.status")
        .boxed(".exi.v1.PrivateStreamItem.item.correction")
        .boxed(".exi.v1.TransportFactItem.item.private_source")
        .boxed(".exi.v1.TransportFactItem.item.consumer_stream")
        .boxed(".exi.v1.TransportFactItem.item.credential")
        .boxed(".exi.v1.ConditionalOrderPage.freshness")
        .boxed(".exi.v1.OrderHistoryPage.freshness")
        .boxed(".exi.v1.PositionHistoryPage.freshness")
        .boxed(".exi.v1.AccountLedgerPage.freshness")
        .boxed(".exi.v1.TransferHistoryPage.freshness")
        .boxed(".exi.v1.OrderRecordBatch.freshness")
        .boxed(".exi.v1.BalanceBatch.freshness")
        .boxed(".exi.v1.PositionBatch.freshness")
        .boxed(".exi.v1.FillsWindowBatch.freshness")
        .boxed(".exi.v1.FillsWindowCompletion.freshness")
        .boxed(".exi.v1.FillBatch.freshness")
        .boxed(".exi.v1.CancelAllOrdersSuccess.freshness")
        .boxed(".exi.v1.GetOrderResult.outcome.order")
        .boxed(".exi.v1.GetOrderResult.outcome.absent")
        .boxed(".exi.v1.GetOrderResult.outcome.failure")
        .boxed(".exi.v1.GetAccountSnapshotResult.outcome.snapshot")
        .boxed(".exi.v1.GetAccountSnapshotResult.outcome.failure")
        .boxed(".exi.v1.GetBalancesResult.outcome.failure")
        .boxed(".exi.v1.GetPositionsResult.outcome.failure")
        .boxed(".exi.v1.GetFillsResult.outcome.failure")
        .boxed(".exi.v1.GetFundingIncomeResult.outcome.failure")
        .boxed(".exi.v1.GetFeeRatesResult.outcome.failure")
        .boxed(".exi.v1.GetFeeRatesResult.outcome.snapshot")
        .boxed(".exi.v1.GetLeverageBracketsResult.outcome.failure")
        .boxed(".exi.v1.GetLeverageBracketsResult.outcome.snapshot")
        .boxed(".exi.v1.GetMarginTermsResult.outcome.terms")
        .boxed(".exi.v1.GetExternalTransfersResult.outcome.failure")
        .boxed(".exi.v1.GetBorrowCapacityResult.outcome.failure")
        .boxed(".exi.v1.GetNextBorrowRateResult.outcome.failure")
        .boxed(".exi.v1.PrivateEventPayload.payload.transfer_update")
        .boxed(".exi.v1.PrivateEventPayload.payload.conditional_order")
        .boxed(".exi.v1.PrivateEventPayload.payload.ledger_entry")
        .boxed(".exi.v1.PrivateEventPayload.payload.position_history")
        .boxed(".exi.v1.PrivateEventPayload.payload.fill")
        .boxed(".exi.v1.PrivateEventPayload.payload.order")
        .boxed(".exi.v1.PrivateEventPayload.payload.native_execution_entry")
        .boxed(".exi.v1.GetExecutionConstraintsResult.outcome.constraints")
        .boxed(".exi.v1.GetExecutionConstraintsResult.outcome.failure")
        .boxed(".exi.v1.MarketStreamItem.item.event")
        .boxed(".exi.v1.Problem.authenticated_transport_incident")
        .boxed(".exi.v1.Problem.historical_refusal")
        .boxed(".exi.v1.Problem.fills_history_refusal")
        .boxed(".exi.v1.Problem.instrument")
        .boxed(".exi.v1.Problem.retry_after")
        // Both carriers box the explicit execution context: inline, it pushes
        // the transfer-record outcome variants past the Rust lint gate's
        // size threshold.
        .boxed(".exi.v1.ReadContext.context")
        .boxed(".exi.v1.MutationIdentity.context")
        // Hot paths compare and key maps by a fully parameterized feed key
        // without encoding it. prost encodes these messages injectively: a
        // plain field omits only its fixed default, an optional field writes
        // its presence, and none has a repeated, map or oneof field. Structural
        // equality is therefore the same relation as equal wire bytes, whether
        // or not `validate_contract` admitted the key.
        .type_attribute(".exi.v1.FeedKey", "#[derive(Eq, Hash)]")
        .type_attribute(".exi.v1.InstrumentIdentity", "#[derive(Eq, Hash)]")
        .type_attribute(".exi.v1.FeedParameters", "#[derive(Eq, Hash)]")
        .type_attribute(".exi.v1.Duration", "#[derive(Eq, Hash)]")
        .file_descriptor_set_path(&descriptor_path)
        .compile_protos(&proto_files, &[manifest_dir.join(PROTO_INCLUDE)])
        .map_err(|error| format!("Protobuf generation failed: {error}"))?;

    let descriptor = fs::read(&descriptor_path).map_err(|error| {
        format!(
            "failed to read generated descriptor {}: {error}",
            descriptor_path.display()
        )
    })?;
    let fingerprint_bytes = Sha256::digest(&descriptor);
    let fingerprint = format!("{fingerprint_bytes:x}");
    let proto_source_fingerprint = proto_source_fingerprint(&manifest_dir, &proto_files)?;
    let concrete_venue_values = non_zero_enum_values(&descriptor, "ExiVenue")?;
    write_generated_metadata(
        &out_dir.join(GENERATED_METADATA_NAME),
        (
            version_major,
            version_minor,
            version_patch,
            &contract_version,
        ),
        &fingerprint,
        &proto_source_fingerprint,
        &concrete_venue_values,
    )?;
    println!("cargo:rustc-env=EXI_DESCRIPTOR_SHA256={fingerprint}");
    println!("cargo:rustc-env=EXI_PROTOC_VERSION={EXPECTED_PROTOC_VERSION}");
    Ok(())
}

fn parse_contract_version(value: &str) -> Result<(u32, u32, u32, String), String> {
    let value = value.trim();
    let parts: Vec<&str> = value.split('.').collect();
    if parts.len() != 3 {
        return Err(format!(
            "contract version must be canonical MAJOR.MINOR.PATCH, got {value:?}"
        ));
    }
    let parse_part = |part: &str, name: &str| {
        part.parse::<u32>()
            .map_err(|error| format!("contract version {name} is invalid: {error}"))
    };
    let major = parse_part(parts[0], "major")?;
    let minor = parse_part(parts[1], "minor")?;
    let patch = parse_part(parts[2], "patch")?;
    let canonical = format!("{major}.{minor}.{patch}");
    if canonical != value {
        return Err(format!(
            "contract version must be canonical {canonical:?}, got {value:?}"
        ));
    }
    Ok((major, minor, patch, canonical))
}

fn proto_source_fingerprint(
    manifest_dir: &Path,
    proto_files: &[PathBuf],
) -> Result<String, String> {
    let proto_include = manifest_dir.join(PROTO_INCLUDE);
    let mut digest = Sha256::new();
    for proto_file in proto_files {
        let relative = proto_file.strip_prefix(&proto_include).map_err(|error| {
            format!(
                "{} is outside {}: {error}",
                proto_file.display(),
                proto_include.display()
            )
        })?;
        let relative = relative.to_string_lossy().replace('\\', "/");
        digest.update(relative.as_bytes());
        digest.update([0]);
        digest.update(
            fs::read(proto_file)
                .map_err(|error| format!("failed to read {}: {error}", proto_file.display()))?,
        );
        digest.update([0]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn write_generated_metadata(
    path: &Path,
    version: (u32, u32, u32, &str),
    descriptor_sha256: &str,
    proto_source_sha256: &str,
    concrete_venue_values: &[i32],
) -> Result<(), String> {
    let (version_major, version_minor, version_patch, contract_version) = version;
    let descriptor_sha256_byte_literals = (0..descriptor_sha256.len())
        .step_by(2)
        .map(|index| format!("0x{}", &descriptor_sha256[index..index + 2]))
        .collect::<Vec<_>>()
        .join(", ");
    let concrete_venue_literals = concrete_venue_values
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let source = format!(
        "// Generated by exi-contract/build.rs; DO NOT EDIT.\n\
         /// Canonical Protobuf package compiled into this crate.\n\
         pub const CONTRACT_PACKAGE: &str = {CONTRACT_PACKAGE:?};\n\
         /// EXI contract major version.\n\
         pub const CONTRACT_VERSION_MAJOR: u32 = {version_major};\n\
         /// EXI contract minor version.\n\
         pub const CONTRACT_VERSION_MINOR: u32 = {version_minor};\n\
         /// EXI contract patch version.\n\
         pub const CONTRACT_VERSION_PATCH: u32 = {version_patch};\n\
         /// EXI semantic contract version.\n\
         pub const CONTRACT_VERSION: &str = {contract_version:?};\n\
         /// Exact vendored protoc version accepted by the build.\n\
         pub const PROTOC_VERSION: &str = {EXPECTED_PROTOC_VERSION:?};\n\
         /// SHA-256 of the canonical descriptor set.\n\
         pub const DESCRIPTOR_SHA256: &str = {descriptor_sha256:?};\n\
         /// SHA-256 of the canonical descriptor set as exact digest bytes.\n\
         pub const DESCRIPTOR_SHA256_BYTES: [u8; 32] = [{descriptor_sha256_byte_literals}];\n\
         /// SHA-256 of the ordered canonical Protobuf source set.\n\
         pub const PROTO_SOURCE_SHA256: &str = {proto_source_sha256:?};\n\
         /// Non-zero ExiVenue values generated from the canonical descriptor.\n\
         pub const EXI_VENUE_VALUES: &[i32] = &[{concrete_venue_literals}];\n"
    );
    fs::write(path, source).map_err(|error| {
        format!(
            "failed to write generated metadata {}: {error}",
            path.display()
        )
    })
}

/// Non-zero values of one enum declared by the canonical descriptor, ascending.
///
/// The descriptor is the authority: a value added to a `.proto` enum appears
/// here without any second list being maintained by hand.
fn non_zero_enum_values(descriptor: &[u8], enum_name: &str) -> Result<Vec<i32>, String> {
    let descriptor = prost_types::FileDescriptorSet::decode(descriptor)
        .map_err(|error| format!("failed to decode generated descriptor: {error}"))?;
    let declared = descriptor
        .file
        .iter()
        .filter(|file| file.package.as_deref() == Some(CONTRACT_PACKAGE))
        .flat_map(|file| &file.enum_type)
        .find(|value| value.name.as_deref() == Some(enum_name))
        .ok_or_else(|| {
            format!("generated descriptor has no {CONTRACT_PACKAGE}.{enum_name} enum")
        })?;
    let mut values = declared
        .value
        .iter()
        .filter_map(|value| value.number)
        .filter(|value| *value != 0)
        .collect::<Vec<_>>();
    values.sort_unstable();
    values.dedup();
    if values.is_empty() {
        return Err(format!("generated {enum_name} enum has no concrete values"));
    }
    Ok(values)
}

fn collect_proto_files(directory: &Path, output: &mut Vec<PathBuf>) -> Result<(), String> {
    let entries = fs::read_dir(directory)
        .map_err(|error| format!("failed to read {}: {error}", directory.display()))?;
    for entry in entries {
        let entry = entry
            .map_err(|error| format!("failed to read entry in {}: {error}", directory.display()))?;
        let path = entry.path();
        if path.is_dir() {
            collect_proto_files(&path, output)?;
        } else if path
            .extension()
            .is_some_and(|extension| extension == "proto")
        {
            output.push(path);
        }
    }
    Ok(())
}

fn assert_protoc_version(protoc: &Path) -> Result<(), String> {
    let output = Command::new(protoc)
        .arg("--version")
        .output()
        .map_err(|error| format!("failed to run {} --version: {error}", protoc.display()))?;
    if !output.status.success() {
        return Err(format!(
            "{} --version exited with {}",
            protoc.display(),
            output.status
        ));
    }
    let actual = String::from_utf8(output.stdout)
        .map_err(|error| format!("protoc version output is not UTF-8: {error}"))?;
    let actual = actual.trim();
    if actual != EXPECTED_PROTOC_VERSION {
        return Err(format!(
            "protoc version drift: expected {EXPECTED_PROTOC_VERSION:?}, got {actual:?}"
        ));
    }
    Ok(())
}
