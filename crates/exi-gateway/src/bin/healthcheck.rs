use exi_contract::{v1, ValidateContract};
use exi_gateway::{build_identity_report, runtime_build_identity, ExiServiceEndpointConfig};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

const PID_ONE_EXE: &str = "/proc/1/exe";
const SERVICE_BINARY_NAME: &str = "exi";
const HEALTHCHECK_CLIENT_ID: &str = "healthcheck";
const PROBE_TIMEOUT: Duration = Duration::from_millis(2_000);

fn main() -> ExitCode {
    let arguments: Vec<OsString> = std::env::args_os().skip(1).collect();
    let outcome = match arguments.as_slice() {
        [flag] if flag == "--print-build-identity" => runtime_build_identity()
            .map_err(|error| error.to_string())
            .and_then(|identity| print_report(&identity)),
        // A native EXI runs as a host process beside others, so its probe names
        // the address it serves rather than reading the container's PID 1.
        [flag, address] if flag == "--address" => address
            .to_str()
            .and_then(|text| text.parse::<SocketAddr>().ok())
            .ok_or_else(|| "--address takes IP:PORT".to_owned())
            .and_then(probe_grpc)
            .and_then(|identity| print_report(&identity)),
        [flag, address] if flag == "--catalog-state" => address
            .to_str()
            .and_then(|text| text.parse::<SocketAddr>().ok())
            .ok_or_else(|| "--catalog-state takes IP:PORT".to_owned())
            .and_then(print_catalog_state),
        [] => probe(Path::new(PID_ONE_EXE)),
        _ => {
            eprintln!("usage: exi-healthcheck [--print-build-identity | --address IP:PORT | --catalog-state IP:PORT]");
            return ExitCode::FAILURE;
        }
    };
    match outcome {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("EXI healthcheck failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn print_report(identity: &v1::BuildIdentity) -> Result<(), String> {
    let report = build_identity_report(identity).map_err(|error| error.to_string())?;
    let line = serde_json::to_string(&report).map_err(|error| error.to_string())?;
    println!("{line}");
    Ok(())
}

fn probe(pid_one_exe: &Path) -> Result<(), String> {
    let executable = fs::read_link(pid_one_exe)
        .map_err(|error| format!("cannot inspect container PID 1: {error}"))?;
    if executable.file_name() != Some(OsStr::new(SERVICE_BINARY_NAME)) {
        return Err(format!(
            "container PID 1 is {}, expected {SERVICE_BINARY_NAME}",
            executable.display()
        ));
    }
    let endpoints = ExiServiceEndpointConfig::from_env()
        .map_err(|error| format!("cannot resolve the EXI service endpoint: {error}"))?;
    probe_grpc(probe_address(endpoints.service_bind())).map(|_| ())
}

fn probe_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("cannot build the EXI gRPC probe runtime: {error}"))
}

async fn probe_channel(address: SocketAddr) -> Result<Channel, String> {
    Endpoint::from_shared(format!("http://{address}"))
        .map_err(|error| format!("EXI gRPC endpoint is invalid: {error}"))?
        .connect_timeout(PROBE_TIMEOUT)
        .timeout(PROBE_TIMEOUT)
        .connect()
        .await
        .map_err(|error| format!("cannot reach the EXI gRPC face at {address}: {error}"))
}

fn print_catalog_state(address: SocketAddr) -> Result<(), String> {
    probe_runtime()?.block_on(async {
        let channel = probe_channel(address).await?;
        let response = v1::catalog_service_client::CatalogServiceClient::new(channel)
            .get_catalog_state(v1::GetCatalogStateRequest {})
            .await
            .map_err(|error| format!("EXI catalog state RPC failed: {error}"))?
            .into_inner();
        response.validate_contract().map_err(|error| error.to_string())?;
        let scopes = response.scopes.iter().map(|observation| {
            let scope = observation.scope.as_ref().expect("validated catalog scope");
            let venue = v1::ExiVenue::try_from(scope.venue).expect("validated venue");
            let market = v1::MarketType::try_from(scope.market_type).expect("validated market");
            serde_json::json!({
                "scope": format!("{}/{}", exi_contract::venue_label(venue), exi_contract::market_label(market)),
                "validated": observation.validated,
                "problem": observation.problem.as_ref().map(|problem| &problem.detail),
            })
        }).collect::<Vec<_>>();
        println!("{}", serde_json::json!({"scopes": scopes}));
        Ok(())
    })
}

/// The running process's build identity, read only from a `GetIdentity` call
/// that completes with a contract-valid answer inside the deadline.
fn probe_grpc(address: SocketAddr) -> Result<v1::BuildIdentity, String> {
    probe_runtime()?.block_on(async {
        tokio::time::timeout(PROBE_TIMEOUT, async {
            let channel = probe_channel(address).await?;
            let mut request = Request::new(v1::IdentityRequest {});
            request.metadata_mut().insert(
                "x-exi-client-id",
                MetadataValue::from_static(HEALTHCHECK_CLIENT_ID),
            );
            let identity = v1::discovery_service_client::DiscoveryServiceClient::new(channel)
                .get_identity(request)
                .await
                .map_err(|error| format!("EXI identity RPC failed: {error}"))?
                .into_inner();
            identity
                .validate_contract()
                .map_err(|error| format!("EXI identity response violates the contract: {error}"))?;
            identity
                .identity
                .ok_or_else(|| "EXI identity response carries no build identity".to_owned())
        })
        .await
        .map_err(|_| format!("EXI identity RPC exceeded {PROBE_TIMEOUT:?}"))?
    })
}

/// A service bound to an unspecified address is reached over loopback from
/// inside its own container.
fn probe_address(mut address: SocketAddr) -> SocketAddr {
    if address.ip().is_unspecified() {
        address.set_ip(match address.ip() {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
        });
    }
    address
}
