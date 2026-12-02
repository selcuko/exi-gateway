use std::process::ExitCode;

const MEXC_SCHEMA: &str = "proto/mexc/spot_push_data.proto";

fn main() -> ExitCode {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed={MEXC_SCHEMA}");
    let protoc = match protoc_bin_vendored::protoc_bin_path() {
        Ok(path) => path,
        Err(error) => {
            eprintln!("exi-venues build.rs: vendored protoc not found: {error}");
            return ExitCode::FAILURE;
        }
    };
    // SAFETY: Cargo executes each build script in its own single-threaded process.
    unsafe { std::env::set_var("PROTOC", protoc) };
    if let Err(error) = prost_build::Config::new().compile_protos(&[MEXC_SCHEMA], &["proto/"]) {
        eprintln!("exi-venues build.rs: MEXC protobuf compilation failed: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
