use std::process::ExitCode;

fn main() -> ExitCode {
    println!("cargo:rerun-if-changed=build.rs");
    // This package reports the target in its runtime identity. Protobuf codegen
    // belongs to exi-venues with the MEXC adapter that consumes it.
    let target = match std::env::var("TARGET") {
        Ok(target) => target,
        Err(error) => {
            eprintln!("exi-gateway build.rs: Cargo TARGET is missing: {error}");
            return ExitCode::FAILURE;
        }
    };
    println!("cargo:rustc-env=EXI_TARGET_TRIPLE={target}");
    ExitCode::SUCCESS
}
