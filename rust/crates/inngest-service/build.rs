use std::env;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/debug_api.proto");
    println!("cargo:rerun-if-env-changed=INNGEST_BUILD_VERSION");
    println!("cargo:rerun-if-env-changed=INNGEST_BUILD_HASH");

    let version = build_value("INNGEST_BUILD_VERSION", "dev")?;
    let hash = build_value("INNGEST_BUILD_HASH", "")?;
    println!("cargo:rustc-env=INNGEST_BUILD_VERSION={version}");
    println!("cargo:rustc-env=INNGEST_BUILD_HASH={hash}");

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/debug_api.proto"], &["proto"])?;
    Ok(())
}

fn build_value(name: &str, default: &str) -> Result<String, Box<dyn std::error::Error>> {
    let value = env::var(name).unwrap_or_else(|_| default.to_owned());
    if value.bytes().any(|byte| matches!(byte, b'\n' | b'\r')) {
        return Err(format!("{name} must not contain a line break").into());
    }
    Ok(value)
}
