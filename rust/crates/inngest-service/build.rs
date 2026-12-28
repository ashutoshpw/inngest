use std::{
    env,
    fmt::Write as FmtWrite,
    fs,
    path::{Path, PathBuf},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/debug_api.proto");
    println!("cargo:rerun-if-env-changed=INNGEST_BUILD_VERSION");
    println!("cargo:rerun-if-env-changed=INNGEST_BUILD_HASH");

    let version = build_value("INNGEST_BUILD_VERSION", "dev")?;
    let hash = build_value("INNGEST_BUILD_HASH", "")?;
    println!("cargo:rustc-env=INNGEST_BUILD_VERSION={version}");
    println!("cargo:rustc-env=INNGEST_BUILD_HASH={hash}");

    generate_ui_assets()?;

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&["proto/debug_api.proto"], &["proto"])?;
    Ok(())
}

fn generate_ui_assets() -> Result<(), Box<dyn std::error::Error>> {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = crate_dir
        .ancestors()
        .nth(3)
        .ok_or("could not find repository root from service crate")?;
    let asset_dir = repo_root.join("pkg/devserver/static/client");
    println!("cargo:rerun-if-changed={}", asset_dir.display());

    let mut assets = Vec::new();
    if asset_dir.is_dir() {
        collect_ui_assets(&asset_dir, &asset_dir, &mut assets)?;
        assets.sort_by(|left, right| left.0.cmp(&right.0));
        if !assets.is_empty() && !assets.iter().any(|(path, _)| path == "_shell.html") {
            return Err(format!(
                "UI asset directory {} is missing _shell.html",
                asset_dir.display()
            )
            .into());
        }
    }

    let mut generated = String::from("pub(crate) static UI_ASSETS: &[(&str, &[u8])] = &[\n");
    for (relative_path, absolute_path) in assets {
        let relative_path = relative_path.replace('\\', "/");
        let absolute_path = absolute_path.to_string_lossy();
        writeln!(
            generated,
            "    ({relative_path:?}, include_bytes!({absolute_path:?}).as_slice()),"
        )?;
    }
    generated.push_str("];\n");
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is not set")?);
    fs::write(out_dir.join("ui_assets.rs"), generated)?;
    Ok(())
}

fn collect_ui_assets(
    root: &Path,
    directory: &Path,
    assets: &mut Vec<(String, PathBuf)>,
) -> Result<(), Box<dyn std::error::Error>> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        let path = entry.path();
        if file_type.is_dir() {
            collect_ui_assets(root, &path, assets)?;
        } else if file_type.is_file() {
            let relative = path
                .strip_prefix(root)
                .map_err(|_| "UI asset path escaped the asset root")?
                .to_string_lossy()
                .replace('\\', "/");
            if relative
                .split('/')
                .any(|component| component.is_empty() || component == "." || component == "..")
            {
                return Err(format!("invalid UI asset path: {relative}").into());
            }
            println!("cargo:rerun-if-changed={}", path.display());
            assets.push((relative, path));
        }
    }
    Ok(())
}

fn build_value(name: &str, default: &str) -> Result<String, Box<dyn std::error::Error>> {
    let value = env::var(name).unwrap_or_else(|_| default.to_owned());
    if value.bytes().any(|byte| matches!(byte, b'\n' | b'\r')) {
        return Err(format!("{name} must not contain a line break").into());
    }
    Ok(value)
}
