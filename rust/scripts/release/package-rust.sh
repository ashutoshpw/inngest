#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat >&2 <<'USAGE'
Usage: package-rust.sh VERSION TARGET [OUTPUT_DIR]

Build and package the Rust CLI for one Rust target triple. The package name
matches GoReleaser: inngest_VERSION_OS_ARCH.tar.gz, or .zip on Windows.
Examples:
  package-rust.sh 1.2.3 x86_64-unknown-linux-gnu
  package-rust.sh 1.2.3 aarch64-unknown-linux-gnu /tmp/inngest-packages
USAGE
  exit 2
}

[[ $# -ge 2 && $# -le 3 ]] || usage

version=$1
target=$2
repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
output_dir=${3:-"$repo_root/rust/target/package-preview"}

if [[ ! "$version" =~ ^[0-9A-Za-z][0-9A-Za-z._+-]*$ ]]; then
  printf 'invalid package version: %s\n' "$version" >&2
  exit 2
fi

case "$target" in
  x86_64-unknown-linux-gnu|x86_64-unknown-linux-musl)
    os=linux
    arch=amd64
    binary_name=inngest
    archive_ext=tar.gz
    ;;
  aarch64-unknown-linux-gnu|aarch64-unknown-linux-musl)
    os=linux
    arch=arm64
    binary_name=inngest
    archive_ext=tar.gz
    ;;
  x86_64-apple-darwin)
    os=darwin
    arch=amd64
    binary_name=inngest
    archive_ext=tar.gz
    ;;
  aarch64-apple-darwin)
    os=darwin
    arch=arm64
    binary_name=inngest
    archive_ext=tar.gz
    ;;
  x86_64-pc-windows-msvc)
    os=windows
    arch=amd64
    binary_name=inngest.exe
    archive_ext=zip
    ;;
  aarch64-pc-windows-msvc)
    os=windows
    arch=arm64
    binary_name=inngest.exe
    archive_ext=zip
    ;;
  *)
    printf 'unsupported release target: %s\n' "$target" >&2
    exit 2
    ;;
esac

cd "$repo_root"
ui_shell="$repo_root/pkg/devserver/static/client/_shell.html"
if [[ "${INNGEST_UI_PREBUILT:-0}" != "1" ]]; then
  if ! command -v node >/dev/null; then
    echo "Node.js is required to build the dev-server UI" >&2
    exit 1
  fi
  if ! command -v pnpm >/dev/null; then
    echo "pnpm is required to build the dev-server UI" >&2
    exit 1
  fi
  make build-ui
fi
if [[ ! -s "$ui_shell" ]]; then
  echo "built dev server UI is missing: $ui_shell" >&2
  exit 1
fi

build_hash=${INNGEST_BUILD_HASH:-$(git rev-parse --short=7 HEAD)}
if [[ ! "$build_hash" =~ ^[0-9a-fA-F]{7,40}$ ]]; then
  printf 'invalid build hash: %s\n' "$build_hash" >&2
  exit 2
fi
build_hash=${build_hash:0:7}
source_date_epoch=${SOURCE_DATE_EPOCH:-$(git log -1 --format=%ct)}
if [[ ! "$source_date_epoch" =~ ^[0-9]+$ ]]; then
  printf 'SOURCE_DATE_EPOCH must be an integer\n' >&2
  exit 2
fi

rustup target add --toolchain 1.94.0 "$target"
if [[ "$target" == *-unknown-linux-musl ]]; then
  linker_env="CARGO_TARGET_${target^^}_LINKER"
  linker_env=${linker_env//-/_}
  if [[ -z "${!linker_env:-}" ]]; then
    command -v musl-gcc >/dev/null || { echo "musl-gcc is required for $target" >&2; exit 1; }
    printf -v "$linker_env" '%s' musl-gcc
    export "$linker_env"
  fi
  if [[ -z "${CC:-}" ]]; then
    export CC="${!linker_env}"
  fi
fi
INNGEST_BUILD_VERSION="$version" INNGEST_BUILD_HASH="$build_hash" \
  cargo +1.94.0 build --manifest-path rust/Cargo.toml --locked --release \
    -p inngest-service --bin inngest --target "$target"

target_dir=${CARGO_TARGET_DIR:-"$repo_root/rust/target"}
binary_path="$target_dir/$target/release/$binary_name"
if [[ ! -x "$binary_path" ]]; then
  printf 'release binary was not produced: %s\n' "$binary_path" >&2
  exit 1
fi

mkdir -p "$output_dir"
output_dir=$(cd "$output_dir" && pwd)
archive_name="inngest_${version}_${os}_${arch}.${archive_ext}"
archive_path="$output_dir/$archive_name"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
install -m 755 "$binary_path" "$stage/$binary_name"
install -m 644 "$repo_root/LICENSE.md" "$stage/LICENSE.md"

python3 - "$stage" "$archive_path" "$archive_ext" "$source_date_epoch" "$binary_name" <<'PY'
import gzip
import pathlib
import stat
import sys
import tarfile
import time
import zipfile

stage = pathlib.Path(sys.argv[1])
archive_path = pathlib.Path(sys.argv[2])
archive_ext = sys.argv[3]
epoch = int(sys.argv[4])
binary_name = sys.argv[5]
names = ["LICENSE.md", binary_name]

if archive_ext == "tar.gz":
    with archive_path.open("wb") as raw_archive:
        with gzip.GzipFile(fileobj=raw_archive, filename="", mode="wb", mtime=0) as compressed:
            with tarfile.open(fileobj=compressed, mode="w") as archive:
                for name in names:
                    path = stage / name
                    info = archive.gettarinfo(str(path), arcname=name)
                    info.uid = info.gid = 0
                    info.uname = info.gname = ""
                    info.mtime = epoch
                    info.mode = 0o755 if name == binary_name else 0o644
                    with path.open("rb") as contents:
                        archive.addfile(info, contents)
elif archive_ext == "zip":
    # ZIP timestamps cannot represent dates before 1980. Keep the metadata
    # deterministic for valid SOURCE_DATE_EPOCH values on every host OS.
    date_time = time.gmtime(max(epoch, 315532800))[:6]
    with zipfile.ZipFile(archive_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name in names:
            path = stage / name
            info = zipfile.ZipInfo(name, date_time=date_time)
            info.create_system = 3
            mode = stat.S_IFREG | (0o755 if name == binary_name else 0o644)
            info.external_attr = mode << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, path.read_bytes(), compress_type=zipfile.ZIP_DEFLATED, compresslevel=9)
else:
    raise SystemExit(f"unsupported archive format: {archive_ext}")
PY

checksum_path="$output_dir/checksums.txt"
if [[ -f "$checksum_path" ]]; then
  temp_checksums="$checksum_path.tmp"
  awk -v name="$archive_name" '$2 != name { print }' "$checksum_path" > "$temp_checksums"
  mv "$temp_checksums" "$checksum_path"
fi
if command -v sha256sum >/dev/null 2>&1; then
  checksum_command=(sha256sum)
elif command -v shasum >/dev/null 2>&1; then
  checksum_command=(shasum -a 256)
else
  echo "sha256sum or shasum is required to write package checksums" >&2
  exit 1
fi
(
  cd "$output_dir"
  "${checksum_command[@]}" "$archive_name" >> checksums.txt
  sort -k2 checksums.txt -o checksums.txt
)

printf '%s\n' "$archive_path"
