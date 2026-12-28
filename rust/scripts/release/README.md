# Rust package previews

`package-rust.sh` builds one Rust CLI target and writes an archive using the
same `inngest_VERSION_OS_ARCH` basename as GoReleaser. The preview jobs build Linux archives on Ubuntu 22.04, establishing the glibc compatibility baseline used for these packages. Linux and macOS packages
are `.tar.gz`; Windows packages are `.zip`. Each archive contains only the
`inngest` executable (or `inngest.exe`) and `LICENSE.md`. `checksums.txt` in the
output directory contains SHA-256 sums for the generated archives.

The build stamps `inngest version` and `inngest --version` with
`VERSION-HASH`. The build version and hash come from `INNGEST_BUILD_VERSION`
and `INNGEST_BUILD_HASH`; the script sets the version argument and defaults
the hash to the current short Git commit.

Example local Linux host package:

```sh
rust/scripts/release/package-rust.sh 0.1.0-snapshot x86_64-unknown-linux-gnu
```

The package-preview workflow is manually dispatched and uploads short-lived
GitHub Actions artifacts only. It does not create or update a GitHub Release,
publish a container, or update Homebrew or npm. The host smoke uses the
existing `rust/scripts/m1_live_smoke.py` against the extracted archive binary.
Valkey remains an external runtime dependency; `rust/scripts/ci/build-valkey.sh`
only builds a pinned Valkey binary for CI and tests.

The script selects a Rust target but does not install a foreign linker or SDK.
For Linux cross builds, provide the target linker and any native build-tool
configuration (for example `CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER` and
`CC`). Darwin packages require an Apple toolchain, and Windows packages require
a suitable MSVC toolchain; those targets have not been preview-built by the
Linux-only workflow.

Checksum generation uses `sha256sum` where available and falls back to macOS's
`shasum -a 256`. The helper also needs Python 3 for deterministic archive
metadata.

Timezone behavior uses the `chrono-tz` database compiled into the binary, so
archives do not need a separate system `tzdata` install.
