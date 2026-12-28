#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 1 ]]; then
  echo "Usage: build-valkey.sh DESTINATION" >&2
  exit 2
fi

destination=$1
tag=8.0.11
expected_commit=4bf1df6441949d70b38e748ffe39daaca9f6f89c

if [[ -e "$destination" ]]; then
  echo "Valkey destination already exists: $destination" >&2
  exit 2
fi

git clone --quiet --depth 1 --branch "$tag" https://github.com/valkey-io/valkey.git "$destination"
actual_commit=$(git -C "$destination" rev-parse HEAD)
if [[ "$actual_commit" != "$expected_commit" ]]; then
  echo "Valkey $tag resolved to unexpected commit $actual_commit" >&2
  exit 1
fi

make -C "$destination" -j2 MALLOC=libc >&2
binary="$destination/src/valkey-server"
"$binary" --version | grep -F "v=$tag" >/dev/null
printf '%s\n' "$binary"
