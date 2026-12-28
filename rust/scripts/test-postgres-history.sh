#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
docker_bin="${DOCKER:-docker}"
go_bin="${GO:-go}"
cargo_bin="${CARGO:-cargo}"
container_name="inngest-postgres-history-${USER:-ci}-$$"

cleanup() {
	"$docker_bin" rm -f "$container_name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

"$docker_bin" run --rm -d --name "$container_name" \
	-e POSTGRES_USER=postgres \
	-e POSTGRES_PASSWORD=postgres \
	-e POSTGRES_DB=postgres \
	-p 127.0.0.1::5432 \
	postgres:17 >/dev/null

for _ in $(seq 1 60); do
	if "$docker_bin" exec "$container_name" pg_isready -U postgres >/dev/null 2>&1; then
		break
	fi
	sleep 1
done
"$docker_bin" exec "$container_name" pg_isready -U postgres >/dev/null
port="$("$docker_bin" port "$container_name" 5432/tcp | sed -E 's#.*:([0-9]+)$#\1#')"
fresh_uri="postgres://postgres:postgres@127.0.0.1:${port}/history_fresh?sslmode=disable"
go_uri="postgres://postgres:postgres@127.0.0.1:${port}/history_go_seeded?sslmode=disable"
empty_uri="postgres://postgres:postgres@127.0.0.1:${port}/history_empty?sslmode=disable"
"$docker_bin" exec "$container_name" createdb -U postgres history_fresh
"$docker_bin" exec "$container_name" createdb -U postgres history_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres history_empty

cd "$repo_root"
"$go_bin" run ./rust/scripts/postgres_history_fixture "$fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$go_uri" seed-go-history

RUST_HISTORY_TEST_FRESH_URI="$fresh_uri" \
RUST_HISTORY_TEST_GO_URI="$go_uri" \
RUST_HISTORY_TEST_EMPTY_URI="$empty_uri" \
RUST_APP_FUNCTION_TEST_FRESH_URI="$fresh_uri" \
RUST_APP_FUNCTION_TEST_GO_URI="$go_uri" \
	"$cargo_bin" +1.94.0 test --locked --offline --manifest-path rust/Cargo.toml \
		-p inngest-service --features postgres-history --lib postgres_ -- --nocapture
