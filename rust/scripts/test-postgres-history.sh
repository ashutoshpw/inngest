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
event_run_fresh_uri="postgres://postgres:postgres@127.0.0.1:${port}/event_run_fresh?sslmode=disable"
event_run_go_uri="postgres://postgres:postgres@127.0.0.1:${port}/event_run_go_seeded?sslmode=disable"
event_run_drift_uri="postgres://postgres:postgres@127.0.0.1:${port}/event_run_drift?sslmode=disable"
event_delivery_uri="postgres://postgres:postgres@127.0.0.1:${port}/event_delivery_fresh?sslmode=disable"
schedule_fresh_uri="postgres://postgres:postgres@127.0.0.1:${port}/schedule_fresh?sslmode=disable"
schedule_go_uri="postgres://postgres:postgres@127.0.0.1:${port}/schedule_go_seeded?sslmode=disable"
schedule_contract_uri="postgres://postgres:postgres@127.0.0.1:${port}/schedule_contract?sslmode=disable"
terminal_fresh_uri="postgres://postgres:postgres@127.0.0.1:${port}/terminal_fresh?sslmode=disable"
terminal_go_uri="postgres://postgres:postgres@127.0.0.1:${port}/terminal_go_seeded?sslmode=disable"
terminal_v1_upgrade_uri="postgres://postgres:postgres@127.0.0.1:${port}/terminal_v1_upgrade?sslmode=disable"
pause_fresh_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_fresh?sslmode=disable"
pause_go_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_go_seeded?sslmode=disable"
pause_drift_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_drift?sslmode=disable"
pause_ledger_drift_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_ledger_drift?sslmode=disable"
pause_backfill_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_backfill?sslmode=disable"
pause_unknown_owner_uri="postgres://postgres:postgres@127.0.0.1:${port}/pause_unknown_owner?sslmode=disable"
"$docker_bin" exec "$container_name" createdb -U postgres history_fresh
"$docker_bin" exec "$container_name" createdb -U postgres history_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres history_empty
"$docker_bin" exec "$container_name" createdb -U postgres event_run_fresh
"$docker_bin" exec "$container_name" createdb -U postgres event_run_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres event_run_drift
"$docker_bin" exec "$container_name" createdb -U postgres event_delivery_fresh
"$docker_bin" exec "$container_name" createdb -U postgres schedule_fresh
"$docker_bin" exec "$container_name" createdb -U postgres schedule_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres schedule_contract
"$docker_bin" exec "$container_name" createdb -U postgres terminal_fresh
"$docker_bin" exec "$container_name" createdb -U postgres terminal_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres terminal_v1_upgrade
"$docker_bin" exec "$container_name" createdb -U postgres pause_fresh
"$docker_bin" exec "$container_name" createdb -U postgres pause_go_seeded
"$docker_bin" exec "$container_name" createdb -U postgres pause_drift
"$docker_bin" exec "$container_name" createdb -U postgres pause_ledger_drift
"$docker_bin" exec "$container_name" createdb -U postgres pause_backfill
"$docker_bin" exec "$container_name" createdb -U postgres pause_unknown_owner

cd "$repo_root"
"$go_bin" run ./rust/scripts/postgres_history_fixture "$fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$go_uri" seed-go-history
"$go_bin" run ./rust/scripts/postgres_history_fixture "$event_run_fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$event_run_go_uri" seed-go-event-run
"$go_bin" run ./rust/scripts/postgres_history_fixture "$event_run_drift_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$event_delivery_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$schedule_fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$schedule_go_uri" seed-go-event-run
"$go_bin" run ./rust/scripts/postgres_history_fixture "$schedule_contract_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$terminal_fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$terminal_go_uri" seed-go-event-run
"$go_bin" run ./rust/scripts/postgres_history_fixture "$terminal_v1_upgrade_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_fresh_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_go_uri" seed-go-event-run
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_drift_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_ledger_drift_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_backfill_uri" empty
"$go_bin" run ./rust/scripts/postgres_history_fixture "$pause_unknown_owner_uri" empty

RUST_HISTORY_TEST_FRESH_URI="$fresh_uri" \
RUST_HISTORY_TEST_GO_URI="$go_uri" \
RUST_HISTORY_TEST_EMPTY_URI="$empty_uri" \
RUST_APP_FUNCTION_TEST_FRESH_URI="$fresh_uri" \
RUST_APP_FUNCTION_TEST_GO_URI="$go_uri" \
RUST_EVENT_RUN_TEST_FRESH_URI="$event_run_fresh_uri" \
RUST_EVENT_RUN_TEST_GO_URI="$event_run_go_uri" \
RUST_EVENT_RUN_TEST_DRIFT_URI="$event_run_drift_uri" \
RUST_EVENT_DELIVERY_TEST_URI="$event_delivery_uri" \
RUST_SCHEDULE_TEST_FRESH_URI="$schedule_fresh_uri" \
RUST_SCHEDULE_TEST_GO_URI="$schedule_go_uri" \
RUST_SCHEDULE_CONTRACT_TEST_URI="$schedule_contract_uri" \
RUST_TERMINAL_TEST_FRESH_URI="$terminal_fresh_uri" \
RUST_TERMINAL_TEST_GO_URI="$terminal_go_uri" \
RUST_TERMINAL_V1_UPGRADE_TEST_URI="$terminal_v1_upgrade_uri" \
RUST_PAUSE_TEST_FRESH_URI="$pause_fresh_uri" \
RUST_PAUSE_TEST_GO_URI="$pause_go_uri" \
RUST_PAUSE_TEST_DRIFT_URI="$pause_drift_uri" \
RUST_PAUSE_LEDGER_DRIFT_URI="$pause_ledger_drift_uri" \
RUST_PAUSE_BACKFILL_TEST_URI="$pause_backfill_uri" \
RUST_PAUSE_UNKNOWN_OWNER_TEST_URI="$pause_unknown_owner_uri" \
	flock /tmp/inngest-rust-core-01-cargo.lock "$cargo_bin" +1.94.0 test --locked --offline --manifest-path rust/Cargo.toml \
		-p inngest-service --features postgres-history --lib postgres_ -- --nocapture --test-threads=1
