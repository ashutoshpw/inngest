package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/inngest/inngest/pkg/db"
	dbpostgres "github.com/inngest/inngest/pkg/db/postgres"
	"github.com/oklog/ulid/v2"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: postgres_history_fixture <postgres-uri> <empty|seed-go-history|seed-go-event-run>")
		os.Exit(2)
	}
	ctx := context.Background()
	conn, err := dbpostgres.Open(ctx, dbpostgres.Options{URI: os.Args[1], ForTest: true})
	if err != nil {
		fatal(err)
	}
	defer conn.Close()

	switch os.Args[2] {
	case "empty":
		return
	case "seed-go-history":
	case "seed-go-event-run":
		seedEventRun(ctx, conn)
		return
	default:
		fatal(fmt.Errorf("unknown fixture mode %q", os.Args[2]))
	}

	now := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	params := db.InsertHistoryParams{
		ID:              ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
		CreatedAt:       now,
		RunStartedAt:    now.Add(-time.Second),
		FunctionID:      uuid.MustParse("00000000-0000-4000-8000-000000000003"),
		FunctionVersion: 1,
		RunID:           ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAW"),
		EventID:         ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAX"),
		Type:            "FunctionStarted",
		IdempotencyKey:  "go-created-history-row",
		Attempt:         0,
		Result:          sql.NullString{String: `{"go":true}`, Valid: true},
	}
	if err := dbpostgres.New(conn).Q().InsertHistory(ctx, params); err != nil {
		fatal(err)
	}
}

func seedEventRun(ctx context.Context, conn *sql.DB) {
	internalID := ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAY")
	runID := ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FAZ")
	batchID := ulid.MustParse("01ARZ3NDEKTSV4RRFFQ69G5FB0")
	now := time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC)
	functionID := "00000000-0000-4000-8000-000000000003"
	accountID := "00000000-0000-4000-8000-000000000001"
	workspaceID := "00000000-0000-4000-8000-000000000002"
	appID := "00000000-0000-4000-8000-000000000004"

	if _, err := conn.ExecContext(ctx, `
		INSERT INTO events
		(internal_id, account_id, workspace_id, received_at, event_id, event_name, event_data, event_user, event_ts)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $4)`,
		internalID[:], accountID, workspaceID, now, "go-seeded-event", "example/go-seeded",
		`{"source":"go"}`, `{}`); err != nil {
		fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO function_runs
		(run_id, run_started_at, function_id, function_version, trigger_type, event_id, batch_id)
		VALUES ($1, $2, $3, $4, 'event', $5, $6)`,
		runID[:], now, functionID, 7, internalID[:], batchID[:]); err != nil {
		fatal(err)
	}
	if _, err := conn.ExecContext(ctx, `
		INSERT INTO event_batches
		(id, account_id, workspace_id, app_id, workflow_id, run_id, started_at, executed_at, event_ids)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $7, $8)`,
		batchID.String(), accountID, workspaceID, appID, functionID, runID.String(), now,
		[]byte(internalID.String())); err != nil {
		fatal(err)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
