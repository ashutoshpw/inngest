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
		fmt.Fprintln(os.Stderr, "usage: postgres_history_fixture <postgres-uri> <empty|seed-go-history>")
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

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
