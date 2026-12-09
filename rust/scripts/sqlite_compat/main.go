//go:build ignore

// Temporary Go migration oracle. Remove at the final zero-Go tooling gate.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"time"

	"github.com/google/uuid"
	dbmodel "github.com/inngest/inngest/pkg/db"
	dbsqlite "github.com/inngest/inngest/pkg/db/sqlite"
	"github.com/oklog/ulid/v2"
)

type expected struct {
	EventID    string         `json:"eventId"`
	RunID      string         `json:"runId"`
	FunctionID string         `json:"functionId"`
	CallerID   string         `json:"callerId"`
	EventName  string         `json:"eventName"`
	EventData  map[string]any `json:"eventData"`
	Finish     bool           `json:"finish"`
	Status     string         `json:"status"`
	Output     string         `json:"output"`
}

func main() {
	if len(os.Args) != 4 || (os.Args[1] != "init" && os.Args[1] != "reopen") {
		fatal("usage: sqlite_compat <init|reopen> <database> <expected.json>")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := sql.Open("sqlite", os.Args[2])
	check(err)
	defer conn.Close()
	conn.SetMaxOpenConns(1)
	if os.Args[1] == "init" {
		check(dbsqlite.Migrate(ctx, conn))
		want := expected{
			EventID: "01JQCKFMYQ0000000000000001", RunID: "01JQCKFMYQ0000000000000002",
			FunctionID: "00000000-0000-4000-a000-000000000001", CallerID: "go-caller-id",
			EventName: "compat/event", EventData: map[string]any{"origin": "go", "n": float64(7)},
			Finish: true, Status: "Completed", Output: `{"origin":"go","result":7}`,
		}
		q := dbsqlite.New(conn).Q()
		now := time.UnixMilli(1_743_130_137_367).UTC()
		check(q.InsertEvent(ctx, dbmodel.InsertEventParams{
			InternalID: ulid.MustParse(want.EventID), ReceivedAt: now, EventID: want.CallerID,
			EventName: want.EventName, EventData: `{"origin":"go","n":7}`, EventUser: `{}`, EventTs: now,
		}))
		check(q.InsertFunctionRun(ctx, dbmodel.InsertFunctionRunParams{
			RunID: ulid.MustParse(want.RunID), RunStartedAt: now, FunctionID: uuid.MustParse(want.FunctionID),
			FunctionVersion: 1, TriggerType: "event", EventID: ulid.MustParse(want.EventID),
			WorkspaceID: uuid.MustParse("00000000-0000-4000-b000-000000000000"),
		}))
		check(q.InsertFunctionFinish(ctx, dbmodel.InsertFunctionFinishParams{
			RunID: ulid.MustParse(want.RunID), Status: sql.NullString{String: want.Status, Valid: true},
			Output:             sql.NullString{String: want.Output, Valid: true},
			CompletedStepCount: sql.NullInt64{Int64: 0, Valid: true}, CreatedAt: sql.NullTime{Time: now, Valid: true},
		}))
		data, err := json.Marshal(want)
		check(err)
		check(os.WriteFile(os.Args[3], append(data, '\n'), 0600))
		verify(ctx, conn, want)
		fmt.Println("Go-created SQLite fixture passed actual Go readers")
		return
	}
	data, err := os.ReadFile(os.Args[3])
	check(err)
	var want expected
	check(json.Unmarshal(data, &want))
	before := ledger(ctx, conn, "goose_db_version", "id, version_id, is_applied, tstamp")
	nativeBefore := ledger(ctx, conn, "native_schema_version", "version, applied_at")
	check(dbsqlite.Migrate(ctx, conn))
	if !reflect.DeepEqual(before, ledger(ctx, conn, "goose_db_version", "id, version_id, is_applied, tstamp")) ||
		!reflect.DeepEqual(nativeBefore, ledger(ctx, conn, "native_schema_version", "version, applied_at")) {
		fatal("Go reopen changed an existing migration ledger")
	}
	verify(ctx, conn, want)
	fmt.Println("Go migrate/reopen and typed event/run readers passed; both ledgers unchanged")
}

func verify(ctx context.Context, conn *sql.DB, want expected) {
	q := dbsqlite.New(conn).Q()
	eventID, err := ulid.ParseStrict(want.EventID)
	check(err)
	evt, err := q.GetEventByInternalID(ctx, eventID)
	check(err)
	var actualData map[string]any
	check(json.Unmarshal([]byte(evt.EventData), &actualData))
	if evt.InternalID != eventID || evt.EventID != want.CallerID || evt.EventName != want.EventName ||
		!reflect.DeepEqual(actualData, want.EventData) || evt.EventUser != "{}" || evt.EventTs.IsZero() {
		fatal("actual Go event reader did not preserve the expected event")
	}
	runID, err := ulid.ParseStrict(want.RunID)
	check(err)
	run, err := q.GetFunctionRun(ctx, runID)
	check(err)
	if run.FunctionRun.RunID != runID || run.FunctionRun.EventID != eventID ||
		run.FunctionRun.FunctionID.String() != want.FunctionID || run.FunctionRun.FunctionVersion != 1 ||
		run.FunctionRun.TriggerType != "event" || run.FunctionRun.RunStartedAt.IsZero() {
		fatal("actual Go run reader did not preserve run/event identity")
	}
	if run.FunctionFinish.Status.Valid != want.Finish || (want.Finish &&
		(run.FunctionFinish.Status.String != want.Status || run.FunctionFinish.Output.String != want.Output ||
			run.FunctionFinish.CompletedStepCount.Int64 != 0)) {
		fatal("actual Go run reader did not preserve exact terminal status/output")
	}
	var eventType, runType string
	check(conn.QueryRowContext(ctx, "SELECT typeof(internal_id) FROM events WHERE internal_id = ?", eventID).Scan(&eventType))
	check(conn.QueryRowContext(ctx, "SELECT typeof(run_id) FROM function_runs WHERE run_id = ?", runID).Scan(&runType))
	if eventType != "blob" || runType != "blob" {
		fatal("compatibility ULIDs are not stored as BLOBs")
	}
}

func ledger(ctx context.Context, conn *sql.DB, table, columns string) [][]any {
	// Identifiers are fixed call-site literals, never external arguments.
	rows, err := conn.QueryContext(ctx, "SELECT "+columns+" FROM "+table+" ORDER BY 1")
	check(err)
	defer rows.Close()
	names, err := rows.Columns()
	check(err)
	var result [][]any
	for rows.Next() {
		values := make([]any, len(names))
		pointers := make([]any, len(names))
		for i := range values {
			pointers[i] = &values[i]
		}
		check(rows.Scan(pointers...))
		result = append(result, values)
	}
	check(rows.Err())
	return result
}

func check(err error) {
	if err != nil {
		fatal("%v", err)
	}
}
func fatal(format string, args ...any) { fmt.Fprintf(os.Stderr, format+"\n", args...); os.Exit(1) }
