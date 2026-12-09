//go:build ignore

// One-shot actual Go owner oracle. M7 transitional tooling debt, never used
// by production or default Rust tests. Reproduce off-tree with Go 1.26.4.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/inngest/inngest/pkg/enums"
	"github.com/inngest/inngest/pkg/execution/queue"
	"github.com/inngest/inngest/pkg/execution/state"
	rs "github.com/inngest/inngest/pkg/execution/state/redis_state"
	sv2 "github.com/inngest/inngest/pkg/execution/state/v2"
	"github.com/inngest/inngest/pkg/inngest"
	"github.com/inngest/inngest/pkg/util"
	"github.com/oklog/ulid/v2"
	"os"
	"strings"
	"time"
)

func main() {
	ctx := context.Background()
	fn := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	run := ulid.MustParse("01HF7YAT000000000000000001")
	account := uuid.MustParse("00000000-0000-4000-a000-000000000000")
	env := uuid.MustParse("00000000-0000-4000-b000-000000000000")
	app := uuid.MustParse("00000000-0000-4000-c000-000000000000")
	event := ulid.MustParse("01HF7YAT000000000000000002")
	key := util.XXHash(fn.String()) + "-" + util.XXHash("external/<>&\u2028-id")
	md := sv2.Metadata{ID: sv2.ID{RunID: run, FunctionID: fn, Tenant: sv2.Tenant{AccountID: account, EnvID: env, AppID: app}}, Config: sv2.Config{FunctionVersion: 1, Idempotency: key, EventIDs: []ulid.ULID{event}}}
	zero := int64(0)
	md.Config.PriorityFactor = &zero
	sv2.InitConfig(&md.Config)
	carrier := `{"ctx":{"sid":"2222222222222222","traceparent":"00-33333333333333333333333333333333-2222222222222222-01"},"ts":"0001-01-01T00:00:00Z"}`
	now := time.UnixMilli(1700000000100)
	max := 4
	vectors := []any{}
	kg := rs.NewQueueClient(nil, "queue").KeyGenerator()
	for _, op := range []string{"first", "matrix", "self", "second", "<>&/\u2028", "error-step", "other-step", "raw", strings.Repeat("a",1024)} {
		job := md.IdempotencyKey() + "-" + op + "-failure"
		q := queue.QueueItem{ID: queue.HashID(ctx, job), AtMS: now.UnixMilli(), WallTimeMS: now.UnixMilli(), FunctionID: fn, WorkspaceID: env, GenerationID: 1, EnqueuedAt: now.UnixMilli(), Data: queue.Item{JobID: &job, WorkspaceID: env, GroupID: "11111111-1111-4111-8111-111111111111", Kind: queue.KindEdgeError, Identifier: sv2.V1FromMetadata(md), Attempt: 0, MaxAttempts: &max, Payload: queue.PayloadEdge{Edge: inngest.Edge{Incoming: "step", Outgoing: op}}, Metadata: map[string]any{"user-otel-ctx": carrier}, PriorityFactor: &zero}}
		raw, err := json.Marshal(q)
		if err != nil {
			panic(err)
		}
		start := q
		start.Data.Kind = queue.KindStart
		vectors = append(vectors, map[string]any{"opcode": op, "metadata_key": key, "job_id": job, "id": q.ID, "raw": string(raw), "score": q.Score(now), "predecessor_backlog": kg.BacklogSet(queue.ItemBacklog(ctx, start).BacklogID), "successor_backlog": kg.BacklogSet(queue.ItemBacklog(ctx, q).BacklogID), "normalize": kg.PartitionNormalizeSet(fn.String()), "peek": kg.QueueItemEarliestPeekTime(q.ID), "seen": kg.Idempotency(q.ID)})
	}
	cases := []any{}
	for _, c := range []struct{ Name, Raw string }{{"numbers", ` {"n":9007199254740993,"large":1e9999,"neg":-0,"same":1.00,"same":1E+03} `}, {"escapes", ` {"s":"<>&\u2028\u2029\/\ud800","a":"\u0061","a":"a"} `}, {"null", `null`}, {"depth9998", strings.Repeat("[",9998)+"0"+strings.Repeat("]",9998)}, {"depth9999", strings.Repeat("[", 9999) + "0" + strings.Repeat("]", 9999)}, {"depth10000", strings.Repeat("[", 10000) + "0" + strings.Repeat("]", 10000)}, {"output64k", `"` + strings.Repeat("a", 65525) + `"`}, {"output64kplus1", `"` + strings.Repeat("a", 65526) + `"`}} {
		op := state.GeneratorOpcode{Op: enums.OpcodeStepFailed, ID: "raw", Error: &state.UserError{Name: "Error", Message: "raw", Data: json.RawMessage(c.Raw)}}
		out, err := op.Output()
		msg := ""
		if err != nil {
			msg = err.Error()
		}
		cases = append(cases, map[string]any{"name": c.Name, "data": c.Raw, "output": out, "error": msg})
	}

    empty := state.GeneratorOpcode{Op: enums.OpcodeStepFailed, ID: "raw", Error: &state.UserError{Name:"Error", Message:"raw", Data:json.RawMessage(`""`)}}
    overhead, err := empty.Output(); if err != nil { panic(err) }
    for _, delta := range []int{0,1} {
        raw := `"` + strings.Repeat("a",65536-len(overhead)+delta) + `"`
        op := empty; op.Error=&state.UserError{Name:"Error",Message:"raw",Data:json.RawMessage(raw)}
        out,err:=op.Output(); if err!=nil {panic(err)}
        cases=append(cases,map[string]any{"name":fmt.Sprintf("error-limit-%d",delta),"data":raw,"output":out,"error":""})
    }
    zeroError:=state.GeneratorOpcode{Op:enums.OpcodeStepFailed,ID:"raw",Error:&state.UserError{}}
    zeroOut,err:=zeroError.Output(); if err!=nil{panic(err)}
    cases=append(cases,map[string]any{"name":"empty-fields","error_object":"{}","output":zeroOut,"error":""})

    escapedKeys := `{"\u006e\u006f\u0052\u0065\u0074\u0072\u0079":true}`
    var escaped state.UserError
    if err:=json.Unmarshal([]byte(escapedKeys),&escaped);err!=nil{panic(err)}
    escapedOp:=state.GeneratorOpcode{Op:enums.OpcodeStepFailed,ID:"raw",Error:&escaped}
    escapedOut,err:=escapedOp.Output();if err!=nil{panic(err)}
    cases=append(cases,map[string]any{"name":"escaped-field-keys","error_object":escapedKeys,"output":escapedOut,"error":""})
    b, err := json.MarshalIndent(map[string]any{"go_version": "1.26.4", "queue": vectors, "raw_cases": cases}, "", "  ")
	if err != nil {
		panic(err)
	}
	fmt.Fprintln(os.Stdout, string(b))
}
