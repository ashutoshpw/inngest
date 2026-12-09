//go:build ignore

// One-shot independent oracle: actual repository Go key generator, Event.Validate,
// QueuePartition decoder, and unmodified new.lua on isolated Valkey. Not a build dependency.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"strconv"

	"github.com/google/uuid"
	"github.com/inngest/inngest/pkg/event"
	"github.com/inngest/inngest/pkg/execution/queue"
	"github.com/inngest/inngest/pkg/execution/state"
	rs "github.com/inngest/inngest/pkg/execution/state/redis_state"
	"github.com/oklog/ulid/v2"
	"github.com/redis/rueidis"
)

func main() {
	ctx := context.Background()
	c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{os.Args[1]}, Password: os.Args[2], DisableCache: true})
	if err != nil {
		panic(err)
	}
	defer c.Close()
	run := ulid.MustParse("01HF7YAT000000000000000001")
	fn := uuid.MustParse("00000000-0000-0000-0000-000000000001")
	ident := state.Identifier{RunID: run, WorkflowID: fn}
	kg := rs.NewFunctionRunStateClient(c, rs.NewUnshardedClient(c, "estate", "queue"), "estate", nil).KeyGenerator()
	stamps := []int64{0, 315532799999, 315532800000, 1700000000000, 4102444800000, 4102444800001, 100000000000000}
	validations := []map[string]any{}
	for _, ts := range stamps {
		err := (event.Event{Name: "test/schedule", Timestamp: ts}).Validate(ctx)
		message := ""
		if err != nil {
			message = err.Error()
		}
		validations = append(validations, map[string]any{"ts": ts, "accepted": err == nil, "error": message})
	}
	// Across the entire native admitted schedule range: decimal/exponent boundary,
	// 14-significant-digit rounding on either side of ties, and the largest exact int.
	schat := []map[string]any{}
	lua, err := os.ReadFile("pkg/execution/state/redis_state/lua/new.lua")
	if err != nil {
		panic(err)
	}
	times := []int64{1700000000000, 4102444800000, 99999999999999, 100000000000000, 100000000000001, 100000000000009, 123456789012345, 123456789012355, 999999999999994, 999999999999995, 999999999999999, 9007199254740990, 9007199254740991}
	random := rand.New(rand.NewSource(20261028))
	for i := 0; i < 32; i++ {
		times = append(times, 1700000000000+random.Int63n((1<<53)-1700000000000))
	}
	for _, ts := range times {
		if err := c.Do(ctx, c.B().Del().Key("oracle:metadata", "oracle:events").Build()).Error(); err != nil {
			panic(err)
		}
		meta := fmt.Sprintf(`{"schat":%d}`, ts)
		if err := c.Do(ctx, c.B().Eval().Script(string(lua)).Numkeys(5).Key("oracle:events", "oracle:metadata", "oracle:actions", "oracle:stack", "oracle:inputs").Arg("[]", meta, "", "").Build()).Error(); err != nil {
			panic(err)
		}
		v, err := c.Do(ctx, c.B().Hget().Key("oracle:metadata").Field("schat").Build()).ToString()
		if err != nil {
			panic(err)
		}
		schat = append(schat, map[string]any{"ts": ts, "schat": v})
	}
	base := `{"id":"` + fn.String() + `","wid":"` + fn.String() + `","aID":"00000000-0000-4000-a000-000000000000","last":0,"forceAtMS":0`
	parts := []map[string]any{}
	for _, test := range []struct {
		suffix      string
		unsupported bool
	}{
		{`}`, false},
		{`,"leaseID":"broken"}`, false},
		{`,"leaseID":"8ZZZZZZZZZZZZZZZZZZZZZZZZZ"}`, false},
		{`,"leaseID":"01HF7YAT000000000000000002"}`, false},
		{`,"leaseID":"00000000000000000000000000"}`, false},
		{`,"leaseID":"7ZZZZZZZZZZZZZZZZZZZZZZZZZ"}`, false},
		{`,"leaseID":null}`, false},
		{`,"leaseID":17}`, false},
		{`,"leaseID":true}`, false},
		{`,"leaseID":{}}`, false},
		{`,"last":0.5}`, false},
		{`,"last":9223372036854775808}`, false},
		{`,"last":-1}`, false},
		{`,"last":9007199254740991}`, false},
		{`,"last":9223372036854775807}`, true},
		{`,"last":-9223372036854775808}`, true},
		{`,"forceAtMS":-1}`, false},
		{`,"forceAtMS":9007199254740991}`, false},
		{`,"forceAtMS":9007199254740992}`, true},
		{`,"forceAtMS":"0"}`, false},
		{`,"forceAtMS":0.5}`, false},
		{`,"wsID":"broken"}`, false},
		{`,"wsID":"00000000-0000-4000-b000-000000000000"}`, false},
		{`,"wsID":null}`, false},
		{`,"wsID":"00000000-0000-4000-b000-000000000001"}`, true},
		{`,"queue":17}`, false},
		{`,"queue":""}`, false},
		{`,"queue":null}`, false},
		{`,"queue":"system"}`, true},
		{`,"unknown":1}`, true},
	} {
		raw := base + test.suffix
		var p queue.QueuePartition
		err := json.Unmarshal([]byte(raw), &p)
		// Explicit native profile exclusions, independently stated input facts. Go
		// accepts full int64/system/other-env partitions beyond this inactive kernel.
		parts = append(parts, map[string]any{"raw": raw, "go_accepted": err == nil, "native_admitted": err == nil && !test.unsupported})
	}

	json.NewEncoder(os.Stdout).Encode(map[string]any{"action_inputs": kg.ActionInputs(ctx, true, ident), "event_validation": validations, "schedule_metadata": schat, "partitions": parts, "go_version": "1.26.4", "max_exact_ms": strconv.FormatInt((1<<53)-1, 10)})
}
