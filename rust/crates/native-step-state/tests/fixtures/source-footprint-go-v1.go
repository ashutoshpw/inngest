//go:build ignore

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/inngest/inngest/pkg/event"
	"github.com/inngest/inngest/pkg/execution/queue"
	"strings"
)

func main() {
	cases := []struct {
		Name, ID string
		Data     map[string]any
		Admit    bool
	}{
		{"plain_control", "plain", map[string]any{"v": strings.Repeat("x", 60000)}, true},
		{"html_data_43000", "h43", map[string]any{"v": strings.Repeat("<", 43000)}, true},
		{"html_data_44000", "h44", map[string]any{"v": strings.Repeat("<", 44000)}, false},
		{"html_id_15000", strings.Repeat("<", 15000), map[string]any{}, false},
		{"html_id_30000", strings.Repeat(">", 30000), map[string]any{}, false},
		{"numeric_normalization", "numbers", map[string]any{"v": make([]float64, 9000)}, true},
		{"bulk_boundary_in", "h44", map[string]any{"v": strings.Repeat("<", 43678)}, true},
		{"bulk_boundary_out", "h44", map[string]any{"v": strings.Repeat("<", 43679)}, false},
		{"html_id_control", strings.Repeat("<", 9000), map[string]any{}, true},
		{"unicode_escape_control", "unicode", map[string]any{"<>&\u2028\u2029": "<>&\u2028\u2029/\n\t\\\""}, true},
	}
	out := []any{}
	for _, c := range cases {
		if c.Name == "numeric_normalization" {
			n := make([]float64, 9000)
			for i := range n {
				n[i] = 1e-6
			}
			c.Data["v"] = n
		}
		e := event.Event{ID: c.ID, Name: "prepare/event", Data: c.Data, Timestamp: 1700000000000}
		b, err := json.Marshal([]event.Event{e})
		if err != nil {
			panic(err)
		}
		out = append(out, map[string]any{"name": c.Name, "events_bytes": len(b), "go_valid": e.Validate(context.Background()) == nil, "native_admitted": c.Admit})
	}
	var q queue.QueueItem
	err := json.Unmarshal([]byte(`{"genID":1.0}`), &q)
	raw, _ := json.Marshal(json.RawMessage(`{"x":1.0,"y":1e-6,"html":"<>&\u2028"}`))
	b, _ := json.MarshalIndent(map[string]any{"cases": out, "queue_decimal_generation_error": fmt.Sprint(err), "raw_scalar": string(raw)}, "", "  ")
	fmt.Println(string(b))
}
