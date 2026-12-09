//go:build ignore

// Temporary migration oracle: remove with the remaining first-party Go tooling
// when the zero-Go repository gate is reached.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/gosimple/slug"
	"github.com/inngest/inngest/pkg/inngest"
	"github.com/inngest/inngest/pkg/sdk"
	"github.com/inngest/inngest/pkg/util"
)

func main() {
	if len(os.Args) != 2 {
		fatal("usage: m1_go_function_config_check <descriptor.json>")
	}
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		fatal("read descriptor: %v", err)
	}
	var snapshot struct {
		App struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			URL  string `json:"url"`
		} `json:"app"`
		AppID        string          `json:"app_id"`
		Function     json.RawMessage `json:"function"`
		Registration json.RawMessage `json:"registration"`
	}
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		fatal("decode service readback snapshot: %v", err)
	}
	var function inngest.Function
	if err := json.Unmarshal(snapshot.Function, &function); err != nil {
		fatal("decode with Go inngest.Function: %v", err)
	}
	registration, err := sdk.FromReadCloser(io.NopCloser(strings.NewReader(string(snapshot.Registration))), sdk.FromReadCloserOpts{})
	if err != nil || len(registration.Functions) != 1 {
		fatal("decode actual SDK registration: %v", err)
	}
	wantFunction, err := registration.Functions[0].Function()
	if err != nil {
		fatal("convert actual SDK registration: %v", err)
	}
	if err := function.Validate(context.Background()); err != nil {
		fatal("Go function validation failed: %v", err)
	}
	wantID := function.DeterministicUUID()
	if function.ID != wantID {
		fatal("function id is not Go-deterministic: got=%s want=%s", function.ID, wantID)
	}
	if function.FunctionVersion != 1 || function.Slug != slug.Make("Hello World") {
		fatal("unexpected function identity/version: version=%d slug=%q", function.FunctionVersion, function.Slug)
	}
	if function.Name != "Hello World" || len(function.Triggers) != 1 || function.Triggers[0].Event != "test/event" {
		fatal("unexpected function name or trigger: %+v", function)
	}
	wantStepURI := util.NormalizeAppURL("http://127.0.0.1:3000/api/inngest?probe=1", false)
	if len(function.Steps) != 1 || function.Steps[0].URI != wantStepURI {
		fatal("unexpected canonical step: %+v", function.Steps)
	}
	wantAppURL := util.NormalizeAppURL("http://127.0.0.1:3000/api/inngest", false)
	if snapshot.App.URL != wantAppURL {
		fatal("app URL is not Go-normalized: got=%q want=%q", snapshot.App.URL, wantAppURL)
	}
	if snapshot.App.Name != "m1-live-smoke" || registration.AppName != snapshot.App.Name {
		fatal("unexpected fixture app identity: %q", snapshot.App.Name)
	}
	wantAppID := inngest.DeterministicAppUUID(snapshot.App.Name).String()
	if snapshot.App.ID != wantAppID || snapshot.AppID != wantAppID {
		fatal("app ID is not Go-deterministic: readback=%s reply=%s want=%s", snapshot.App.ID, snapshot.AppID, wantAppID)
	}
	if function.Steps[0].Retries == nil || *function.Steps[0].Retries != 3 {
		fatal("unexpected retry count: %+v", function.Steps[0].Retries)
	}
	if function.RateLimit == nil || function.RateLimit.Limit != 1 ||
		wantFunction.RateLimit == nil || function.RateLimit.Period != wantFunction.RateLimit.Period ||
		function.RateLimit.Key == nil || *function.RateLimit.Key != "event.data.id" {
		fatal("unexpected SDK idempotency conversion: %+v", function.RateLimit)
	}
	if function.Priority != nil || function.Timeouts != nil || function.Concurrency != nil ||
		function.Debounce != nil || function.Checkpoint != nil || function.EventBatch != nil ||
		function.Throttle != nil || len(function.Cancel) != 0 || function.Singleton != nil {
		fatal("unsupported M1 execution options were persisted")
	}
	checkURLNormalization()
	fmt.Println("Go inngest.Function readback passed")
}

func checkURLNormalization() {
	for raw, want := range map[string]string{
		"http://127.0.0.1/api":                  "http://127.0.0.1/api",
		"http://localhost:3000":                 "http://localhost:3000",
		"http://EXAMPLE.com:80?z=2&probe=x&a=1": "http://EXAMPLE.com?a=1&z=2",
		"http://127.0.0.1:3000/api?probe=1":     "http://localhost:3000/api",
	} {
		if got := util.NormalizeAppURL(raw, false); got != want {
			fatal("unexpected Go URL normalization for %q: got=%q want=%q", raw, got, want)
		}
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
