//go:build ignore

// Regenerate literal Rust registration fixtures using the production Go owners.
// From the repository root: go run ./rust/scripts/registration_compat/main.go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/inngest/inngest/pkg/registration"
	"github.com/inngest/inngest/pkg/sdk"
	"github.com/inngest/inngest/pkg/syscode"
)

type testCase struct {
	Label   string          `json:"label"`
	Request json.RawMessage `json:"request,omitempty"`
	// Body, when present, is sent as is instead of Request.
	Body *string `json:"body,omitempty"`
}

type result struct {
	testCase
	AppName string `json:"app_name,omitempty"`
	AppURL  string `json:"app_url,omitempty"`
	// Functions are the stored inngest.Function values.
	Functions []json.RawMessage `json:"functions,omitempty"`
	GoError   string            `json:"go_error,omitempty"`
	// Errors counts the failures of an invalid-function reply.
	Errors int `json:"errors,omitempty"`
}

func evaluate(c testCase) (r result) {
	r.testCase = c
	body := string(c.Request)
	if c.Body != nil {
		body, r.Request = *c.Body, nil
	}
	// The dev server recovers a panic into a 500: the request is refused.
	defer func() {
		if p := recover(); p != nil {
			r = result{testCase: r.testCase, GoError: fmt.Sprint("panic: ", p)}
		}
	}()
	req, err := sdk.FromReadCloser(io.NopCloser(strings.NewReader(body)), sdk.FromReadCloserOpts{})
	if err != nil {
		r.GoError = err.Error()
		return
	}
	// devapi.register
	if req.AppName == "" {
		r.GoError = "App ID required"
		return
	}
	processed, err := registration.ProcessFunctions(context.Background(), req, registration.ProcessOpts{UseDeterministicIDs: true})
	if err != nil && err != sdk.ErrNoFunctions {
		r.GoError = err.Error()
		var coded *syscode.Error
		if errors.As(err, &coded) {
			if data, ok := coded.Data.(syscode.DataMultiErr); ok {
				r.GoError = data.Errors[0].Message
				r.Errors = len(data.Errors)
			}
		}
		return
	}
	r.AppName, r.AppURL = req.AppName, req.URL
	for _, f := range processed.Functions {
		byt, err := json.Marshal(f.Function)
		if err != nil {
			panic(err)
		}
		r.Functions = append(r.Functions, byt)
	}
	return
}

func main() {
	const dir = "rust/scripts/registration_compat/"
	raw, err := os.ReadFile(dir + "cases.json")
	if err != nil {
		panic(err)
	}
	var cases []testCase
	if err = json.Unmarshal(raw, &cases); err != nil {
		panic(err)
	}
	file, err := os.Create(dir + "fixtures.json")
	if err != nil {
		panic(err)
	}
	defer file.Close()
	fmt.Fprintln(file, "[")
	for i, c := range cases {
		raw, err = json.Marshal(evaluate(c))
		if err != nil {
			panic(err)
		}
		comma := ","
		if i == len(cases)-1 {
			comma = ""
		}
		fmt.Fprintf(file, "  %s%s\n", raw, comma)
	}
	fmt.Fprintln(file, "]")
	fmt.Println("wrote", len(cases), "Go-owned registration fixtures")
}
