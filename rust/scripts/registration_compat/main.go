//go:build ignore

// Regenerate literal Rust registration fixtures using the production Go owners.
// From the repository root: go run ./rust/scripts/registration_compat/main.go
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/inngest/inngest/pkg/sdk"
)

type testCase struct {
	Label     string          `json:"label"`
	Request   json.RawMessage `json:"request"`
	Rejection string          `json:"rejection,omitempty"`
}

type expectedFunction struct {
	Name     string `json:"name"`
	Slug     string `json:"slug"`
	ID       string `json:"id"`
	URI      string `json:"uri"`
	Retries  *int   `json:"retries"`
	Triggers int    `json:"triggers"`
}

type result struct {
	testCase
	AppURL   string            `json:"app_url,omitempty"`
	Function *expectedFunction `json:"function,omitempty"`
	GoError  string            `json:"go_error,omitempty"`
}

func evaluate(c testCase) (r result) {
	r.testCase = c
	defer func() {
		if p := recover(); p != nil {
			r.GoError = fmt.Sprint("panic: ", p)
		}
		if c.Rejection == "" && r.GoError != "" {
			panic(c.Label + ": " + r.GoError)
		}
	}()
	req, err := sdk.FromReadCloser(io.NopCloser(strings.NewReader(string(c.Request))), sdk.FromReadCloserOpts{})
	if err != nil {
		r.GoError = err.Error()
		return
	}
	r.AppURL = req.URL
	f, err := req.Functions[0].Function()
	if err != nil {
		r.GoError = err.Error()
		return
	}
	if err = f.Validate(context.Background()); err != nil {
		r.GoError = err.Error()
		return
	}
	r.Function = &expectedFunction{Name: f.Name, Slug: f.GetSlug(), ID: f.DeterministicUUID().String(), URI: f.Steps[0].URI, Retries: f.Steps[0].Retries, Triggers: len(f.Triggers)}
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
	var out []result
	for _, c := range cases {
		out = append(out, evaluate(c))
	}
	file, err := os.Create(dir + "fixtures.json")
	if err != nil {
		panic(err)
	}
	defer file.Close()
	fmt.Fprintln(file, "[")
	for i, r := range out {
		raw, err = json.Marshal(r)
		if err != nil {
			panic(err)
		}
		comma := ","
		if i == len(out)-1 {
			comma = ""
		}
		fmt.Fprintf(file, "  %s%s\n", raw, comma)
	}
	fmt.Fprintln(file, "]")
	fmt.Println("wrote", len(out), "Go-owned registration fixtures")
}
