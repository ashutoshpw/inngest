package golang

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/99designs/gqlgen/graphql"
	"github.com/inngest/inngest/pkg/coreapi/graph/models"
	testclient "github.com/inngest/inngest/tests/client"
	"github.com/inngest/inngestgo"
	"github.com/inngest/inngestgo/step"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
)

type r118CallRecorder struct {
	mu        sync.Mutex
	latencies []float64
	errors    int
	retries   int
	requests  int
}

type r118RequestContext struct {
	RunID   string `json:"run_id"`
	Attempt int    `json:"attempt"`
}

type r118RequestEnvelope struct {
	Context r118RequestContext `json:"ctx"`
}

type r118StatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *r118StatusWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *r118StatusWriter) Write(body []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(body)
}

func (w *r118StatusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (r *r118CallRecorder) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		started := time.Now()
		var envelope r118RequestEnvelope
		if req.Body != nil {
			body, err := io.ReadAll(req.Body)
			if err == nil {
				_ = json.Unmarshal(body, &envelope)
				req.Body = io.NopCloser(bytes.NewReader(body))
			}
		}
		status := &r118StatusWriter{ResponseWriter: w}
		next.ServeHTTP(status, req)
		code := status.status
		if code == 0 {
			code = http.StatusOK
		}
		r.mu.Lock()
		r.requests++
		r.latencies = append(r.latencies, float64(time.Since(started).Microseconds())/1000)
		if code >= http.StatusBadRequest {
			r.errors++
		}
		if envelope.Context.Attempt > 0 {
			r.retries++
		}
		r.mu.Unlock()
	})
}

type r118BenchReport struct {
	SchemaVersion          int       `json:"schema_version"`
	Seed                   string    `json:"seed"`
	InputSHA256            string    `json:"input_sha256"`
	RequestedRuns          int       `json:"requested_runs"`
	WarmupRuns             int       `json:"warmup_runs"`
	CompletedRuns          int       `json:"completed_runs"`
	CompletedSteps         int       `json:"completed_steps"`
	StepBodyCalls          int64     `json:"step_body_calls"`
	StepTraceRows          int       `json:"step_trace_rows"`
	StepTraceSiblingGroups int       `json:"step_trace_sibling_groups"`
	StepOutputChecks       int       `json:"step_output_checks"`
	CompletedStepKeys      []string  `json:"completed_step_keys"`
	StepOutputSHA256       string    `json:"step_output_sha256"`
	WorkerCount            int       `json:"worker_count"`
	SendConcurrency        int       `json:"send_concurrency"`
	SDKRequests            int       `json:"sdk_requests"`
	SDKErrors              int       `json:"sdk_errors"`
	RetryRequests          int       `json:"retry_requests"`
	Errors                 int       `json:"errors"`
	WallMilliseconds       float64   `json:"wall_milliseconds"`
	RunsPerSecond          float64   `json:"runs_per_second"`
	StepsPerSecond         float64   `json:"steps_per_second"`
	RunE2ELatencyMS        []float64 `json:"run_e2e_latency_ms"`
	SDKCallLatencyMS       []float64 `json:"sdk_call_latency_ms"`
	RunP50MS               float64   `json:"run_p50_ms"`
	RunP95MS               float64   `json:"run_p95_ms"`
	RunP99MS               float64   `json:"run_p99_ms"`
	SDKP50MS               float64   `json:"sdk_p50_ms"`
	SDKP95MS               float64   `json:"sdk_p95_ms"`
	SDKP99MS               float64   `json:"sdk_p99_ms"`
}

// TestR118ComparableWorkload is a fixed Go SDK workload used by the R118
// runner against both the Go and Rust service processes. It is skipped in the
// ordinary Go integration suite unless explicitly enabled by that runner.
func TestR118ComparableWorkload(t *testing.T) {
	if os.Getenv("R118_BENCH") != "1" {
		t.Skip("set R118_BENCH=1 to run the comparison workload")
	}
	ctx := context.Background()
	seed := os.Getenv("R118_SEED")
	if seed == "" {
		seed = "inngest-r118-v1"
	}
	runs := r118PositiveEnv(t, "R118_RUNS", 4, 10000)
	warmupRuns := r118PositiveEnv(t, "R118_WARMUP_RUNS", 2, 1000)
	sendConcurrency := r118PositiveEnv(t, "R118_SEND_CONCURRENCY", 2, 256)
	workerCount := r118PositiveEnv(t, "R118_WORKERS", 8, 10000)

	var stepBodies atomic.Int64
	var warmupStepBodies atomic.Int64
	var completedInSDK atomic.Int64
	var handlerErrors atomic.Int64
	var runIDs sync.Map
	var warmupRunIDs sync.Map
	var sentAt = make([]time.Time, runs)
	var sentAtMu sync.Mutex
	completed := make(chan int, runs)
	warmupCompleted := make(chan int, warmupRuns)
	recorder := &r118CallRecorder{}

	client, server, registerFuncs := NewSDKHandler(t, "r118-comparison")
	server.Handler = recorder.wrap(server.Handler)
	_, err := inngestgo.CreateFunction(
		client,
		inngestgo.FunctionOpts{ID: "r118-workload"},
		inngestgo.EventTrigger("r118/workload", nil),
		func(ctx context.Context, input inngestgo.Input[map[string]any]) (any, error) {
			seq, ok := r118Sequence(input.Event.Data["seq"])
			if !ok || seq < 0 || seq >= runs+warmupRuns {
				handlerErrors.Add(1)
				return nil, fmt.Errorf("invalid R118 event sequence: %#v", input.Event.Data["seq"])
			}
			isWarmup := seq >= runs
			if isWarmup {
				warmupRunIDs.Store(seq, input.InputCtx.RunID)
			} else {
				runIDs.Store(seq, input.InputCtx.RunID)
			}
			stepResult, err := step.Run(ctx, "persist-one", func(context.Context) (any, error) {
				if isWarmup {
					warmupStepBodies.Add(1)
				} else {
					stepBodies.Add(1)
				}
				return map[string]any{"seq": seq, "result": "fixed"}, nil
			})
			if err != nil {
				handlerErrors.Add(1)
				return nil, err
			}
			if isWarmup {
				warmupCompleted <- seq
			} else {
				completedInSDK.Add(1)
				completed <- seq
			}
			return stepResult, nil
		},
	)
	require.NoError(t, err)
	registerFuncs()

	inputHash := sha256.New()
	events := make([]inngestgo.Event, runs)
	for seq := 0; seq < runs; seq++ {
		eventID := r118EventID(seed, seq)
		events[seq] = inngestgo.Event{
			ID:   &eventID,
			Name: "r118/workload",
			Data: map[string]any{"seed": seed, "seq": seq},
		}
		encoded, err := json.Marshal(events[seq])
		require.NoError(t, err)
		inputHash.Write(encoded)
		inputHash.Write([]byte("\n"))
	}

	api := testclient.New(t)
	warmupSeen := make(map[int]struct{}, warmupRuns)
	for index := 0; index < warmupRuns; index++ {
		seq := runs + index
		eventID := r118EventID(seed, seq)
		event := inngestgo.Event{
			ID:   &eventID,
			Name: "r118/workload",
			Data: map[string]any{"seed": seed, "seq": seq},
		}
		_, err := client.Send(ctx, event)
		require.NoError(t, err)
	}
	for len(warmupSeen) < warmupRuns {
		select {
		case seq := <-warmupCompleted:
			if _, duplicate := warmupSeen[seq]; duplicate {
				handlerErrors.Add(1)
				t.Fatalf("R118 warmup sequence %d completed more than once in the SDK", seq)
			}
			warmupSeen[seq] = struct{}{}
		case <-time.After(60 * time.Second):
			t.Fatalf("timed out waiting for %d warmup SDK completions; observed %d", warmupRuns, len(warmupSeen))
		}
	}
	require.EqualValues(t, warmupRuns, warmupStepBodies.Load(), "each warmup step body should execute once")
	for seq := runs; seq < runs+warmupRuns; seq++ {
		value, ok := warmupRunIDs.Load(seq)
		require.Truef(t, ok, "no warmup run ID captured for sequence %d", seq)
		runID := value.(string)
		warmupTrace := api.WaitForRunTraces(ctx, t, &runID, testclient.WaitForRunTracesOptions{
			Status:         models.FunctionStatusCompleted,
			Timeout:        30 * time.Second,
			Interval:       50 * time.Millisecond,
			ChildSpanCount: 1,
		})
		require.NotNil(t, warmupTrace.Trace)
		matchedOutput := false
		for _, span := range r118TraceSpans(t, api, ctx, runID) {
			if span.StepOp != models.StepOpRun.String() || span.Status != models.RunTraceSpanStatusCompleted.String() || span.OutputID == "" {
				continue
			}
			output := api.RunSpanOutput(ctx, span.OutputID)
			require.NotNil(t, output)
			require.NotNil(t, output.Data)
			_ = r118CanonicalOutput(t, *output.Data, seq)
			matchedOutput = true
		}
		require.Truef(t, matchedOutput, "warmup run %s has no completed step output", runID)
	}
	recorder.mu.Lock()
	warmupSDKRequests, warmupSDKErrors, warmupRetries := recorder.requests, recorder.errors, recorder.retries
	recorder.latencies = nil
	recorder.errors = 0
	recorder.retries = 0
	recorder.requests = 0
	recorder.mu.Unlock()
	require.Greater(t, warmupSDKRequests, 0, "warmup runs made no SDK requests")
	require.Zero(t, warmupSDKErrors, "warmup runs had failed SDK requests")
	require.Zero(t, warmupRetries, "warmup runs retried SDK requests")
	r118WriteTiming(t, "started")
	started := time.Now()
	sendJobs := make(chan int)
	sendErrors := make(chan error, runs)
	var senders sync.WaitGroup
	for worker := 0; worker < sendConcurrency && worker < runs; worker++ {
		senders.Add(1)
		go func() {
			defer senders.Done()
			for seq := range sendJobs {
				sentAtMu.Lock()
				sentAt[seq] = time.Now()
				sentAtMu.Unlock()
				if _, err := client.Send(ctx, events[seq]); err != nil {
					sendErrors <- err
				}
			}
		}()
	}
	for seq := range events {
		sendJobs <- seq
	}
	close(sendJobs)
	senders.Wait()
	close(sendErrors)
	for err := range sendErrors {
		require.NoError(t, err)
	}

	completionTimes := make([]time.Time, runs)
	completionErrors := make(chan error, runs)
	completionJobs := make(chan int)
	completionWorkers := sendConcurrency
	if completionWorkers > runs {
		completionWorkers = runs
	}
	var completionWG sync.WaitGroup
	for worker := 0; worker < completionWorkers; worker++ {
		completionWG.Add(1)
		go func() {
			defer completionWG.Done()
			for seq := range completionJobs {
				runID, err := r118WaitForRunID(&runIDs, seq, 60*time.Second)
				if err != nil {
					completionErrors <- err
					continue
				}
				completedAt, err := r118WaitForRunCompletion(ctx, http.DefaultClient, runID, 60*time.Second)
				if err != nil {
					completionErrors <- fmt.Errorf("sequence %d, run %s: %w", seq, runID, err)
					continue
				}
				completionTimes[seq] = completedAt
			}
		}()
	}
	go func() {
		for seq := 0; seq < runs; seq++ {
			completionJobs <- seq
		}
		close(completionJobs)
	}()

	seen := make(map[int]struct{}, runs)
	for len(seen) < runs {
		select {
		case seq := <-completed:
			if _, duplicate := seen[seq]; duplicate {
				handlerErrors.Add(1)
				t.Fatalf("R118 run sequence %d completed more than once in the SDK", seq)
			}
			seen[seq] = struct{}{}
		case <-time.After(60 * time.Second):
			t.Fatalf("timed out waiting for %d SDK completions; observed %d", runs, len(seen))
		}
	}
	completionWG.Wait()
	close(completionErrors)
	for err := range completionErrors {
		require.NoError(t, err)
	}
	require.EqualValues(t, runs, stepBodies.Load(), "each run should execute one step body")
	require.EqualValues(t, runs, completedInSDK.Load())
	require.Zero(t, handlerErrors.Load())

	runLatencies := make([]float64, 0, runs)
	completedRuns := 0
	var latestCompletion time.Time
	for seq := 0; seq < runs; seq++ {
		require.Falsef(t, completionTimes[seq].IsZero(), "run sequence %d has no service completion timestamp", seq)
		runLatencies = append(runLatencies, float64(completionTimes[seq].Sub(sentAt[seq]).Microseconds())/1000)
		if completionTimes[seq].After(latestCompletion) {
			latestCompletion = completionTimes[seq]
		}
		completedRuns++
	}
	wall := latestCompletion.Sub(started)
	require.Greater(t, wall, time.Duration(0), "latest service completion must follow benchmark start")
	r118WriteTiming(t, "finished")

	completedStepKeys := make([]string, 0, runs)
	stepTraceRows := 0
	stepTraceSiblingGroups := 0
	stepOutputChecks := 0
	outputHash := sha256.New()
	uniqueRunIDs := make(map[string]struct{}, runs)
	for seq := 0; seq < runs; seq++ {
		value, ok := runIDs.Load(seq)
		require.Truef(t, ok, "no run ID captured for sequence %d", seq)
		runID := value.(string)
		if _, duplicate := uniqueRunIDs[runID]; duplicate {
			t.Fatalf("multiple input sequences mapped to run ID %s", runID)
		}
		uniqueRunIDs[runID] = struct{}{}
		spans := r118TraceSpans(t, api, ctx, runID)
		stepRowsByID := make(map[string][]r118TraceSpan, 1)
		logicalSteps := make(map[string][]string, 1)
		for _, span := range spans {
			if span.StepOp != models.StepOpRun.String() {
				continue
			}
			require.NotEmptyf(t, span.StepID, "run %s has a StepRun row without a step ID: %+v", runID, span)
			require.Equalf(t, models.RunTraceSpanStatusCompleted.String(), span.Status, "run %s has a non-completed StepRun row: %+v", runID, span)
			require.NotEmptyf(t, span.OutputID, "run %s has a completed StepRun row without an output ID: %+v", runID, span)
			stepTraceRows++
			stepRowsByID[span.StepID] = append(stepRowsByID[span.StepID], span)
			logicalSteps[span.StepID] = append(logicalSteps[span.StepID], span.OutputID)
		}
		require.Equalf(t, 1, len(stepRowsByID), "run %s should expose one actual StepRun identity by stepID; spans: %+v", runID, spans)
		require.Equalf(t, 1, len(logicalSteps), "run %s should expose one completed logical StepRun by stepID; spans: %+v", runID, spans)
		stepID, outputIDs := firstR118Step(logicalSteps)
		parentCounts := make(map[string]int)
		for _, span := range stepRowsByID[stepID] {
			parentCounts[span.ParentSpanID]++
		}
		for _, count := range parentCounts {
			if count > 1 {
				stepTraceSiblingGroups++
				break
			}
		}
		var logicalOutput string
		for _, outputID := range outputIDs {
			output := api.RunSpanOutput(ctx, outputID)
			require.NotNil(t, output)
			require.NotNil(t, output.Data, "run %s step %s output %s has no data", runID, stepID, outputID)
			canonical := r118CanonicalOutput(t, *output.Data, seq)
			if logicalOutput == "" {
				logicalOutput = canonical
			} else {
				require.Equalf(t, logicalOutput, canonical, "one logical step %s has different physical span outputs", stepID)
			}
			stepOutputChecks++
		}
		require.NotEmptyf(t, outputIDs, "run %s step %s has no validated output ID", runID, stepID)
		_, err := fmt.Fprintf(outputHash, "%d\x00%s\x00%s\n", seq, stepID, logicalOutput)
		require.NoError(t, err)
		completedStepKeys = append(completedStepKeys, fmt.Sprintf("%s/%s", runID, stepID))
	}
	sort.Strings(completedStepKeys)
	require.Equal(t, runs, len(completedStepKeys), "each input sequence must map to one unique run/step identity")
	recorder.mu.Lock()
	sdkLatencies := append([]float64(nil), recorder.latencies...)
	sdkRequests, sdkErrors, retryRequests := recorder.requests, recorder.errors, recorder.retries
	recorder.mu.Unlock()
	require.Greater(t, sdkRequests, 0, "workload made no SDK requests")
	require.Zero(t, sdkErrors)
	require.Zero(t, retryRequests)
	require.Zero(t, handlerErrors.Load())
	require.EqualValues(t, runs, stepBodies.Load(), "each actual SDK StepRun body must execute exactly once")
	report := r118BenchReport{
		SchemaVersion:          1,
		Seed:                   seed,
		InputSHA256:            fmt.Sprintf("%x", inputHash.Sum(nil)),
		RequestedRuns:          runs,
		WarmupRuns:             warmupRuns,
		CompletedRuns:          completedRuns,
		CompletedSteps:         len(completedStepKeys),
		StepBodyCalls:          stepBodies.Load(),
		StepTraceRows:          stepTraceRows,
		StepTraceSiblingGroups: stepTraceSiblingGroups,
		StepOutputChecks:       stepOutputChecks,
		CompletedStepKeys:      completedStepKeys,
		StepOutputSHA256:       fmt.Sprintf("%x", outputHash.Sum(nil)),
		WorkerCount:            workerCount,
		SendConcurrency:        sendConcurrency,
		SDKRequests:            sdkRequests,
		SDKErrors:              sdkErrors,
		RetryRequests:          retryRequests,
		Errors:                 int(handlerErrors.Load()),
		WallMilliseconds:       float64(wall.Microseconds()) / 1000,
		RunE2ELatencyMS:        runLatencies,
		SDKCallLatencyMS:       sdkLatencies,
	}
	report.RunsPerSecond = float64(completedRuns) / wall.Seconds()
	report.StepsPerSecond = float64(len(completedStepKeys)) / wall.Seconds()
	report.RunP50MS, report.RunP95MS, report.RunP99MS = r118Percentiles(runLatencies)
	report.SDKP50MS, report.SDKP95MS, report.SDKP99MS = r118Percentiles(sdkLatencies)
	if path := os.Getenv("R118_RESULT_PATH"); path != "" {
		file, err := os.Create(path)
		require.NoError(t, err)
		require.NoError(t, json.NewEncoder(file).Encode(report))
		require.NoError(t, file.Close())
	}
	fmt.Printf("R118_RESULT %s\n", mustJSON(report))
	server.Close()
}

type r118TraceSpan struct {
	Name         string          `json:"name"`
	SpanID       string          `json:"spanID"`
	ParentSpanID string          `json:"parentSpanID"`
	StepID       string          `json:"stepID"`
	StepOp       string          `json:"stepOp"`
	Status       string          `json:"status"`
	OutputID     string          `json:"outputID"`
	ChildSpans   []r118TraceSpan `json:"childrenSpans"`
}

func r118TraceSpans(t *testing.T, client *testclient.Client, ctx context.Context, runID string) []r118TraceSpan {
	t.Helper()
	response := client.MustDoGQL(ctx, graphql.RawParams{
		Query: `query R118Trace($runID: String!) {
			run(runID: $runID) {
				trace {
					childrenSpans {
						name spanID parentSpanID stepID stepOp status outputID
						childrenSpans { name spanID parentSpanID stepID stepOp status outputID }
					}
				}
			}
		}`,
		Variables: map[string]any{"runID": runID},
	})
	var result struct {
		Run struct {
			Trace struct {
				ChildSpans []r118TraceSpan `json:"childrenSpans"`
			} `json:"trace"`
		} `json:"run"`
	}
	require.NoError(t, json.Unmarshal(response.Data, &result))
	var spans []r118TraceSpan
	var walk func([]r118TraceSpan)
	walk = func(children []r118TraceSpan) {
		for _, span := range children {
			spans = append(spans, span)
			walk(span.ChildSpans)
		}
	}
	walk(result.Run.Trace.ChildSpans)
	return spans
}

func r118WaitForRunID(runIDs *sync.Map, seq int, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if value, ok := runIDs.Load(seq); ok {
			if runID, ok := value.(string); ok && runID != "" {
				return runID, nil
			}
			return "", fmt.Errorf("sequence %d has a non-string or empty run ID", seq)
		}
		time.Sleep(time.Millisecond)
	}
	return "", fmt.Errorf("timed out waiting for run ID for sequence %d", seq)
}

func r118WaitForRunCompletion(ctx context.Context, client *http.Client, runID string, timeout time.Duration) (time.Time, error) {
	deadline := time.Now().Add(timeout)
	query := `query R118Completion($runID: String!) {
		run(runID: $runID) { status endedAt trace { status } }
	}`
	requestBody, err := json.Marshal(map[string]any{
		"query":     query,
		"variables": map[string]string{"runID": runID},
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("encode completion query: %w", err)
	}
	endpoint := os.Getenv("API_URL")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8288"
	}
	endpoint = strings.TrimRight(endpoint, "/") + "/v0/gql"
	pollCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(pollCtx, http.MethodPost, endpoint, bytes.NewReader(requestBody))
		if err != nil {
			return time.Time{}, fmt.Errorf("build completion query request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return time.Time{}, ctx.Err()
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil {
			return time.Time{}, fmt.Errorf("read completion query response: %w", readErr)
		}
		if closeErr != nil {
			return time.Time{}, fmt.Errorf("close completion query response: %w", closeErr)
		}
		if resp.StatusCode != http.StatusOK {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var result struct {
			Errors []struct {
				Message string `json:"message"`
			} `json:"errors"`
			Data struct {
				Run *struct {
					Status  string  `json:"status"`
					EndedAt *string `json:"endedAt"`
					Trace   *struct {
						Status string `json:"status"`
					} `json:"trace"`
				} `json:"run"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &result); err != nil {
			return time.Time{}, fmt.Errorf("decode completion query response: %w", err)
		}
		if len(result.Errors) > 0 {
			message := result.Errors[0].Message
			if !strings.Contains(message, "no rows in result set") {
				return time.Time{}, fmt.Errorf("completion query for run %s: %s", runID, message)
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		if result.Data.Run != nil &&
			result.Data.Run.Status == models.FunctionRunStatusCompleted.String() &&
			result.Data.Run.Trace != nil &&
			result.Data.Run.Trace.Status == models.RunTraceSpanStatusCompleted.String() &&
			result.Data.Run.EndedAt != nil {
			endedAt, err := time.Parse(time.RFC3339Nano, *result.Data.Run.EndedAt)
			if err != nil {
				return time.Time{}, fmt.Errorf("parse endedAt for run %s: %w", runID, err)
			}
			return endedAt, nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return time.Time{}, fmt.Errorf("timed out waiting for run %s and trace to complete", runID)
}

func firstR118Step(steps map[string][]string) (string, []string) {
	for stepID, outputIDs := range steps {
		return stepID, outputIDs
	}
	return "", nil
}

func r118CanonicalOutput(t *testing.T, data string, expectedSeq int) string {
	t.Helper()
	var value any
	require.NoError(t, json.Unmarshal([]byte(data), &value), "step output is not valid JSON: %q", data)
	require.Truef(t, r118HasExpectedOutput(value, expectedSeq), "step output does not contain expected deterministic result for seq %d: %s", expectedSeq, data)
	canonical, err := json.Marshal(value)
	require.NoError(t, err)
	return string(canonical)
}

func r118HasExpectedOutput(value any, expectedSeq int) bool {
	switch decoded := value.(type) {
	case map[string]any:
		seq, hasSeq := r118Sequence(decoded["seq"])
		if hasSeq && seq == expectedSeq && decoded["result"] == "fixed" {
			return len(decoded) == 2
		}
		for _, nested := range decoded {
			if r118HasExpectedOutput(nested, expectedSeq) {
				return true
			}
		}
	case []any:
		for _, nested := range decoded {
			if r118HasExpectedOutput(nested, expectedSeq) {
				return true
			}
		}
	case string:
		var nested any
		if json.Unmarshal([]byte(decoded), &nested) == nil {
			return r118HasExpectedOutput(nested, expectedSeq)
		}
	}
	return false
}

func r118PositiveEnv(t *testing.T, name string, fallback, maximum int) int {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	require.NoError(t, err, "%s must be an integer", name)
	require.Greater(t, parsed, 0, "%s must be positive", name)
	require.LessOrEqual(t, parsed, maximum, "%s exceeds its bound", name)
	return parsed
}

func r118WriteTiming(t *testing.T, state string) {
	t.Helper()
	path := os.Getenv("R118_TIMING_PATH")
	if path == "" {
		return
	}
	encoded, err := json.Marshal(struct {
		State    string `json:"state"`
		UnixNano int64  `json:"unix_nano"`
	}{State: state, UnixNano: time.Now().UnixNano()})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, encoded, 0o600))
}

func r118Sequence(value any) (int, bool) {
	switch sequence := value.(type) {
	case float64:
		return int(sequence), sequence == float64(int(sequence))
	case int:
		return sequence, true
	case int64:
		return int(sequence), int64(int(sequence)) == sequence
	default:
		return 0, false
	}
}

func r118EventID(seed string, seq int) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("r118:%s:%d", seed, seq)))
	entropy := make([]byte, 10)
	copy(entropy, digest[:10])
	return ulid.MustNew(ulid.Timestamp(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)), bytes.NewReader(entropy)).String()
}

func r118Percentiles(values []float64) (float64, float64, float64) {
	if len(values) == 0 {
		return 0, 0, 0
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	percentile := func(p float64) float64 {
		position := float64(len(ordered)-1) * p
		lower := int(math.Floor(position))
		upper := int(math.Ceil(position))
		if lower == upper {
			return ordered[lower]
		}
		fraction := position - float64(lower)
		return ordered[lower] + (ordered[upper]-ordered[lower])*fraction
	}
	return percentile(0.50), percentile(0.95), percentile(0.99)
}

func mustJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(encoded)
}
