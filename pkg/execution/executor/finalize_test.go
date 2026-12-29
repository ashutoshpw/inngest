package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/inngest/inngest/pkg/consts"
	"github.com/inngest/inngest/pkg/enums"
	"github.com/inngest/inngest/pkg/event"
	"github.com/inngest/inngest/pkg/execution"
	"github.com/inngest/inngest/pkg/execution/queue"
	"github.com/inngest/inngest/pkg/execution/state"
	sv2 "github.com/inngest/inngest/pkg/execution/state/v2"
	"github.com/inngest/inngest/pkg/inngest"
	"github.com/inngest/inngest/pkg/logger"
	"github.com/jonboulle/clockwork"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"
)

func TestFinalizeEventsCorrelatedBatchFansOutStatusBeforeDefers(t *testing.T) {
	const batchSize = 32
	const eventBodyBytes = 4 * 1024
	const batchByteCap = 96 * 1024

	now := time.Now().UnixMilli()
	batchConfig := inngest.EventBatchConfig{MaxSize: batchSize, Timeout: "1s"}
	require.NoError(t, batchConfig.IsValid(context.Background()))
	inputEvents := make([]json.RawMessage, batchSize)
	var inputWireBytes int
	correlationIDs := make([]string, batchSize)
	for i := range inputEvents {
		correlationID := fmt.Sprintf("correlation-%d", i)
		correlationIDs[i] = correlationID
		raw, err := json.Marshal(event.Event{
			ID:        ulid.Make().String(),
			Name:      event.InvokeFnName,
			Timestamp: now,
			Data: map[string]any{
				"_inngest": map[string]any{"correlation_id": correlationID},
				"payload":  strings.Repeat("x", eventBodyBytes),
			},
		})
		require.NoError(t, err)
		inputEvents[i] = raw
		inputWireBytes += len(raw)
	}
	largeAdmissionBytes := inputWireBytes + batchSize*128
	require.Greater(t, largeAdmissionBytes, batchByteCap)

	smallConfig := inngest.EventBatchConfig{MaxSize: 16, Timeout: "1s"}
	require.NoError(t, smallConfig.IsValid(context.Background()))
	smallAdmissionBytes := 0
	for i := 0; i < 16; i++ {
		raw, err := json.Marshal(event.Event{
			ID:        ulid.Make().String(),
			Name:      event.InvokeFnName,
			Timestamp: now,
			Data: map[string]any{
				"_inngest": map[string]any{"correlation_id": fmt.Sprintf("small-%d", i)},
				"payload":  strings.Repeat("x", eventBodyBytes),
			},
		})
		require.NoError(t, err)
		smallAdmissionBytes += len(raw) + 128
	}
	require.Less(t, smallAdmissionBytes, batchByteCap)
	require.Greater(t, 16*2+consts.MaxDefersPerRun, 22)

	const deferCount = 20
	deferEvents := make([]event.Event, deferCount)
	for i := range deferEvents {
		deferEvents[i] = event.Event{
			ID:        ulid.Make().String(),
			Name:      "inngest/deferred.schedule",
			Timestamp: now,
			Data:      map[string]any{"ordinal": i},
		}
	}

	var published []event.Event
	md := sv2.Metadata{ID: sv2.ID{
		RunID:      ulid.Make(),
		FunctionID: uuid.New(),
		Tenant: sv2.Tenant{
			AccountID: uuid.New(),
			EnvID:     uuid.New(),
		},
	}}
	failure := "function failed"
	exec := &executor{
		finishHandler: func(_ context.Context, _ sv2.ID, events []event.Event) error {
			published = append([]event.Event(nil), events...)
			return nil
		},
	}
	err := exec.finalizeEvents(context.Background(), execution.FinalizeOpts{
		Metadata: md,
		Response: execution.FinalizeResponse{
			Type: execution.FinalizeResponseDriver,
			DriverResponse: state.DriverResponse{
				Err: &failure,
			},
		},
		Optional: execution.FinalizeOptional{
			FnSlug:      "app/batched-function",
			InputEvents: inputEvents,
		},
	}, deferEvents)
	require.NoError(t, err)

	statusEventCount := batchSize * 2
	require.Len(t, published, statusEventCount+deferCount)
	for i, correlationID := range correlationIDs {
		finished := published[i*2]
		failed := published[i*2+1]
		require.Equal(t, event.FnFinishedName, finished.Name)
		finishedCorrelation, ok := finished.Data[consts.InvokeCorrelationId].(*string)
		require.True(t, ok)
		require.Equal(t, correlationID, *finishedCorrelation)
		wire, err := json.Marshal(finished)
		require.NoError(t, err)
		decoded, err := event.NewEvent(wire)
		require.NoError(t, err)
		require.Equal(t, correlationID, decoded.CorrelationID())
		require.Equal(t, event.FnFailedName, failed.Name)
		failedCorrelation, ok := failed.Data[consts.InvokeCorrelationId].(*string)
		require.True(t, ok)
		require.Equal(t, correlationID, *failedCorrelation)
	}
	for i, deferred := range deferEvents {
		require.Equal(t, deferred.ID, published[statusEventCount+i].ID)
		require.Equal(t, deferred.Name, published[statusEventCount+i].Name)
	}

	var outputWireBytes int64
	for _, evt := range published[:statusEventCount] {
		wire, err := json.Marshal(evt)
		require.NoError(t, err)
		outputWireBytes += int64(len(wire))
	}
	t.Logf("large batch: input wire bytes=%d admission bytes=%d cap=%d lifecycle output wire bytes=%d", inputWireBytes, largeAdmissionBytes, batchByteCap, outputWireBytes)
	t.Logf("small valid batch: admission bytes=%d cap=%d lifecycle+defer count=%d", smallAdmissionBytes, batchByteCap, 16*2+consts.MaxDefersPerRun)
	// Each lifecycle event repeats the complete batch in `events`, so wire
	// storage grows with both batch bytes and correlated-event count.
	require.GreaterOrEqual(t, outputWireBytes, int64(inputWireBytes*statusEventCount))
}

type finalizeCompactOracleCase struct {
	Name           string            `json:"name"`
	Status         string            `json:"status"`
	Cancel         bool              `json:"cancel"`
	OutputJSON     string            `json:"output_json"`
	ErrorText      string            `json:"error_text"`
	ErrorJSON      string            `json:"error_json"`
	ExpectedEvents []json.RawMessage `json:"expected_events"`
}

type finalizeCompactOracle struct {
	Version      int                         `json:"version"`
	FinishedAtMS int64                       `json:"finished_at_ms"`
	FunctionSlug string                      `json:"function_slug"`
	ParentRunID  string                      `json:"parent_run_id"`
	InputEvents  []string                    `json:"input_events"`
	Deferred     []string                    `json:"deferred_events"`
	Cases        []finalizeCompactOracleCase `json:"cases"`
}

func TestFinalizeCompactProjectionGoOracle(t *testing.T) {
	fixturePath := "../../../rust/crates/native-step-state/tests/fixtures/go-finalize-projection-v2.json"
	seed := finalizeCompactOracle{
		Version:      2,
		FinishedAtMS: 1700000001000,
		FunctionSlug: "test/function",
		ParentRunID:  "01HF7YAT000000000000000001",
		InputEvents: []string{
			`{"id":"input-first","name":"test/first","data":{"ordinal":0},"ts":1700000000000}`,
			`{"id":"input-unrelated","name":"test/unrelated","data":{"ordinal":1},"ts":1700000000000}`,
			`{"id":"input-invoke","name":"test/invoke","data":{"_inngest":{"correlation_id":"corr-2"},"ordinal":2},"ts":1700000000000}`,
			`{"id":"input-failed","name":"inngest/function.failed","data":{"_inngest":{"correlation_id":"skip-failed"},"ordinal":3},"ts":1700000000000}`,
			`{"id":"input-finished","name":"inngest/function.finished","data":{"_inngest":{"correlation_id":"skip-finished"},"ordinal":4},"ts":1700000000000}`,
		},
		Cases: []finalizeCompactOracleCase{
			{Name: "completed", Status: "Completed", OutputJSON: `{"answer":"ok"}`},
			{Name: "failed", Status: "Failed", ErrorText: "function failed"},
			{Name: "cancelled", Status: "Cancelled", Cancel: true},
		},
	}
	for i := 0; i < consts.MaxDefersPerRun; i++ {
		id := fmt.Sprintf("01HF7YATZ800000000000000%02X", i)
		seed.Deferred = append(seed.Deferred, fmt.Sprintf(
			`{"id":%q,"name":"inngest/deferred.schedule","data":{"ordinal":%d},"ts":%d}`,
			id, i, seed.FinishedAtMS,
		))
	}

	bytes, err := os.ReadFile(fixturePath)
	require.NoError(t, err)
	var fixture finalizeCompactOracle
	require.NoError(t, json.Unmarshal(bytes, &fixture))
	require.Equal(t, seed.Version, fixture.Version)
	require.Equal(t, seed.FinishedAtMS, fixture.FinishedAtMS)
	require.Equal(t, seed.FunctionSlug, fixture.FunctionSlug)
	require.Equal(t, seed.ParentRunID, fixture.ParentRunID)
	require.Equal(t, seed.InputEvents, fixture.InputEvents)
	require.Equal(t, seed.Deferred, fixture.Deferred)
	require.Equal(t, seed.Cases, func() []finalizeCompactOracleCase {
		cases := make([]finalizeCompactOracleCase, len(fixture.Cases))
		for i, tc := range fixture.Cases {
			cases[i] = finalizeCompactOracleCase{
				Name: tc.Name, Status: tc.Status, Cancel: tc.Cancel,
				OutputJSON: tc.OutputJSON, ErrorText: tc.ErrorText,
			}
		}
		return cases
	}())
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			got, errorJSON := finalizeCompactOracleEvents(t, fixture, tc)
			require.Equal(t, tc.ErrorJSON, errorJSON)
			require.Len(t, got, len(tc.ExpectedEvents))
			for i := range got {
				require.JSONEq(t, string(tc.ExpectedEvents[i]), string(got[i]), "event index %d", i)
			}
		})
	}
}

func finalizeCompactOracleEvents(
	t *testing.T,
	fixture finalizeCompactOracle,
	tc finalizeCompactOracleCase,
) ([]json.RawMessage, string) {
	t.Helper()
	inputEvents := make([]json.RawMessage, len(fixture.InputEvents))
	for i, raw := range fixture.InputEvents {
		inputEvents[i] = json.RawMessage(raw)
	}
	deferred := make([]event.Event, len(fixture.Deferred))
	for i, raw := range fixture.Deferred {
		parsed, err := event.NewEvent([]byte(raw))
		require.NoError(t, err)
		deferred[i] = *parsed
	}

	runID := ulid.MustParse(fixture.ParentRunID)
	md := sv2.Metadata{ID: sv2.ID{
		RunID:      runID,
		FunctionID: uuid.MustParse("00000000-0000-4000-8000-000000000001"),
		Tenant: sv2.Tenant{
			AccountID: uuid.MustParse("00000000-0000-4000-8000-000000000002"),
			EnvID:     uuid.MustParse("00000000-0000-4000-8000-000000000003"),
		},
	}}
	var published []event.Event
	exec := &executor{
		clock: clockwork.NewFakeClockAt(time.UnixMilli(fixture.FinishedAtMS)),
		finishHandler: func(_ context.Context, _ sv2.ID, events []event.Event) error {
			published = append([]event.Event(nil), events...)
			return nil
		},
	}
	response := execution.FinalizeResponse{Type: execution.FinalizeResponseDriver}
	optional := execution.FinalizeOptional{
		FnSlug:      fixture.FunctionSlug,
		InputEvents: inputEvents,
		Cancel:      tc.Cancel,
	}
	switch tc.Status {
	case "Completed":
		var result any
		require.NoError(t, json.Unmarshal([]byte(tc.OutputJSON), &result))
		response.DriverResponse.Output = result
	case "Failed":
		errorText := tc.ErrorText
		response.DriverResponse.Err = &errorText
	case "Cancelled":
		require.True(t, tc.Cancel)
	default:
		t.Fatalf("unexpected fixture status %q", tc.Status)
	}
	require.NoError(t, exec.finalizeEvents(context.Background(), execution.FinalizeOpts{
		Metadata: md, Response: response, Optional: optional,
	}, deferred))

	var errorJSON string
	if len(published) > 0 {
		if value, ok := published[0].Data["error"]; ok {
			encoded, err := json.Marshal(value)
			require.NoError(t, err)
			errorJSON = string(encoded)
		}
	}
	finishedIndex := 0
	normalized := make([]json.RawMessage, len(published))
	for i, evt := range published {
		if evt.Name == event.FnFinishedName {
			generatedID, err := ulid.Parse(evt.ID)
			require.NoError(t, err)
			require.Equal(t, fixture.FinishedAtMS, int64(generatedID.Time()))
		} else if evt.Name == event.FnFailedName || evt.Name == event.FnCancelledName {
			require.Equal(t, fixture.ParentRunID, evt.ID)
		}
		encoded, err := json.Marshal(evt)
		require.NoError(t, err)
		var object map[string]any
		require.NoError(t, json.Unmarshal(encoded, &object))
		if evt.Name == event.FnFinishedName {
			object["id"] = fmt.Sprintf("$finished-%d", finishedIndex)
			finishedIndex++
		}
		normalized[i], err = json.Marshal(object)
		require.NoError(t, err)
	}
	return normalized, errorJSON
}

// racingShard simulates a queue shard where new items are injected after
// specific sweep passes, mimicking the race between a concurrent enqueue
// and the cleanup sweep.
type racingShard struct {
	queue.ShardOperations // embed to satisfy the large interface

	mu sync.Mutex
	// items currently in the queue, keyed by ID
	items map[string]*queue.QueueItem
	// sweepCount tracks how many times RunJobs has been called
	sweepCount int
	// injectAfterSweep maps sweep number -> items to inject after that sweep completes
	injectAfterSweep map[int][]*queue.QueueItem
	// dequeueCount tracks total successful dequeues
	dequeueCount atomic.Int32
}

func (s *racingShard) RunJobs(ctx context.Context, scope queue.Scope, runID ulid.ULID, limit, offset int64) ([]queue.JobResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Collect current items as response
	var jobs []queue.JobResponse
	for _, qi := range s.items {
		jobs = append(jobs, queue.JobResponse{
			JobID: qi.ID,
			Raw:   qi,
		})
	}

	s.sweepCount++
	sweep := s.sweepCount

	// Simulate race: inject items that arrived during this sweep
	if toInject, ok := s.injectAfterSweep[sweep]; ok {
		for _, qi := range toInject {
			s.items[qi.ID] = qi
		}
	}

	return jobs, nil
}

func (s *racingShard) Dequeue(ctx context.Context, i queue.QueueItem, opts ...queue.DequeueOptionFn) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.items[i.ID]; !ok {
		return queue.ErrQueueItemNotFound
	}
	delete(s.items, i.ID)
	s.dequeueCount.Add(1)
	return nil
}

// racingShardRegistry wraps racingShard to satisfy ShardRegistry.
type racingShardRegistry struct {
	shard *racingQueueShard
}

func (r *racingShardRegistry) Primary() queue.QueueShard { return r.shard }
func (r *racingShardRegistry) ByName(name string) (queue.QueueShard, error) {
	return r.shard, nil
}
func (r *racingShardRegistry) ByGroup(string) []queue.QueueShard { return nil }
func (r *racingShardRegistry) Resolve(_ context.Context, _ queue.Scope, _ *string) (queue.QueueShard, error) {
	return r.shard, nil
}
func (r *racingShardRegistry) ForEach(ctx context.Context, fn func(context.Context, queue.QueueShard) error) error {
	return fn(ctx, r.shard)
}

// racingQueueShard wraps racingShard to implement QueueShard (Name/Kind/ShardAssignmentConfig).
type racingQueueShard struct {
	*racingShard
}

func (s *racingQueueShard) Name() string               { return "test" }
func (s *racingQueueShard) Kind() enums.QueueShardKind { return enums.QueueShardKindRedis }
func (s *racingQueueShard) ShardAssignmentConfig() queue.ShardAssignmentConfig {
	return queue.ShardAssignmentConfig{}
}

type racingQueue struct {
	queue.Queue
	shard *racingQueueShard
}

func (q *racingQueue) Dequeue(ctx context.Context, shardName string, i queue.QueueItem, opts ...queue.DequeueOptionFn) error {
	return q.shard.Dequeue(ctx, i, opts...)
}

func (q *racingQueue) RunJobs(ctx context.Context, shardName string, scope queue.Scope, runID ulid.ULID, limit, offset int64) ([]queue.JobResponse, error) {
	return q.shard.RunJobs(ctx, scope, runID, limit, offset)
}

func TestFinalizeRemoveJobs_CatchesPostSweepEnqueue(t *testing.T) {
	// Setup: an initial item exists in the queue. After the first sweep removes
	// it, a new item is injected (simulating a concurrent enqueue during the
	// race window). The bounded-loop should catch it on the second pass.

	initialItem := &queue.QueueItem{ID: "item-1"}
	racedItem := &queue.QueueItem{ID: "item-raced"}

	shard := &racingShard{
		items: map[string]*queue.QueueItem{"item-1": initialItem},
		injectAfterSweep: map[int][]*queue.QueueItem{
			1: {racedItem}, // inject after first sweep
		},
	}
	queueShard := &racingQueueShard{racingShard: shard}

	e := &executor{
		log:    logger.VoidLogger(),
		shards: &racingShardRegistry{shard: queueShard},
		queue:  &racingQueue{shard: queueShard},
	}

	runID := ulid.Make()
	opts := execution.FinalizeOpts{
		Metadata: sv2.Metadata{
			ID: sv2.ID{
				RunID:      runID,
				FunctionID: uuid.New(),
				Tenant: sv2.Tenant{
					AccountID: uuid.New(),
					AppID:     uuid.New(),
					EnvID:     uuid.New(),
				},
			},
		},
	}

	e.finalizeRemoveJobs(context.Background(), opts)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	require.Empty(t, shard.items, "all items should be removed, including those enqueued during the race window")
	require.Equal(t, int32(2), shard.dequeueCount.Load(), "should have dequeued 2 items total (initial + raced)")
}

func TestFinalizeMetricTagsIncludesAccountPlan(t *testing.T) {
	accountID := uuid.New()
	opts := execution.FinalizeOpts{
		Metadata: sv2.Metadata{
			ID: sv2.ID{
				Tenant: sv2.Tenant{
					AccountID: accountID,
				},
			},
		},
		Optional: execution.FinalizeOptional{
			Reason: "test_reason",
		},
	}

	e := &executor{
		accountPlanMetricTagResolver: func(ctx context.Context, id uuid.UUID) string {
			require.Equal(t, accountID, id)
			return "self_serve"
		},
	}

	tags := e.finalizeMetricTags(context.Background(), enums.StepStatusCompleted, opts)
	require.Equal(t, map[string]any{
		"account_plan": "self_serve",
		"reason":       "test_reason",
		"status":       "Completed",
	}, tags)
}

func TestFinalizeMetricTagsDefaultsUnknownAccountPlan(t *testing.T) {
	opts := execution.FinalizeOpts{}

	t.Run("missing resolver", func(t *testing.T) {
		tags := (&executor{}).finalizeMetricTags(context.Background(), enums.StepStatusCompleted, opts)
		require.Equal(t, runStateAccountPlanUnknown, tags["account_plan"])
	})

	t.Run("unknown resolver value", func(t *testing.T) {
		e := &executor{
			accountPlanMetricTagResolver: func(context.Context, uuid.UUID) string {
				return "pro"
			},
		}
		tags := e.finalizeMetricTags(context.Background(), enums.StepStatusCompleted, opts)
		require.Equal(t, runStateAccountPlanUnknown, tags["account_plan"])
	})
}

func TestFinalizeRemoveJobs_CatchesMultipleRaceWindows(t *testing.T) {
	// Verifies the bounded loop handles items injected across multiple sweeps.
	// Sweep 1: removes item-1, item-2 injected during sweep
	// Sweep 2: removes item-2, item-3 injected during sweep
	// Sweep 3: removes item-3, no more injections

	shard := &racingShard{
		items: map[string]*queue.QueueItem{"item-1": {ID: "item-1"}},
		injectAfterSweep: map[int][]*queue.QueueItem{
			1: {{ID: "item-2"}},
			2: {{ID: "item-3"}},
		},
	}
	queueShard := &racingQueueShard{racingShard: shard}

	e := &executor{
		log:    logger.VoidLogger(),
		shards: &racingShardRegistry{shard: queueShard},
		queue:  &racingQueue{shard: queueShard},
	}

	opts := execution.FinalizeOpts{
		Metadata: sv2.Metadata{
			ID: sv2.ID{
				RunID:      ulid.Make(),
				FunctionID: uuid.New(),
				Tenant: sv2.Tenant{
					AccountID: uuid.New(),
					AppID:     uuid.New(),
					EnvID:     uuid.New(),
				},
			},
		},
	}

	e.finalizeRemoveJobs(context.Background(), opts)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	require.Empty(t, shard.items, "all items should be removed across 3 sweeps")
	require.Equal(t, int32(3), shard.dequeueCount.Load())
	require.Equal(t, 3, shard.sweepCount, "should have performed exactly 3 sweeps")
}

func TestFinalizeRemoveJobs_BoundsAtMaxSweeps(t *testing.T) {
	// If items keep appearing beyond maxSweeps, the loop still terminates.
	// Sweep 1: removes item-1, item-2 injected
	// Sweep 2: removes item-2, item-3 injected
	// Sweep 3: removes item-3, item-4 injected (but no sweep 4)

	shard := &racingShard{
		items: map[string]*queue.QueueItem{"item-1": {ID: "item-1"}},
		injectAfterSweep: map[int][]*queue.QueueItem{
			1: {{ID: "item-2"}},
			2: {{ID: "item-3"}},
			3: {{ID: "item-4"}}, // injected during final sweep — won't be caught
		},
	}
	queueShard := &racingQueueShard{racingShard: shard}

	e := &executor{
		log:    logger.VoidLogger(),
		shards: &racingShardRegistry{shard: queueShard},
		queue:  &racingQueue{shard: queueShard},
	}

	opts := execution.FinalizeOpts{
		Metadata: sv2.Metadata{
			ID: sv2.ID{
				RunID:      ulid.Make(),
				FunctionID: uuid.New(),
				Tenant: sv2.Tenant{
					AccountID: uuid.New(),
					AppID:     uuid.New(),
					EnvID:     uuid.New(),
				},
			},
		},
	}

	e.finalizeRemoveJobs(context.Background(), opts)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	// The loop is bounded at 3, so item-4 which was injected during sweep 3
	// remains because there's no sweep 4.
	require.Len(t, shard.items, 1, "item injected during final sweep remains (bounded loop)")
	require.Contains(t, shard.items, "item-4")
	require.Equal(t, 3, shard.sweepCount, "must not exceed maxSweeps")
}

func TestFinalizeRemoveJobs_NoItemsNoSweep(t *testing.T) {
	// When no items exist, only a single sweep should occur and it should
	// terminate immediately without sleeping.

	shard := &racingShard{
		items:            map[string]*queue.QueueItem{},
		injectAfterSweep: map[int][]*queue.QueueItem{},
	}
	queueShard := &racingQueueShard{racingShard: shard}

	e := &executor{
		log:    logger.VoidLogger(),
		shards: &racingShardRegistry{shard: queueShard},
		queue:  &racingQueue{shard: queueShard},
	}

	opts := execution.FinalizeOpts{
		Metadata: sv2.Metadata{
			ID: sv2.ID{
				RunID:      ulid.Make(),
				FunctionID: uuid.New(),
				Tenant: sv2.Tenant{
					AccountID: uuid.New(),
					AppID:     uuid.New(),
					EnvID:     uuid.New(),
				},
			},
		},
	}

	e.finalizeRemoveJobs(context.Background(), opts)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	require.Equal(t, 1, shard.sweepCount, "should only scan once when queue is empty")
	require.Equal(t, int32(0), shard.dequeueCount.Load())
}
