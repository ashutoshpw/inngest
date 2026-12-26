// Minimal TypeScript SDK app served over node:http at /api/inngest.
// Server selection comes from env: INNGEST_BASE_URL, INNGEST_SIGNING_KEY,
// INNGEST_EVENT_KEY, INNGEST_DEV=0 (cloud mode, so requests are signed).
import { createServer } from "node:http";
import { Inngest, NonRetriableError } from "inngest";
import { serve } from "inngest/node";

const inngest = new Inngest({ id: "ts-sdk-e2e" });

const multiStep = inngest.createFunction(
  { id: "multi-step", triggers: [{ event: "e2e/multi" }] },
  async ({ event, step }) => {
    const first = await step.run("first", () => ({ doubled: event.data.n * 2 }));
    const second = await step.run("second", () => ({ total: first.doubled + 1 }));
    return { first, second, done: true };
  },
);

const retryThenOk = inngest.createFunction(
  { id: "retry-then-ok", retries: 1, triggers: [{ event: "e2e/retry" }] },
  async ({ step, attempt }) => {
    const out = await step.run("flaky", () => {
      if (attempt === 0) throw new Error("fail on attempt 0");
      return { attempt };
    });
    return { out };
  },
);

const caught = inngest.createFunction(
  { id: "caught-step-error", retries: 0, triggers: [{ event: "e2e/caught" }] },
  async ({ step }) => {
    try {
      await step.run("boom", () => {
        throw new NonRetriableError("boom");
      });
    } catch (err) {
      return { caught: true, message: String(err.message) };
    }
    return { caught: false };
  },
);

// step.sleep suspends the run: Sleep opcode -> null step result and an edge
// enqueued at the wake time. The HTTP wrapper below stamps the moment the
// response carrying the Sleep opcode is sent and the arrival of the next SDK
// call, so the function can report how long the service held the run asleep.
let sleepReturnedAt;
let wokeCallAt;
const sleeper = inngest.createFunction(
  { id: "sleeper", triggers: [{ event: "e2e/sleep" }] },
  async ({ step }) => {
    const a = await step.run("a", () => ({ ran: true }));
    await step.sleep("nap", "1s");
    const wokeAfterMs = wokeCallAt - sleepReturnedAt;
    const b = await step.run("b", () => ({ ran: true }));
    return { a, b, wokeAfterMs };
  },
);

// step.waitForEvent: WaitForEvent opcode -> pause matched against later events
// by name and the `if` expression (event = this run's trigger, async = the
// incoming event). The step result is the matched event, or null on timeout.
const waiter = inngest.createFunction(
  { id: "waiter", triggers: [{ event: "e2e/wait" }] },
  async ({ step }) => {
    const a = await step.run("a", () => ({ ran: true }));
    const got = await step.waitForEvent("wait", {
      event: "e2e/continue",
      timeout: "30s",
      if: "event.data.id == async.data.id",
    });
    return { a, got: got && { name: got.name, data: got.data } };
  },
);

const waiterTimeout = inngest.createFunction(
  { id: "waiter-timeout", triggers: [{ event: "e2e/wait-timeout" }] },
  async ({ step }) => {
    const got = await step.waitForEvent("wait", {
      event: "e2e/never",
      timeout: "2s",
      match: "data.id",
    });
    return { timedOut: got === null };
  },
);

// Go writes the trigger's values into the `if` when the pause is created, and
// a field the trigger lacks reads as null.
const frozenWaiter = inngest.createFunction(
  { id: "frozen-waiter", triggers: [{ event: "e2e/frozen" }] },
  async ({ step }) => {
    const got = await step.waitForEvent("wait", {
      event: "e2e/frozen-reply",
      timeout: "30s",
      if: "event.data.id == async.data.id && event.data.nope == async.data.nope",
    });
    return { got: got && got.data };
  },
);

// An `if` that does not compile fails the run (Go InvalidExpression).
const invalidWaiter = inngest.createFunction(
  { id: "invalid-waiter", triggers: [{ event: "e2e/invalid-wait" }] },
  async ({ step }) => {
    await step.waitForEvent("wait", {
      event: "e2e/never",
      timeout: "30s",
      if: "event.data.id ==",
    });
  },
);

// A sleep over one year fails the run at once (Go InngestErrTimeoutTooLong).
const longSleeper = inngest.createFunction(
  { id: "long-sleeper", triggers: [{ event: "e2e/long-sleep" }] },
  async ({ step }) => {
    await step.sleep("nap", "367d");
  },
);

// CEL beyond comparisons: a macro and a string function filter the trigger, and
// the wait's `if` uses `in` and string concatenation. Both also rely on Go's
// loose typing: a missing attribute is null, number + string concatenates, and
// Go's `lowercase` exists; its `uppercase` maps rune by rune, so 'ß' stays.
const celWaiter = inngest.createFunction(
  {
    id: "cel-waiter",
    triggers: [
      {
        event: "e2e/cel",
        if: "event.data.tags.exists(t, t == 'cel') && event.data.id.startsWith('cel-') && event.data.absent == null",
      },
    ],
  },
  async ({ step }) => {
    const got = await step.waitForEvent("wait", {
      event: "e2e/cel-reply",
      timeout: "30s",
      if:
        "async.data.kind in ['approved', 'ok'] && async.data.id == event.data.id + '-reply' && " +
        "async.data.absent == null && lowercase(async.data.tag) + async.data.n == 'go7' && " +
        "uppercase(async.data.tag + 'ß') == 'GOß'",
    });
    return { got: got && got.data };
  },
);

// Promise.all: StepPlanned opcodes, one SDK call per planned step (stepId) and
// one discovery after the last. `runs` counts callback executions: each once.
const runs = {};
const counted = (id, value) => () => {
  runs[id] = (runs[id] ?? 0) + 1;
  return value;
};
const parallel = inngest.createFunction(
  { id: "parallel", triggers: [{ event: "e2e/parallel" }] },
  async ({ step }) => {
    const [a, b, c] = await Promise.all([
      step.run("pa", counted("pa", 1)),
      step.run("pb", counted("pb", 2)),
      step.run("pc", counted("pc", 3)),
    ]);
    const sum = await step.run("sum", counted("sum", a + b + c));
    const [d, e] = await Promise.all([
      step.run("pd", counted("pd", sum + 1)),
      step.run("pe", counted("pe", sum + 2)),
    ]);
    return { sum, d, e, runs };
  },
);

const parallelSleep = inngest.createFunction(
  { id: "parallel-sleep", triggers: [{ event: "e2e/parallel-sleep" }] },
  async ({ step }) => {
    const [a] = await Promise.all([
      step.run("a", () => Date.now()),
      step.sleep("nap", "2s"),
    ]);
    const b = await step.run("b", () => Date.now());
    return { waitedMs: b - a };
  },
);

const parallelError = inngest.createFunction(
  { id: "parallel-error", retries: 0, triggers: [{ event: "e2e/parallel-error" }] },
  async ({ step }) => {
    try {
      await Promise.all([
        step.run("ok", () => "fine"),
        step.run("boom", () => {
          throw new NonRetriableError("boom");
        }),
      ]);
    } catch (err) {
      return { caught: true, message: String(err.message) };
    }
    return { caught: false };
  },
);

// Two runs are triggered at once. Each step holds for 2s and reports when it
// ran, so the driver can check the runs' SDK calls overlapped (Go: queue
// items of different runs execute on concurrent workers).
const slow = inngest.createFunction(
  { id: "slow", triggers: [{ event: "e2e/slow" }] },
  async ({ step }) =>
    step.run("hold", async () => {
      const start = Date.now();
      await new Promise((resolve) => setTimeout(resolve, 2000));
      return { start, end: Date.now() };
    }),
);

// concurrency: 1 limits the function to one executing queue item at a time
// (Go: partition concurrency checked when the queue leases an item), so two
// runs triggered together execute their 1.5s steps one after the other.
const limited = inngest.createFunction(
  { id: "limited", concurrency: 1, triggers: [{ event: "e2e/limited" }] },
  async ({ step }) =>
    step.run("hold", async () => {
      const start = Date.now();
      await new Promise((resolve) => setTimeout(resolve, 1500));
      return { start, end: Date.now() };
    }),
);

// priority.run: a factor in seconds taken off the run start time that scores
// the run's queue items, so with the function held to one item at a time the
// queued run with the larger factor starts first.
const prioritized = inngest.createFunction(
  {
    id: "prioritized",
    concurrency: 1,
    priority: { run: "event.data.hi ? 600 : 0" },
    triggers: [{ event: "e2e/prioritized" }],
  },
  async ({ event, step }) =>
    step.run("hold", async () => {
      await new Promise((resolve) => setTimeout(resolve, 1500));
      return { name: event.data.name, at: Date.now() };
    }),
);

// rateLimit: a hard limit applied when an event would start a run (Go
// executor.schedule): events over one run per hour per user are dropped.
const rateLimited = inngest.createFunction(
  {
    id: "rate-limited",
    rateLimit: { limit: 1, period: "1h", key: "event.data.user" },
    triggers: [{ event: "e2e/rate-limited" }],
  },
  async ({ event, step }) => step.run("once", () => ({ user: event.data.user })),
);

// idempotency: Go maps it to one run per 24h per evaluated key, so events
// repeating the key are dropped even though their event IDs differ.
const idempotent = inngest.createFunction(
  { id: "idempotent", idempotency: "event.data.user", triggers: [{ event: "e2e/idempotent" }] },
  async ({ event, step }) => step.run("once", () => ({ user: event.data.user })),
);

// throttle: runs are never dropped, their starts are spaced one per 3s (Go
// queue throttle on start items).
const throttled = inngest.createFunction(
  { id: "throttled", throttle: { limit: 1, period: "3s" }, triggers: [{ event: "e2e/throttled" }] },
  async ({ step }) => step.run("start", () => ({ at: Date.now() })),
);

// Promise.all of three 2s steps of one run: each planned step is its own
// queue item, leased and executed concurrently (Go: per-item queue leases), so
// the batch takes ~1x the hold, not 3x.
const hold = () => async () => {
  const start = Date.now();
  await new Promise((resolve) => setTimeout(resolve, 2000));
  return { start, end: Date.now() };
};
const parallelSlow = inngest.createFunction(
  { id: "parallel-slow", triggers: [{ event: "e2e/parallel-slow" }] },
  async ({ step }) => ({
    steps: await Promise.all([
      step.run("s1", hold()),
      step.run("s2", hold()),
      step.run("s3", hold()),
    ]),
  }),
);

// step.invoke: InvokeFunction opcode -> pause on inngest/function.finished
// keyed by the correlation ID, and inngest/function.invoked runs the target
// function. The step resolves with the invoked run's result, throws its error,
// or throws InngestInvokeTimeoutError at the timeout.
const invokedChild = inngest.createFunction(
  { id: "invoked-child", triggers: [{ event: "e2e/invoked-child" }] },
  async ({ event }) => ({ doubled: event.data.n * 2, invoked: event.name }),
);
const invoker = inngest.createFunction(
  { id: "invoker", triggers: [{ event: "e2e/invoke" }] },
  async ({ event, step }) => {
    const res = await step.invoke("call-child", {
      function: invokedChild,
      data: { n: event.data.n },
      timeout: "30s",
    });
    return { res };
  },
);

// Registration as Go validates it: a function without triggers can only be
// invoked, and retries above 10 (at most 20) are kept.
const invokeOnly = inngest.createFunction(
  { id: "invoke-only", retries: 15, triggers: [] },
  async ({ event, maxAttempts }) => ({ n: event.data.n, maxAttempts }),
);
const invokeOnlyParent = inngest.createFunction(
  { id: "invoke-only-parent", triggers: [{ event: "e2e/invoke-only" }] },
  async ({ step }) =>
    step.invoke("call", { function: invokeOnly, data: { n: 5 }, timeout: "30s" }),
);

const failingChild = inngest.createFunction(
  { id: "failing-child", retries: 0, triggers: [{ event: "e2e/failing-child" }] },
  async () => {
    throw new NonRetriableError("child boom");
  },
);
const invokerCatch = inngest.createFunction(
  { id: "invoker-catch", retries: 0, triggers: [{ event: "e2e/invoke-catch" }] },
  async ({ step }) => {
    try {
      await step.invoke("call-failing", { function: failingChild, data: {}, timeout: "30s" });
    } catch (err) {
      return { caught: true, name: err.name, message: String(err.message) };
    }
    return { caught: false };
  },
);

const sleepyChild = inngest.createFunction(
  { id: "sleepy-child", triggers: [{ event: "e2e/sleepy-child" }] },
  async ({ step }) => {
    await step.sleep("long", "20s");
    return { late: true };
  },
);
const invokerTimeout = inngest.createFunction(
  { id: "invoker-timeout", retries: 0, triggers: [{ event: "e2e/invoke-timeout" }] },
  async ({ step }) => {
    try {
      await step.invoke("call-sleepy", { function: sleepyChild, data: {}, timeout: "2s" });
    } catch (err) {
      return { timedOut: true, name: err.name, message: String(err.message) };
    }
    return { timedOut: false };
  },
);

// cancelOn: one cancel pause per entry is stored when the run is scheduled
// (Go createCancellationPauses); an e2e/cancel event whose id matches the
// trigger's cancels the run during its sleep, so the SDK is not called again.
const cancellable = inngest.createFunction(
  {
    id: "cancellable",
    triggers: [{ event: "e2e/cancellable" }],
    cancelOn: [{ event: "e2e/cancel", if: "async.data.id == event.data.id", timeout: "1h" }],
  },
  async ({ event, step }) => {
    const a = await step.run("a", () => ({ ran: true }));
    await step.sleep("nap", event.data.sleep);
    return { a, late: true };
  },
);

// timeouts.finish: the run is cancelled once it has run `finish` since its first
// execution, even while it only sleeps (Go handleEagerCancelFinishTimeout).
const finishTimeout = inngest.createFunction(
  { id: "finish-timeout", triggers: [{ event: "e2e/finish-timeout" }], timeouts: { finish: "3s" } },
  async ({ step }) => {
    const a = await step.run("a", () => ({ ran: true }));
    await step.sleep("nap", "30s");
    return { a, late: true };
  },
);

// event batching: the run starts when 3 events were collected or 2s after the
// first one, with every collected event (Go batch.BatchManager).
const batched = inngest.createFunction(
  {
    id: "batched",
    triggers: [{ event: "e2e/batch" }],
    batchEvents: { maxSize: 3, timeout: "2s" },
  },
  async ({ event, events }) => ({
    first: event.data.n,
    count: events.length,
    ns: events.map((e) => e.data.n),
  }),
);

// debounce: the run starts once the event stream for its key has been quiet
// for the period, with the last event (Go debounce.Debounce).
const debounced = inngest.createFunction(
  {
    id: "debounced",
    triggers: [{ event: "e2e/debounce" }],
    debounce: { key: "event.data.user", period: "1s" },
  },
  async ({ event }) => ({ user: event.data.user, n: event.data.n }),
);

// singleton (skip): while a run holds the lock for its key, events with the
// same key start no run (Go executor.schedule, SingletonModeSkip).
const singletonSkip = inngest.createFunction(
  {
    id: "singleton-skip",
    triggers: [{ event: "e2e/singleton" }],
    singleton: { key: "event.data.user", mode: "skip" },
  },
  async ({ event, step }) => {
    await step.sleep("hold", "2s");
    return { user: event.data.user };
  },
);

// step.waitForSignal: WaitForSignal opcode -> pause keyed by the signal ID,
// resumed by POST /v1/signals (Go executor.ResumeSignal) with
// {signal, data}, or by its timeout with null. step.sendSignal calls that
// API from the SDK.
const signalWaiter = inngest.createFunction(
  { id: "signal-waiter", triggers: [{ event: "e2e/signal-wait" }] },
  async ({ event, step }) => {
    const a = await step.run("a", () => ({ ran: true }));
    const got = await step.waitForSignal("approval", { signal: event.data.signal, timeout: "30s" });
    return { a, got };
  },
);

const signalWaiterTimeout = inngest.createFunction(
  { id: "signal-waiter-timeout", triggers: [{ event: "e2e/signal-wait-timeout" }] },
  async ({ event, step }) => {
    const got = await step.waitForSignal("approval", { signal: event.data.signal, timeout: "2s" });
    return { timedOut: got === null };
  },
);

const signalSender = inngest.createFunction(
  { id: "signal-sender", triggers: [{ event: "e2e/signal-send" }] },
  async ({ event, step }) => {
    const sent = await step.sendSignal("send", { signal: event.data.signal, data: event.data.payload });
    return { runId: sent.runId };
  },
);

// cron trigger: the service publishes inngest/scheduled.timer for each tick
// (Go executor.handleCron) and the run's event carries the cron expression.
const scheduled = inngest.createFunction(
  { id: "scheduled", triggers: [{ cron: "TZ=UTC * * * * *" }] },
  async ({ event, step }) =>
    step.run("tick", () => ({ name: event.name, cron: event.data.cron, scheduledAt: event.data.scheduledAt })),
);

// onFailure: the SDK registers a second function triggered by
// inngest/function.failed with `event.data.function_id == '<fn>'`; the service
// runs it once when this function fails for good (Go finalizeEvents).
const failing = inngest.createFunction(
  {
    id: "failing",
    retries: 0,
    triggers: [{ event: "e2e/failing" }],
    onFailure: async ({ event, error }) => ({
      handled: true,
      failedFunction: event.data.function_id,
      failedRun: event.data.run_id,
      originalEvent: event.data.event.name,
      errorMessage: error.message,
    }),
  },
  async ({ step }) => {
    await step.run("a", () => ({ ran: true }));
    throw new NonRetriableError("handler boom");
  },
);

export const functions = [
  multiStep,
  retryThenOk,
  caught,
  sleeper,
  waiter,
  waiterTimeout,
  frozenWaiter,
  invalidWaiter, longSleeper,
  celWaiter,
  parallel,
  parallelSleep,
  parallelError,
  slow,
  limited,
  rateLimited,
  prioritized,
  idempotent,
  throttled,
  parallelSlow,
  invokedChild,
  invoker,
  invokeOnly,
  invokeOnlyParent,
  failingChild,
  invokerCatch,
  sleepyChild,
  invokerTimeout,
  cancellable,
  finishTimeout,
  batched,
  debounced,
  singletonSkip,
  failing,
  signalWaiter,
  signalWaiterTimeout,
  signalSender,
  scheduled,
];
// inngest.send with an array: one request, one ID per event, in order.
const fanOut = inngest.createFunction(
  { id: "fan-out", triggers: [{ event: "e2e/fan-out" }] },
  async ({ step }) =>
    step.run("send", async () => {
      const { ids } = await inngest.send([
        { name: "e2e/fan-in", data: { i: 0 } },
        { name: "e2e/fan-in", data: { i: 1 }, meta: { sessions: { conversation: "c-1" } } },
        { name: "e2e/fan-in", data: { i: 2 } },
      ]);
      return ids;
    }),
);
const fanIn = inngest.createFunction(
  { id: "fan-in", triggers: [{ event: "e2e/fan-in" }] },
  async ({ event }) => ({ i: event.data.i, sessions: event.meta?.sessions ?? null }),
);
functions.push(fanOut, fanIn);

// Wildcard triggers: after `/` or `.`, matching everything that follows. An
// event runs them beside the functions on its exact name.
const wildcard = inngest.createFunction(
  {
    id: "wildcard",
    triggers: [
      { event: "e2e/wildcard/*" },
      { event: "e2e.wild.*", if: "event.data.ok == true" },
    ],
  },
  async ({ event }) => ({ name: event.name }),
);
const wildcardNeighbour = inngest.createFunction(
  { id: "wildcard-neighbour", triggers: [{ event: "e2e/wildcard/neighbour" }] },
  async ({ event }) => ({ name: event.name }),
);
functions.push(wildcard, wildcardNeighbour);

// Outbound request parity: a step longer than any short client timeout, and an
// SDK URL that redirects (Go follows it, resending the signed body).
const slowStep = inngest.createFunction(
  { id: "slow-step", triggers: [{ event: "e2e/slow-step" }] },
  async ({ step }) =>
    step.run("slow", async () => {
      await new Promise((resolve) => setTimeout(resolve, 25_000));
      return { slept: true };
    }),
);
let redirected = 0;
const moved = inngest.createFunction(
  { id: "moved", triggers: [{ event: "e2e/moved" }] },
  async ({ step }) => step.run("here", () => ({ redirected })),
);
functions.push(slowStep, moved);

// Run state over 4 MiB: the request then carries `use_api` and the SDK fetches
// events and steps from GET /v0/runs/{id}/batch and /actions.
let apiRequests = 0;
const bigState = inngest.createFunction(
  // Without checkpointing: this service has no /v1/checkpoint, and each step
  // would spend about 1.7 s on the SDK's retries of it.
  { id: "big-state", checkpointing: false, triggers: [{ event: "e2e/big-state" }] },
  async ({ event, step }) => {
    let total = 0;
    for (let i = 0; i < 68; i++) {
      const chunk = await step.run(`chunk-${i}`, () => String.fromCharCode(97 + (i % 26)).repeat(63 * 1024));
      total += chunk.length;
    }
    return { total, tag: event.data.tag, usedApi: apiRequests > 0 };
  },
);
functions.push(bigState);

const handler = serve({ client: inngest, functions, servePath: "/api/inngest" });

const port = Number(process.env.PORT);
createServer((req, res) => {
  if (req.url.startsWith("/api/inngest")) {
    // The `moved` function's calls are redirected once; the request's own
    // query survives the hop, the added `moved` marks the second one.
    if (req.method === "POST" && req.url.includes("fnId=ts-sdk-e2e-moved") && !req.url.includes("moved=1")) {
      redirected += 1;
      res.writeHead(308, { location: `${req.url}&moved=1` });
      return res.end();
    }
    // Only the sleeper's own requests count: another run's call (the cron
    // function ticks every minute) would otherwise look like the wake-up.
    const isSleeper = req.url.includes("sleeper");
    if (isSleeper && sleepReturnedAt && !wokeCallAt) wokeCallAt = Date.now();
    const end = res.end.bind(res);
    res.end = (chunk, ...rest) => {
      if (isSleeper && chunk && String(chunk).includes('"op":"Sleep"')) sleepReturnedAt = Date.now();
      return end(chunk, ...rest);
    };
    // Note the request's use_api as its body goes by, without consuming it.
    if (req.method === "POST" && req.url.includes("big-state")) {
      const chunks = [];
      const emit = req.emit.bind(req);
      req.emit = (name, ...args) => {
        if (name === "data") chunks.push(Buffer.from(args[0]));
        if (name === "end" && JSON.parse(Buffer.concat(chunks)).use_api) apiRequests += 1;
        return emit(name, ...args);
      };
    }
    return handler(req, res);
  }
  res.statusCode = 404;
  res.end();
}).listen(port, "127.0.0.1", () => console.log(`listening ${port}`));
