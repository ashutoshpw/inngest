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

export const functions = [multiStep, retryThenOk, caught];
const handler = serve({ client: inngest, functions, servePath: "/api/inngest" });

const port = Number(process.env.PORT);
createServer((req, res) => {
  if (req.url.startsWith("/api/inngest")) return handler(req, res);
  res.statusCode = 404;
  res.end();
}).listen(port, "127.0.0.1", () => console.log(`listening ${port}`));
