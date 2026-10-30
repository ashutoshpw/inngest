// Task16 source-delivery fixture derived from frozen bounded SDK fixture.
// Imports and the real exported lifecycle handler differ; the bounded callback executes SDK 4.3.0.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { PassThrough } from 'node:stream';
import { Inngest } from '/home/ashutosh/.cache/m2-real-sdk-fixture-bounds-repair-20261028-01/node_modules/.closure/bb20efca5d4122aa0a76/node_modules/inngest/index.cjs';
import { serve } from '/home/ashutosh/.cache/m2-real-sdk-fixture-bounds-repair-20261028-01/node_modules/.closure/bb20efca5d4122aa0a76/node_modules/inngest/node.cjs';
import { ROOT, EVENT, BODY_LIMIT, JOURNAL_LIMIT, RECORD_LIMIT, STEP_OUTPUT } from '/home/ashutosh/.cache/m2-real-sdk-fixture-bounds-repair-20261028-01/config.mjs';

const state = process.env.M2_FIXTURE_STATE_DIR || path.join(ROOT, 'run/manual');
if (!path.isAbsolute(state)) throw new Error('State directory must be absolute');
fs.mkdirSync(state, { recursive: true, mode: 0o700 });
// Single writer per state directory; stale lock requires explicit operator cleanup.
const lock = fs.openSync(path.join(state, 'server.lock'), 'wx', 0o600);
const keyPath = path.join(state, 'signing-key');
try { fs.writeFileSync(keyPath, crypto.randomBytes(32).toString('hex'), { flag: 'wx', mode: 0o600 }); }
catch (err) { if (err.code !== 'EEXIST') throw err; }
const rawKey = fs.readFileSync(keyPath, 'utf8');
if (!/^[a-f0-9]{64}$/.test(rawKey)) throw new Error('Invalid fixture signing key');
const journalPath = path.join(state, 'journal.jsonl');
if (fs.existsSync(journalPath) && fs.statSync(journalPath).size > JOURNAL_LIMIT) throw new Error('Journal byte limit');
const prior = fs.existsSync(journalPath) ? fs.readFileSync(journalPath, 'utf8').trim().split('\n').filter(Boolean).map(JSON.parse) : [];
let records = prior.length;
let calls = prior.filter(r => r.kind === 'step-call').length;
if (records > RECORD_LIMIT) throw new Error('Journal record limit');
// Only this process owns the journal; admission reserves both records before
// entering the SDK, including JSON serialization and the trailing newline.
let journalBytes = fs.existsSync(journalPath) ? fs.statSync(journalPath).size : 0;
let reservation;
const encode = record => JSON.stringify(record) + '\n';
const admittedVersion = value => value === undefined ? null
  : ['-1', '0', '1', '2'].includes(value) ? Number(value) : 'invalid';
const admittedSdk = value => value === undefined ? null
  : value === 'inngest-js:v4.3.0' ? value : 'invalid';
const maxHttpBytes = Buffer.byteLength(encode({ sequence: RECORD_LIMIT, kind: 'http',
  method: 'POST', status: 999, bytes: BODY_LIMIT + 1,
  requestVersion: 'invalid', responseVersion: 'invalid', signed: false,
  edgeHeaderPresent: false, sdk: 'inngest-js:v4.3.0' }));
const maxStepBytes = Buffer.byteLength(encode({ sequence: RECORD_LIMIT,
  kind: 'step-call', count: RECORD_LIMIT }));
function reserve() {
  if (records + 2 > RECORD_LIMIT || journalBytes + maxStepBytes + maxHttpBytes > JOURNAL_LIMIT) return false;
  reservation = { rows: 2, bytes: maxStepBytes + maxHttpBytes };
  return true;
}
function append(record) {
  const line = encode({ sequence: records + 1, ...record });
  const bytes = Buffer.byteLength(line);
  if (!reservation || reservation.rows < 1 || bytes > reservation.bytes
    || records >= RECORD_LIMIT || journalBytes + bytes > JOURNAL_LIMIT) throw new Error('Fixture journal invariant');
  const fd = fs.openSync(journalPath, 'a', 0o600);
  try { fs.writeSync(fd, line); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  reservation.rows--; reservation.bytes -= bytes;
  journalBytes += bytes; records++;
}
const quiet = { debug() {}, info() {}, warn() {}, error() {} };
// Every SDK fetch is forbidden: this fixture is inline-only and never contacts a service.
const client = new Inngest({ id: 'm2-real-sdk-fixture', isDev: false,
  signingKey: `signkey-test-${rawKey}`, logger: quiet,
  fetch: async () => { throw new Error('Fixture forbids SDK network fetch'); } });
const run = async ({ step }) => {
  const value = await step.run('bounded-step', () => {
    append({ kind: 'step-call', count: calls + 1 });
    calls++;
    return STEP_OUTPUT;
  });
  switch (process.env.M2_TERMINAL_VALUE) {
    case 'empty': return undefined;
    case 'null': return null;
    case 'text': return 'actual SDK text';
    case 'number': return [9007199254740993];
    default: return { complete: true, answer: value.answer };
  }
};
const fn = client.createFunction({ id: 'ordinary', triggers: { event: EVENT }, checkpointing: false, retries: 0 }, run);
const internal = client.createFunction({ id: 'internal-handler', triggers: [{ event: 'inngest/function.finished' }, { event: 'inngest/function.failed' }], checkpointing: false, retries: 0 }, run);
const handler = serve({ client, functions: [fn, internal], servePath: '/api/inngest', streaming: false });
let inFlight = false;
const requestTimers = new WeakMap();
const server = http.createServer({ maxHeaderSize: 8192, requestTimeout: 0, headersTimeout: 0 }, (req, res) => {
  // One request per connection gives incomplete headers and bodies one absolute
  // 3s budget from accept. No idle timeout or periodic checker supplies this bound.
  res.setHeader('connection', 'close');
  let responseTimer;
  const startResponse = () => { responseTimer ||= setTimeout(() => res.destroy(), 5000); };
  const clearRequest = () => { clearTimeout(requestTimers.get(req.socket)); requestTimers.delete(req.socket); };
  const reply = (status, body) => {
    if (res.destroyed || res.writableEnded) return;
    startResponse(); res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify(body));
  };
  req.once('end', clearRequest);
  req.once('aborted', () => { clearRequest(); res.destroy(); });
  res.once('close', () => clearTimeout(responseTimer));
  res.once('finish', () => clearTimeout(responseTimer));
  const url = new URL(req.url, 'http://127.0.0.1');
  if (req.method === 'GET' && url.pathname === '/health') return reply(200, { ready: true });
  if (req.method === 'GET' && url.pathname === '/stats') return reply(200, { stepCalls: calls, records });
  if (url.pathname !== '/api/inngest') return reply(404, { error: 'unknown route' });
  if (!['GET', 'PUT', 'POST'].includes(req.method)) return reply(405, { error: 'method' });
  if (req.method === 'PUT' && req.headers['x-inngest-sync-kind'] !== 'in_band') return reply(405, { error: 'in-band sync only' });
  if (inFlight) { reply(429, { error: 'one SDK exchange at a time' }); req.resume(); return; }
  if (Number(req.headers['content-length'] || 0) > BODY_LIMIT) { reply(413, { error: 'body limit' }); req.resume(); return; }
  if (!reserve()) { reply(429, { error: 'journal limit' }); req.resume(); return; }
  inFlight = true;
  let responseDone = false, sdkStarted = false, sdkSettled = false, released = false;
  const release = () => {
    // A response abort must not admit another writer while the SDK still runs.
    if (!released && responseDone && (!sdkStarted || sdkSettled)) {
      released = true; reservation = undefined; inFlight = false;
    }
  };
  res.once('close', () => { responseDone = true; release(); });
  let bytes = 0;
  const chunks = [];
  let oversized = false;
  req.on('data', chunk => {
    // Retain a bounded count even for a large final chunk; no body is logged.
    bytes = Math.min(BODY_LIMIT + 1, bytes + chunk.length);
    if (bytes > BODY_LIMIT) {
      if (!oversized) { oversized = true; chunks.length = 0; reply(413, { error: 'body limit' }); }
    } else chunks.push(chunk);
  });
  const responseFacts = {};
  const writeHead = res.writeHead;
  res.writeHead = function(status, ...args) {
    const headers = args.at(-1);
    if (headers && typeof headers === 'object') for (const [name, value] of Object.entries(headers)) {
      if (name.toLowerCase() === 'x-inngest-sdk') responseFacts.sdk = admittedSdk(value);
      if (name.toLowerCase() === 'x-inngest-req-version') responseFacts.rv = admittedVersion(value);
    }
    return writeHead.call(this, status, ...args);
  };
  res.once('finish', () => {
    // Reservation makes capacity failure here an invariant violation, never a
    // silently dropped side log after a user step has already executed.
    append({ kind: 'http', method: req.method, status: res.statusCode,
      bytes, requestVersion: admittedVersion(req.headers['x-inngest-req-version']),
      responseVersion: responseFacts.rv ?? null,
      signed: typeof req.headers['x-inngest-signature'] === 'string',
      edgeHeaderPresent: typeof req.headers['x-inngest-step-id'] === 'string',
      sdk: responseFacts.sdk ?? null });
    responseDone = true; release();
  });
  req.on('end', () => {
    if (oversized || res.destroyed || res.writableEnded) return;
    startResponse(); sdkStarted = true;
    // The official adapter reads asynchronously. Replay bounded actual HTTP bytes
    // through a paused stream so preflight body limiting cannot drain its reader.
    const bounded = new PassThrough();
    Object.assign(bounded, { method: req.method, url: req.url, headers: req.headers, socket: req.socket });
    bounded.end(Buffer.concat(chunks));
    Promise.resolve(handler(bounded, res))
      .catch(() => { if (!res.headersSent) reply(500, { error: 'fixture handler failed' }); else res.destroy(); })
      .finally(() => { sdkSettled = true; release(); });
  });
});
server.maxRequestsPerSocket = 1;
server.on('connection', socket => {
  const timer = setTimeout(() => socket.destroy(), 3000);
  requestTimers.set(socket, timer);
  socket.once('close', () => { clearTimeout(timer); requestTimers.delete(socket); });
});
server.on('dropRequest', (_req, socket) => socket.destroy());
server.on('clientError', (_err, socket) => socket.destroy());
const port = Number(process.env.M2_FIXTURE_PORT || 0);
if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error('Invalid port');
let stopping = false;
function cleanup() {
  try { fs.closeSync(lock); fs.unlinkSync(path.join(state, 'server.lock')); } catch {}
  try { fs.unlinkSync(path.join(state, 'ready.json')); } catch {}
}
function stop() {
  if (stopping) return;
  stopping = true;
  const timeout = setTimeout(() => process.exit(1), 1500);
  server.close(() => { clearTimeout(timeout); cleanup(); process.exit(0); });
  server.closeAllConnections();
}
process.on('SIGTERM', stop);
process.on('SIGINT', stop);
process.on('exit', cleanup);
server.listen(port, '127.0.0.1', () => {
  fs.writeFileSync(path.join(state, 'ready.json'), JSON.stringify({ port: server.address().port }), { mode: 0o600 });
});
