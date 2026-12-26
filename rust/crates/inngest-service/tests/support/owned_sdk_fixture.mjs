// Reuses the accepted immutable SDK fixture and its control-only signing helper.
// Execution POSTs come only from Rust SdkHttpClient through this recording proxy.
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import http from 'node:http';
import { spawn } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { request } from '/home/ashutosh/.cache/m2-real-sdk-fixture-20261028-01/wire.mjs';
const [root, fixture, mode, requestedPort] = process.argv.slice(2);
const state = path.join(root, 'sdk');
let stopped = false, bytes = 0, postNumber = 0, forwardedPosts = 0, firstStepResponse;
const child = spawn('/usr/local/bin/node', [(mode === 'internal-source' || mode.startsWith('terminal-value-')) ? fileURLToPath(new URL('./internal_sdk_server.mjs', import.meta.url)) : path.join(fixture, 'server.mjs')], {
  env: { PATH: process.env.PATH, NODE_ENV: 'production', INNGEST_DEV: '0', INNGEST_ALLOW_IN_BAND_SYNC: 'true',
    M2_FIXTURE_STATE_DIR: state, M2_FIXTURE_PORT: '0', M2_TERMINAL_VALUE: mode.startsWith('terminal-value-') ? mode.slice('terminal-value-'.length) : '' }, stdio: ['ignore','pipe','pipe'] });
for (const pipe of [child.stdout, child.stderr]) pipe.on('data', chunk => {
  bytes += chunk.length; if (bytes > 16384) void stop(1);
});
const sockets = new Set();
let proxy;
const deadline = setTimeout(() => void stop(1), 45000);
async function stop(code) {
  if (stopped) return; stopped = true; clearTimeout(deadline);
  for (const socket of sockets) socket.destroy();
  proxy?.close();
  child.kill('SIGTERM');
  const kill = setTimeout(() => child.kill('SIGKILL'), 2000);
  if (child.exitCode === null && child.signalCode === null) await new Promise(resolve => child.once('exit', resolve));
  clearTimeout(kill);
  fs.writeFileSync(path.join(root,'cleanup.json'),JSON.stringify({wrapperOutputBytes:bytes,
    sdkChildExit:child.exitCode,sdkChildSignal:child.signalCode,
    sdkReadyRemoved:!fs.existsSync(path.join(state,'ready.json')),
    sdkLockRemoved:!fs.existsSync(path.join(state,'server.lock'))}));
  process.exit(code);
}
process.on('SIGTERM', () => void stop(0));
process.on('SIGINT', () => void stop(0));
try {
  const until = Date.now() + 8000;
  let backend;
  while (Date.now() < until) {
    if (child.exitCode !== null) throw Error('fixture exited');
    try { backend = JSON.parse(fs.readFileSync(path.join(state,'ready.json'))).port; break; } catch {}
    await delay(20);
  }
  if (!backend) throw Error('fixture readiness timeout');
  const key = fs.readFileSync(path.join(state,'signing-key'),'utf8');
  const ready = await request(backend, '/api/inngest', {key});
  if (ready.status !== 200) throw Error('signed readiness failed');
  const journal = path.join(state, 'journal.jsonl');
  const backendPosts = () => {
    try { return fs.readFileSync(journal,'utf8').trim().split('\n').filter(Boolean)
      .map(JSON.parse).filter(row => row.method === 'POST').length; }
    catch (error) { if (error.code === 'ENOENT') return 0; throw error; }
  };
  // The wrapper counter resets on restart; the real SDK journal persists.
  // Freeze the old actual record count before accepting any new execution.
  const postBaseline = backendPosts();
  proxy = http.createServer({requestTimeout: 3000, headersTimeout: 3000}, (req,res) => {
    let body = Buffer.alloc(0);
    req.on('data', chunk => {
      if (body.length + chunk.length > 4194304) { req.destroy(); return; }
      body = Buffer.concat([body,chunk]);
    });
    req.on('end', () => {
      if (req.method === 'POST') {
        postNumber++;
        fs.writeFileSync(path.join(root,'received.json'), JSON.stringify({body: JSON.parse(body),headers:req.headers,...((mode === 'internal-source' || mode.startsWith('terminal-value-')) ? {bodyBytes:Buffer.byteLength(body)} : {})}), {mode:0o600});
        res.on('close', () => fs.writeFileSync(path.join(root,'socket-closed'),'closed'));
      }
      if (req.method === 'POST' && mode === 'no-response') return;
      if (req.method === 'POST' && mode === 'huge-response') { res.end(Buffer.alloc(8388609, 'x')); return; }
      if (req.method === 'POST' && mode === 'max-response') { res.end(Buffer.alloc(8388608, 'x')); return; }
      if (req.method === 'POST' && mode === 'non-sdk') { res.end('{"complete":true}'); return; }
      // Synthetic responses above never reach or wait for the SDK backend.
      const journalTarget = req.method === 'POST' ? postBaseline + ++forwardedPosts : 0;
      const upstream = http.request({host:'127.0.0.1',port:backend,path:req.url,method:req.method,
        headers:{...req.headers,host:`127.0.0.1:${backend}`}}, result => {
        const chunks=[]; let size=0;
        result.on('data', chunk => { size += chunk.length; if(size>8388608) upstream.destroy(); else chunks.push(chunk); });
        result.on('end', async () => {
          if (req.method === 'POST') {
            // The SDK's res.finish journal callback can run after its bytes
            // reach this proxy. Wait for the actual durable HTTP record before
            // forwarding; do not manufacture an observed POST or effect result.
            const until = Date.now() + 2000;
            let recorded = false;
            while (!recorded && Date.now() < until) {
              try { recorded = backendPosts() >= journalTarget; } catch {}
              if (!recorded) await delay(5);
            }
            if (!recorded) { res.destroy(); return; }
            fs.writeFileSync(path.join(root,'response-ready'),'ready');
          }
          if (req.method === 'POST' && mode === 'hold') {
            const until=Date.now()+22000;
            while (!fs.existsSync(path.join(root,'release')) && !res.destroyed && Date.now()<until) await delay(10);
          }
          if (!res.destroyed) {
            let body = Buffer.concat(chunks);
            const headers = {...result.headers};
            let status = result.statusCode;
            if (req.method === 'POST' && mode.startsWith('two-step-')) {
              if (postNumber === 1) {
                firstStepResponse = {body: JSON.parse(body.toString('utf8')), headers: {...headers}, status};
              } else if (postNumber === 2) {
                const op = Array.isArray(firstStepResponse.body) ? firstStepResponse.body[0] : firstStepResponse.body;
                op.id = 'second-capacity-step';
                if (mode === 'two-step-big') op.data = {value: 'z'.repeat(40000)};
                body = Buffer.from(JSON.stringify(firstStepResponse.body));
                Object.assign(headers, firstStepResponse.headers);
                headers['content-length'] = String(body.length);
                status = firstStepResponse.status;
              }
            }
            if (req.method === 'POST' && mode === 'duplicate-output') {
              const source = body.toString('utf8');
              const changed = source.replace('"answer":42', '"answer":42,"answer":43');
              if (changed === source) { res.destroy(); return; }
              body = Buffer.from(changed);
              headers['content-length'] = String(body.length);
            }
            res.writeHead(status,headers); res.end(body);
          }
        });
      });
      upstream.on('error', () => res.destroy());
      res.on('close', () => upstream.destroy());
      upstream.end(body);
    });
  });
  proxy.on('connection', socket => { sockets.add(socket); socket.on('close',()=>sockets.delete(socket)); });
  await new Promise(resolve => proxy.listen(Number(requestedPort || 0),'127.0.0.1',resolve));
  const port=proxy.address().port;
  // The real SDK derives every function URL from this actual in-band URL.
  const registration = await request(backend, '/api/inngest', {method:'PUT',key,
    headers:{'x-inngest-sync-kind':'in_band'},body:{url:`http://127.0.0.1:${port}/api/inngest`}});
  if (registration.status!==200) throw Error('registration failed');
  fs.writeFileSync(path.join(root,'descriptor.json'), JSON.stringify(registration.json()), {mode:0o600});
  fs.writeFileSync(path.join(root,'ready'),'ready');
} catch { await stop(1); }
