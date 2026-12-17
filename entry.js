import { Worker } from 'node:worker_threads';
import { readFileSync } from 'node:fs';
import { LIMITS, newId, authenticate, signature, BUY_ENABLED, BUILD, validatePayload, sha } from './protocol.js';

// Runtime identity of the sixteen shipped sources; no credentials or collector files are read.
const SOURCE_FILES=['broker-client.js','demo-socket.js','economic-policy.js','economics.js','entry.js','evidence.js','executor.js','operational-config.js','persistent-session.js','protocol.js','read-only-session.js','server.js','session-context.js','session-renewal.js','telemetry.js','worker-runtime.js','worker.js'];
const PACKAGE_HASH=sha(SOURCE_FILES.map(f=>`${f}:${sha(readFileSync(new URL(f,import.meta.url)))}`).sort().join('\n'));

// V16: several execute/recover requests may be in flight; each is routed by its own id.
const MAX_INFLIGHT = 10;
let worker = null, workerFailed = false, readers = 0;
const pendings = new Map();
const controls = new Map();
function stopWorker() {
  workerFailed = true;
  for (const p of pendings.values()) p.resolve({ code: 409, status: 'EXECUTION_STATUS_UNKNOWN' });
  pendings.clear();
  for (const p of controls.values()) p.resolve({code:409,status:'KILL_PERSISTENCE_UNKNOWN'});
  controls.clear();
  worker = null; // Never automatically restart/replay a potentially sent command.
}
function boot() {
  if (worker || workerFailed) return worker;
  worker = new Worker(new URL('./worker.js', import.meta.url), {
    resourceLimits: { maxOldGenerationSizeMb: 32, maxYoungGenerationSizeMb: 8, stackSizeMb: 2 },
    env: { DERIV_EXECUTOR_SHARED_SECRET: process.env.DERIV_EXECUTOR_SHARED_SECRET || '',
      DERIV_D1_DEMO_ACCOUNT_ID: process.env.DERIV_D1_DEMO_ACCOUNT_ID || '',
      DERIV_D1_BROKER_URL: process.env.DERIV_D1_BROKER_URL || '' } });
  worker.on('message', m => {
    const control=controls.get(m.id);
    if(control){controls.delete(m.id);control.resolve(m.result);return;}
    const p = pendings.get(m.id); if (!p) return;
    pendings.delete(m.id); p.resolve(m.result);
  });
  worker.on('error', stopWorker); worker.on('exit', stopWorker);
  return worker;
}
async function readBody(req) {
  if (Number(req.headers['content-length'] || 0) > LIMITS.maxBodyBytes) throw new Error('REQUEST_TOO_LARGE');
  return new Promise((resolve, reject) => {
    const chunks = []; let bytes = 0;
    const timer = setTimeout(() => finish(new Error('BODY_TIMEOUT')), LIMITS.bodyMs);
    const cleanup = () => { clearTimeout(timer); req.off('data', data); req.off('end', end); req.off('error', error); req.off('aborted', error); };
    const finish = e => { cleanup(); if (e) { req.resume(); reject(e); } else resolve(Buffer.concat(chunks).toString('utf8')); };
    const data = chunk => { bytes += chunk.length; if (bytes > LIMITS.maxBodyBytes) finish(new Error('REQUEST_TOO_LARGE')); else chunks.push(chunk); };
    const end = () => finish(); const error = () => finish(new Error('INVALID_BODY'));
    req.on('data', data); req.on('end', end); req.on('error', error); req.on('aborted', error);
  });
}
function respond(res, code, status, signing) {
  const data = typeof status === 'object' ? Object.fromEntries(Object.entries(status).filter(([key]) => ['status','contextId','accountId','currency','balanceCents','DEMO_EXECUTION','operationalEffect'].includes(key))) : {status};
  const body = JSON.stringify({build:BUILD,packageHash:PACKAGE_HASH,accountId:process.env.DERIV_D1_DEMO_ACCOUNT_ID,...data,BUY_ENABLED,REAL_EXECUTION:false});
  res.statusCode = code; res.setHeader('content-type','application/json'); res.setHeader('cache-control','no-store');
  if (signing) res.setHeader('x-d1-signature', signature(signing.secret, 'RESPONSE', signing.path, signing.ts, signing.nonce, body));
  res.end(body);
}
export async function handleDemo(req, res) {
  const path = String(req.url || '').split('?')[0];
  if (!['/demo/execute','/demo/recover','/demo/kill','/demo/diagnostic','/demo/session-diagnostic'].includes(path)) return false;
  // Every executor path is fully handled, never falls through to legacy CORS/collector.
  if (req.method !== 'POST' || req.url !== path) { respond(res,405,'METHOD_NOT_ALLOWED'); return true; }
  const secret = process.env.DERIV_EXECUTOR_SHARED_SECRET || '';
  if (!secret || secret.length < 32 || req.headers.authorization !== `Bearer ${secret}`) {
    req.resume(); respond(res,401,'AUTHENTICATION_FAILED'); return true;
  }
  const isControl = path === '/demo/kill' || path === '/demo/diagnostic' || path === '/demo/session-diagnostic';
  if (readers >= MAX_INFLIGHT + 2 || (isControl ? controls.size > 0 : pendings.size >= MAX_INFLIGHT)) { req.resume(); respond(res,429,'EXECUTOR_BUSY'); return true; }
  readers++;
  let signing;
  try {
    if (req.headers['content-type'] !== 'application/json') throw new Error('INVALID_BODY');
    const raw = await readBody(req);
    const nonce = authenticate(req.headers, 'POST', path, raw, secret);
    signing = { secret, path, nonce, ts: req.headers['x-d1-timestamp'] };
    if (['/demo/execute','/demo/kill'].includes(path) && !BUY_ENABLED) { respond(res,423,'BUY_DISABLED',signing); return true; }
    // Remote liveness probe ('{}' carries no intent): answered signed before the worker, never counted as an executor fault.
    if (path === '/demo/execute' && raw === '{}') { respond(res,423,BUY_ENABLED?'EXECUTE_PROBE_NO_INTENT':'BUY_DISABLED',signing); return true; }
    if(path==='/demo/recover'){
      try{validatePayload(JSON.parse(raw),process.env.DERIV_D1_DEMO_ACCOUNT_ID||'',Date.now(),true);}
      catch{respond(res,423,'BUY_DISABLED',signing);return true;}
      // Executor verifies the durable consumed hash before opening a read-only recovery socket.
    }
    if (pendings.size >= MAX_INFLIGHT && !isControl) { respond(res,429,'EXECUTOR_BUSY',signing); return true; }
    const w = boot(); if (!w) { respond(res,503,'EXECUTOR_CIRCUIT_OPEN',signing); return true; }
    const id = newId();
    const result = await new Promise(resolve => {
      const timer = setTimeout(() => { if (pendings.has(id)) { pendings.delete(id); resolve({ code:409,status:'EXECUTION_STATUS_UNKNOWN' }); } }, LIMITS.totalMs + 1000);
      const item = { id, resolve: r => { clearTimeout(timer); resolve(r); } };
      if(isControl) {
        clearTimeout(timer);
        const timeoutResult = path === '/demo/diagnostic' ? { code:503,status:'DIAGNOSTIC_TIMEOUT' } : { code:409,status:'KILL_PERSISTENCE_UNKNOWN' };
        const controlTimer=setTimeout(()=>{controls.delete(id);resolve(timeoutResult);},LIMITS.totalMs);
        controls.set(id,{resolve:r=>{clearTimeout(controlTimer);resolve(r);}});
      } else pendings.set(id, item);
      w.postMessage({ id, request: { method:'POST',path,headers: req.headers,raw } });
    });
    respond(res,result.code,path === '/demo/session-diagnostic' ? result : result.status,signing);
  } catch { respond(res,400,'INVALID_OR_UNAUTHENTICATED_REQUEST',signing); }
  finally { readers--; }
  return true;
}