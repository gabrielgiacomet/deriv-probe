import { parentPort } from 'node:worker_threads';
import { createWorkerRuntime } from './worker-runtime.js';

let dispatch;
try {
  const secret = process.env.DERIV_EXECUTOR_SHARED_SECRET || '';
  dispatch = createWorkerRuntime({ secret, accountId: process.env.DERIV_D1_DEMO_ACCOUNT_ID || '', brokerUrl: process.env.DERIV_D1_BROKER_URL || '', enabled:false });
} catch { /* Missing configuration is a blocked executor, never a collector failure. */ }

parentPort?.on('message', async msg => {
  if (!msg || typeof msg.id !== 'string') return;
  try {
    const result = dispatch ? await dispatch(msg.request) : { code: 503, status: 'EXECUTOR_CONFIGURATION_PENDING' };
    parentPort?.postMessage({ id: msg.id, result });
  } catch (e) { const codes = {REPLAY_OR_TIMESTAMP_REJECTED:409,DIAGNOSTIC_RATE_LIMIT:429,DIAGNOSTIC_BUSY:429,AUTHENTICATION_FAILED:401}; parentPort?.postMessage({ id: msg.id, result: { code: codes[e?.message] ?? 503, status: Object.hasOwn(codes,e?.message) ? e.message : 'READ_ONLY_DIAGNOSTIC_FAILED' } }); }
});