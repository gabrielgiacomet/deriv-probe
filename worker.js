import { parentPort } from 'node:worker_threads';
import { Executor } from './executor.js';
import { BrokerClient } from './broker-client.js';
import { DemoSocket } from './demo-socket.js';
import { BUY_ENABLED } from './protocol.js';

let executor;
try {
  const secret = process.env.DERIV_EXECUTOR_SHARED_SECRET || '';
  const broker = new BrokerClient({ secret, url: process.env.DERIV_D1_BROKER_URL || '' });
  executor = new Executor({ secret, accountId: process.env.DERIV_D1_DEMO_ACCOUNT_ID || '', broker,
    socketFactory: () => new DemoSocket(), enabled: BUY_ENABLED });
} catch { /* Missing configuration is a blocked executor, never a collector failure. */ }

parentPort?.on('message', async msg => {
  if (!msg || typeof msg.id !== 'string') return;
  try {
    const result = executor ? await executor.handle(msg.request) : { code: 503, status: 'EXECUTOR_CONFIGURATION_PENDING' };
    parentPort?.postMessage({ id: msg.id, result });
  } catch { parentPort?.postMessage({ id: msg.id, result: { code: 503, status: 'EXECUTOR_BLOCKED' } }); }
});