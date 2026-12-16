import { Executor } from './executor.js';
import { BrokerClient } from './broker-client.js';
import { DemoSocket } from './demo-socket.js';
import { ReadOnlySession } from './read-only-session.js';
import { PersistentSession } from './persistent-session.js';
import { BUY_ENABLED, BUILD } from './protocol.js';

// The installed worker supplies no fixture options. Offline tests use this same dispatch.
// REV2: one persistent authenticated Demo socket for fresh executions and their monitors; recovery and the
// read-only diagnostic keep their own short-lived sockets.
export function createWorkerRuntime({secret,accountId,brokerUrl,fetcher=fetch,socketFactory=()=>new DemoSocket(),session,enabled=BUY_ENABLED,now=Date.now,wait}) {
  const broker=new BrokerClient({secret,url:brokerUrl,fetcher,now});
  const executor=new Executor({secret,accountId,broker,socketFactory,session:session??new PersistentSession({accountId,now}),enabled,now,...(wait?{wait}:{})});
  const readOnly=new ReadOnlySession({secret,accountId,broker,socketFactory,now});
  return async request=>{
    try {
      if(request.path==='/demo/session-diagnostic')return {code:200,build:BUILD,...await readOnly.handle(request)};
      return await executor.handle(request);
    } catch(error) {
      const codes={REPLAY_OR_TIMESTAMP_REJECTED:409,DIAGNOSTIC_RATE_LIMIT:429,DIAGNOSTIC_BUSY:429,AUTHENTICATION_FAILED:401};
      return {code:codes[error?.message]??503,status:Object.hasOwn(codes,error?.message)?error.message:'READ_ONLY_DIAGNOSTIC_FAILED'};
    }
  };
}