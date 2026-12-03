import WebSocket from 'ws';
import { LIMITS, demoUrl, fail } from './protocol.js';

// Separate ephemeral socket: never shares the collector transport, queues or request ids.
export class DemoSocket {
  constructor(Socket = WebSocket) { this.Socket = Socket; this.seq = 0; this.pending = new Map(); this.closed = true; }
  async connect(url) {
    const target = demoUrl(url);
    if (!this.closed) fail('DEMO_SOCKET_BUSY');
    const ws = new this.Socket(target, { handshakeTimeout: LIMITS.connectMs, followRedirects: false,
      maxPayload: 32768, perMessageDeflate: false });
    this.ws = ws; this.closed = false;
    ws.on('error', () => this.rejectPending());
    ws.on('close', () => { this.closed = true; this.rejectPending(); });
    ws.on('message', raw => {
      let m; try { m = JSON.parse(raw.toString()); } catch { this.rejectPending(); return; }
      const item = this.pending.get(m.req_id); if (!item) return;
      this.pending.delete(m.req_id); clearTimeout(item.timer);
      if (m.error || m.msg_type !== item.type) item.reject(new Error('DERIV_INVALID_RESPONSE'));
      else item.resolve(m);
    });
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => { ws.terminate(); reject(new Error('DEMO_CONNECT_TIMEOUT')); }, LIMITS.connectMs);
      const cleanup = () => { clearTimeout(timer); ws.off('open', open); ws.off('error', error); ws.off('close', error); };
      const open = () => { cleanup(); resolve(); };
      const error = () => { cleanup(); reject(new Error('DEMO_CONNECT_FAILED')); };
      ws.once('open', open); ws.once('error', error); ws.once('close', error);
    });
  }
  rejectPending() {
    for (const p of this.pending.values()) { clearTimeout(p.timer); p.reject(new Error('DEMO_DISCONNECTED')); }
    this.pending.clear();
  }
  async rpc(body, type, timeout = LIMITS.rpcMs) {
    const keys = Object.keys(body);
    const schemas = { balance: ['balance'], proposal: ['proposal','amount','basis','contract_type','currency','duration','duration_unit','underlying_symbol'],
      buy: ['buy','price'], proposal_open_contract: ['proposal_open_contract','contract_id'],
      statement: ['statement','limit','description','date_from','date_to','offset'] };
    if (!schemas[type] || keys.length !== schemas[type].length || keys.some(k => !schemas[type].includes(k))) fail('FORBIDDEN_DERIV_MESSAGE');
    if (type==='statement' && (!Number.isSafeInteger(body.offset)||body.offset<0||body.offset>175||body.limit!==25||body.description!==1||
        !Number.isSafeInteger(body.date_from)||!Number.isSafeInteger(body.date_to)||body.date_to<=body.date_from||body.date_to-body.date_from>7200)) fail('FORBIDDEN_DERIV_MESSAGE');
    if (this.closed || this.ws?.readyState !== 1 || this.pending.size) fail('DEMO_DISCONNECTED');
    const id = ++this.seq;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error('DEMO_RPC_TIMEOUT')); }, timeout);
      this.pending.set(id, { type, resolve, reject, timer });
      try { this.ws.send(JSON.stringify({ ...body, req_id: id }), error => {
        if (error) { clearTimeout(timer); this.pending.delete(id); reject(new Error('DEMO_SEND_FAILED')); }
      }); } catch { clearTimeout(timer); this.pending.delete(id); reject(new Error('DEMO_SEND_FAILED')); }
    });
  }
  close() { this.closed = true; this.rejectPending(); this.ws?.terminate(); }
}