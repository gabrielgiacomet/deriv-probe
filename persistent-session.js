import WebSocket from 'ws';
import { LIMITS, demoUrl, cents, fail } from './protocol.js';

// V16 REV2 — one authenticated Demo WebSocket, reused by every fresh execution and by the monitors of the
// contracts it bought (developers.deriv.com/docs/best-practices: single connection, req_id multiplexing,
// periodic ping, backoff with jitter, a fresh single-use OTP URL for every reconnect).
// The socket is NOT a buy authorization: every intent still passes its own snapshot, quote, policy, atomic
// database commit and kill checks. Never shares the public collector transport, never connects to a Real URL
// (demoUrl accepts only wss://api.derivws.com/trading/v1/options/ws/demo?otp=...).
export const SCHEMAS = Object.freeze({ balance: ['balance'], ping: ['ping'],
  proposal: ['proposal', 'amount', 'basis', 'contract_type', 'currency', 'duration', 'duration_unit', 'underlying_symbol'],
  buy: ['buy', 'price'], proposal_open_contract: ['proposal_open_contract', 'contract_id'],
  statement: ['statement', 'limit', 'description', 'date_from', 'date_to', 'offset'] });
// Official limits per authenticated user and minute (developers.deriv.com/docs/limits, read 2026-12-16):
// proposal/proposal_open_contract/buy/sell 80, statement 30, other calls 220; ping is exempt. The local budgets stay
// below them and monitors can never use the share reserved for new proposals and buys.
export const BUCKETS = Object.freeze({
  trading: Object.freeze({ types: ['proposal', 'buy', 'proposal_open_contract'], perMinute: 60, monitorShare: 40 }),
  statement: Object.freeze({ types: ['statement'], perMinute: 20, monitorShare: 20 }),
  other: Object.freeze({ types: ['balance'], perMinute: 60, monitorShare: 60 }) });
// A monitor waits and retries on these; a fresh execution never retries anything.
export const RETRYABLE = Object.freeze(['SESSION_NOT_READY', 'DEMO_DISCONNECTED', 'DEMO_RPC_TIMEOUT', 'DEMO_SEND_FAILED', 'DERIV_LOCAL_RATE_LIMIT', 'DERIV_RATE_LIMIT']);
const codeOf = e => typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'DEMO_CONNECT_FAILED';
const demoIdentity = (b, accountId) => !!b && b.loginid === accountId && b.currency === 'USD' && (b.is_virtual === undefined || b.is_virtual === 1);

export class PersistentSession {
  constructor({ accountId, Socket = WebSocket, now = Date.now, random = Math.random, heartbeat = true, log = () => {}, timeouts = {} }) {
    this.t = Object.freeze({ connectMs: LIMITS.connectMs, rpcMs: LIMITS.rpcMs, pongMs: LIMITS.pongMs, sessionWaitMs: LIMITS.sessionWaitMs, ...timeouts }); // offline tests shorten the waits only
    this.accountId = accountId; this.Socket = Socket; this.now = now; this.random = random; this.heartbeatEnabled = heartbeat; this.log = log;
    this.state = 'DISCONNECTED'; this.generation = 0; this.ws = null; this.pending = new Map(); this.seq = 0; this.connecting = null;
    this.failures = 0; this.nextAttemptAt = 0; this.identity = null; this.connections = 0; this.windows = new Map(); this.timer = null; this.lastPongAt = null;
  }
  status() { return { state: this.state, generation: this.generation, connections: this.connections, failures: this.failures, pending: this.pending.size,
    verifiedAt: this.identity?.verifiedAt ?? null, lastPongAt: this.lastPongAt, nextAttemptAt: this.nextAttemptAt }; }
  lease(reused) { return Object.freeze({ generation: this.generation, reused, sessionId: this.identity.sessionId, verifiedAt: this.identity.verifiedAt, balanceCents: this.identity.balanceCents }); }
  valid(lease) { return this.state === 'READY' && !!lease && lease.generation === this.generation; }

  // sessionUrl is the single-use OTP URL the application issued for THIS intent. It is consumed only when no
  // verified session exists; otherwise it simply expires unused.
  async acquire({ sessionUrl, sessionId }) {
    if (this.state === 'READY') return this.lease(true);
    if (this.connecting) {
      let timer; const done = await Promise.race([this.connecting.then(() => true, () => false), new Promise(r => { timer = setTimeout(() => r(null), this.t.sessionWaitMs); })]);
      clearTimeout(timer);
      if (this.state === 'READY') return this.lease(true);
      if (done === null || this.connecting) fail('SESSION_NOT_READY'); // never buys while a connection is still being established
    }
    if (this.now() < this.nextAttemptAt) fail('SESSION_BACKOFF');
    const attempt = this.open(sessionUrl, sessionId); this.connecting = attempt;
    try { await attempt; } finally { if (this.connecting === attempt) this.connecting = null; }
    return this.lease(false);
  }
  async open(url, sessionId) {
    const gen = ++this.generation; this.state = 'CONNECTING';
    try {
      const target = demoUrl(url);
      const ws = new this.Socket(target, { handshakeTimeout: this.t.connectMs, followRedirects: false, maxPayload: 65536, perMessageDeflate: false });
      this.ws = ws;
      ws.on('error', () => this.drop(gen, 'SOCKET_ERROR')); ws.on('close', () => this.drop(gen, 'SOCKET_CLOSED'));
      ws.on('message', raw => this.receive(gen, raw));
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => { cleanup(); reject(new Error('DEMO_CONNECT_TIMEOUT')); }, this.t.connectMs);
        const cleanup = () => { clearTimeout(timer); ws.off('open', open); ws.off('error', error); ws.off('close', error); };
        const open = () => { cleanup(); resolve(); }, error = () => { cleanup(); reject(new Error('DEMO_CONNECT_FAILED')); };
        ws.once('open', open); ws.once('error', error); ws.once('close', error);
      });
      if (gen !== this.generation || this.state !== 'CONNECTING') fail('DEMO_DISCONNECTED');
      this.state = 'VERIFYING';
      const b = (await this.send({ balance: 1 }, 'balance', gen)).balance;
      if (!demoIdentity(b, this.accountId)) fail('DEMO_IDENTITY_NOT_PROVEN');
      if (gen !== this.generation || this.state !== 'VERIFYING') fail('DEMO_DISCONNECTED');
      this.identity = { sessionId, verifiedAt: this.now(), balanceCents: cents(b.balance) };
      this.state = 'READY'; this.failures = 0; this.nextAttemptAt = 0; this.connections++; this.lastPongAt = this.now();
      if (this.heartbeatEnabled) { this.timer = setInterval(() => { void this.heartbeat(); }, LIMITS.pingMs); this.timer.unref?.(); }
      this.log({ event: 'SESSION_READY', generation: gen, connections: this.connections });
    } catch (e) {
      const code = codeOf(e);
      this.drop(gen, code, true); this.failures++;
      // Backoff with jitter: the first failure may be retried by the next intent with its own fresh OTP; then 1,2,4,…,30 s.
      const delay = this.failures <= 1 ? 0 : Math.min(LIMITS.backoffCapMs, LIMITS.backoffBaseMs * 2 ** (this.failures - 2));
      this.nextAttemptAt = this.now() + Math.round(delay * (1 + this.random() * 0.2));
      throw new Error(code);
    }
  }
  drop(gen, why, force = false) {
    if (gen !== this.generation || (this.state === 'DISCONNECTED' && !force)) return;
    const was = this.state; this.state = 'DISCONNECTED'; this.identity = null;
    if (this.timer) { clearInterval(this.timer); this.timer = null; }
    for (const p of this.pending.values()) { clearTimeout(p.timer); p.reject(new Error('DEMO_DISCONNECTED')); }
    this.pending.clear();
    try { this.ws?.terminate(); } catch { /* already gone */ }
    this.ws = null;
    if (was === 'READY') this.log({ event: 'SESSION_LOST', generation: gen, reason: why });
  }
  receive(gen, raw) {
    if (gen !== this.generation) return;
    let m; try { m = JSON.parse(raw.toString()); } catch { this.drop(gen, 'MALFORMED_MESSAGE'); return; }
    const item = this.pending.get(m?.req_id); if (!item) return; // late or unsolicited message: never matched to another request
    this.pending.delete(m.req_id); clearTimeout(item.timer);
    if (m.error) { const e = new Error(m.error.code === 'RateLimit' ? 'DERIV_RATE_LIMIT' : 'DERIV_INVALID_RESPONSE');
      e.derivCode = typeof m.error.code === 'string' && /^[A-Za-z0-9_]{1,40}$/.test(m.error.code) ? m.error.code : null; item.reject(e); }
    else if (m.msg_type !== item.type) item.reject(new Error('DERIV_INVALID_RESPONSE'));
    else item.resolve(m);
  }
  send(body, type, gen) {
    if (gen !== this.generation || !this.ws || this.ws.readyState !== 1) fail('DEMO_DISCONNECTED');
    const id = ++this.seq;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.pending.delete(id); reject(new Error('DEMO_RPC_TIMEOUT')); }, type === 'ping' ? this.t.pongMs : this.t.rpcMs);
      this.pending.set(id, { type, resolve, reject, timer });
      const failed = () => { if (this.pending.delete(id)) { clearTimeout(timer); reject(new Error('DEMO_SEND_FAILED')); } };
      try { this.ws.send(JSON.stringify({ ...body, req_id: id }), error => { if (error) failed(); }); } catch { failed(); }
    });
  }
  take(type, priority) {
    const [name, b] = Object.entries(BUCKETS).find(([, v]) => v.types.includes(type)) ?? []; if (!b) fail('FORBIDDEN_DERIV_MESSAGE');
    const t = this.now(), w = (this.windows.get(name) ?? []).filter(x => t - x < 60000);
    if (w.length >= b.perMinute || (priority === 'monitor' && w.length >= b.monitorShare)) { this.windows.set(name, w); fail('DERIV_LOCAL_RATE_LIMIT'); }
    w.push(t); this.windows.set(name, w);
  }
  // lease: pass it for a command that must run on the SAME connection that produced the proposal (the buy).
  async rpc(body, type, lease = null, priority = 'trade') {
    if (this.state !== 'READY' || (lease && lease.generation !== this.generation)) fail('SESSION_NOT_READY');
    const keys = Object.keys(body ?? {}), schema = SCHEMAS[type];
    if (!schema || type === 'ping' || keys.length !== schema.length || keys.some(k => !schema.includes(k))) fail('FORBIDDEN_DERIV_MESSAGE');
    if (type === 'statement' && (!Number.isSafeInteger(body.offset) || body.offset < 0 || body.offset > 175 || body.limit !== 25 || body.description !== 1 ||
        !Number.isSafeInteger(body.date_from) || !Number.isSafeInteger(body.date_to) || body.date_to <= body.date_from || body.date_to - body.date_from > 7200)) fail('FORBIDDEN_DERIV_MESSAGE');
    this.take(type, priority);
    return this.send(body, type, this.generation);
  }
  // Keepalive + silent-disconnect detection; the Demo identity is proven again at most every identityMaxAgeMs.
  async heartbeat() {
    if (this.state !== 'READY') return false;
    const gen = this.generation;
    try {
      const m = await this.send({ ping: 1 }, 'ping', gen);
      if (m.ping !== 'pong') fail('DERIV_INVALID_RESPONSE');
      this.lastPongAt = this.now();
      if (this.now() - this.identity.verifiedAt >= LIMITS.identityMaxAgeMs) {
        this.take('balance', 'monitor');
        const b = (await this.send({ balance: 1 }, 'balance', gen)).balance;
        if (!demoIdentity(b, this.accountId)) { this.drop(gen, 'DEMO_IDENTITY_NOT_PROVEN'); return false; }
        if (gen === this.generation && this.identity) this.identity = { ...this.identity, verifiedAt: this.now(), balanceCents: cents(b.balance) };
      }
      return true;
    } catch (e) { if (e?.message !== 'DERIV_LOCAL_RATE_LIMIT') this.drop(gen, 'HEARTBEAT_FAILED'); return false; }
  }
  close() { this.drop(this.generation, 'CLOSED'); }
}
