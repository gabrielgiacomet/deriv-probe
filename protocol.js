import { createHash, createHmac, timingSafeEqual, randomUUID } from 'node:crypto';

export const AUTHORIZATION = 'D1_BI15_CONTINUOUS_DEMO';
export const ROLLBACK_AUTHORIZATION_V15 = 'D1_BI15_ONE_CONTRACT'; // never accepted by V16
export const BUILD = 'DERIV_D1_RAILWAY_V16_REV2_PARITY_LOW_LATENCY';
export const REVISION = 'V16_REV2_ECONOMIC_PARITY_PERSISTENT_SESSION';
export const BUY_ENABLED = true;
export const DEMO_EXECUTION = false;
export const OPERATIONAL_INFLUENCE = 'ZERO';
export const NEW_RECURRING_COSTS = false;
export const REAL_EXECUTION = false;
export const LIMITS = Object.freeze({ // stake/duration/contracts come only from the signed canonical config
 
  maxBodyBytes: 16384, clockSkewMs: 30000, intentAgeMs: 60000, connectMs: 5000,
  rpcMs: 5000, brokerMs: 5000, bodyMs: 2000, totalMs: 20000, monitorMs: 1200000,
  // REV2 persistent Demo session (Deriv best practices: one reused socket, ping keepalive, backoff with jitter).
  pingMs: 30000, pongMs: 10000, identityMaxAgeMs: 600000, sessionWaitMs: 6000, backoffBaseMs: 1000, backoffCapMs: 30000,
  monitorRetryMs: 5000, settleLagMs: 2000, nonceMemoryMs: 90000,
  // REV2.1: a settled contract whose statement rows are not published yet is re-read, read-only, at most this many
  // times and never past the monitor window (2+4+8+15+30+30+30 s = 119 s at most).
  statementAttempts: 8, statementRetryMs: Object.freeze([2000, 4000, 8000, 15000, 30000]),
  // REV2.1 governance: the durable hold report is retried a few times when the broker is unreachable (the local block
  // is immediate and the database also detects an overdue contract by itself).
  holdAttempts: 3, holdRetryMs: Object.freeze([2000, 4000]) });
export const PAIRS = Object.freeze(['EUR/USD', 'GBP/USD', 'USD/JPY', 'AUD/USD', 'USD/CAD', 'EUR/GBP']);
export const sha = (s) => createHash('sha256').update(s).digest('hex');
export const newId = () => randomUUID();
export function fail(code) { throw new Error(code); }
export function validAppId(value) {
  return typeof value === 'string' && /^[a-zA-Z0-9_-]{1,64}$/.test(value);
}
export function equal(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const x = Buffer.from(a), y = Buffer.from(b);
  return x.length === y.length && timingSafeEqual(x, y);
}
export function signature(secret, method, path, ts, nonce, body) {
  return createHmac('sha256', secret).update(['D1-HMAC-V1', method, path, ts, nonce, sha(body)].join('\n')).digest('hex');
}
export function signedHeaders(secret, method, path, body, now = Date.now(), nonce = newId()) {
  const ts = String(now);
  return { authorization: `Bearer ${secret}`, 'content-type': 'application/json',
    'x-d1-timestamp': ts, 'x-d1-nonce': nonce,
    'x-d1-signature': signature(secret, method, path, ts, nonce, body) };
}
export function authenticate(headers, method, path, body, secret, now = Date.now()) {
  const ts = headers['x-d1-timestamp'], nonce = headers['x-d1-nonce'];
  if (!secret || secret.length < 32 || !equal(headers.authorization, `Bearer ${secret}`) ||
      typeof ts !== 'string' || !/^\d{13}$/.test(ts) || Math.abs(now - Number(ts)) > LIMITS.clockSkewMs ||
      typeof nonce !== 'string' || !/^[a-zA-Z0-9-]{16,80}$/.test(nonce) ||
      !equal(headers['x-d1-signature'], signature(secret, method, path, ts, nonce, body))) fail('AUTHENTICATION_FAILED');
  return nonce;
}
export function demoUrl(raw) {
  let u; try { u = new URL(raw); } catch { fail('INVALID_DEMO_SESSION'); }
  const keys = [...u.searchParams.keys()];
  if (u.protocol !== 'wss:' || u.hostname !== 'api.derivws.com' || u.port || u.username || u.password ||
      u.hash || u.pathname !== '/trading/v1/options/ws/demo' || keys.length !== 1 || keys[0] !== 'otp' ||
      !u.searchParams.get('otp') || u.searchParams.get('otp').length > 2048) fail('INVALID_DEMO_SESSION');
  return u.href;
}
// V16: no fixed trading window here; the executor checks the signed canonical config window (configWindowOpen).
export function validatePayload(p, accountId, now = Date.now(), recovery = false) {
  const allowed = ['authorizationId','intentId','accountId','pair','direction','durationMinutes','stakeCents',
    'decisionAt','validUntil','sessionUrl','sessionId','configHash'];
  // REV2: a fresh execution carries the database snapshot the application already read (same HMAC as the request),
  // so the executor needs no status round trip before the proposal. Recovery never carries one.
  const keys = p && typeof p === 'object' && !Array.isArray(p) ? Object.keys(p).filter(k => k !== 'snapshot') : null;
  if (!keys || keys.some(k => !allowed.includes(k)) || keys.length !== allowed.length ||
      (p.snapshot !== undefined && (recovery || !p.snapshot || typeof p.snapshot !== 'object' || Array.isArray(p.snapshot))) || p.authorizationId !== AUTHORIZATION ||
      !/^[a-f0-9-]{36}$/i.test(p.intentId) || !/^[a-f0-9-]{36}$/i.test(p.sessionId) || !/^DOT\d+$/.test(accountId || '') || p.accountId !== accountId ||
      !PAIRS.includes(p.pair) || !['CALL','PUT'].includes(p.direction) || !Number.isSafeInteger(p.durationMinutes) || p.durationMinutes < 1 || p.durationMinutes > 1440 ||
      !Number.isSafeInteger(p.stakeCents) || p.stakeCents < 35 || p.stakeCents > 100000 ||
      typeof p.configHash !== 'string' || !/^[a-f0-9]{64}$/.test(p.configHash) ||
      !Number.isSafeInteger(p.decisionAt) || !Number.isSafeInteger(p.validUntil) ||
      p.validUntil <= p.decisionAt || p.validUntil - p.decisionAt > LIMITS.intentAgeMs ||
      (!recovery && (p.decisionAt > now || now - p.decisionAt > LIMITS.intentAgeMs || p.validUntil <= now)))
    fail('INVALID_D1_INTENT');
  demoUrl(p.sessionUrl);
  return p;
}
export function intentHash(p) {
  // OTP is transient and never enters persistent identity or evidence.
  return sha(JSON.stringify([p.authorizationId,p.intentId,p.accountId,p.pair,p.direction,
    p.durationMinutes,p.stakeCents,p.decisionAt,p.validUntil,p.configHash]));
}
export function cents(n) {
  const s = typeof n === 'number' && Number.isFinite(n) ? String(n) : n;
  if (typeof s !== 'string' || !/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]{1,2})?$/.test(s)) fail('INVALID_MONEY');
  const negative=s.startsWith('-'), [whole,fraction='']=s.replace(/^-/,'').split('.');
  const amount=(BigInt(whole)*100n+BigInt(fraction.padEnd(2,'0')))*(negative?-1n:1n);
  if(amount>BigInt(Number.MAX_SAFE_INTEGER)||amount<BigInt(Number.MIN_SAFE_INTEGER))fail('INVALID_MONEY');
  return Number(amount);
}