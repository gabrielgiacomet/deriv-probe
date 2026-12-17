import { LIMITS, fail } from './protocol.js';

// V16 REV2.2 — session renewal owned by the executor. Until REV2.1 the persistent connection could only be opened with
// the single-use OTP of a NEW execution, so a contract whose connection died after the last signal of the hour waited
// for a signal that never came (incident of 2026-12-17, contract 24144903099). Here the executor asks the application
// for a fresh single-use OTP itself. The application issues it only through its own database rules (exact Demo account,
// one issuance at a time, rate limited, bound to the contract when the purpose is a contract) and records it.
//   - one renewal in flight per connection: every waiting reader shares it (no reconnection storm);
//   - jittered backoff between failures, at most LIMITS.renewMaxPerWindow per LIMITS.renewWindowMs;
//   - a 429 of the application (busy or rate limited) is honoured with the delay it names;
//   - a renewed connection proves the Demo identity again before any reading (PersistentSession.open).
// A renewal is never a buy authorization and never reactivates anything: every execution still passes its own gates.
export const RENEW_TRANSIENT = Object.freeze(['SESSION_BACKOFF', 'SESSION_RETRY_LATER', 'SESSION_RENEWAL_EXHAUSTED', 'SESSION_NOT_READY', 'SESSION_REFUSED',
  'BROKER_UNAVAILABLE', 'BROKER_BODY_TIMEOUT', 'BROKER_TIMEOUT', 'DEMO_CONNECT_FAILED', 'DEMO_CONNECT_TIMEOUT', 'DEMO_DISCONNECTED', 'DEMO_RPC_TIMEOUT', 'DEMO_SEND_FAILED']);
export const PURPOSES = Object.freeze(['WARM', 'EXECUTE', 'MONITOR', 'ALTERNATE', 'RECOVERY']);
const codeOf = e => typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'BROKER_UNAVAILABLE';

export class SessionRenewer {
  constructor({ broker, now = Date.now, random = Math.random, log = () => {} }) {
    this.broker = broker; this.now = now; this.random = random; this.log = log; this.states = new WeakMap(); this.renewals = 0;
  }
  of(session) { let s = this.states.get(session); if (!s) { s = { inFlight: null, failures: 0, nextAt: 0, attempts: [], last: null }; this.states.set(session, s); } return s; }
  status(session) { const s = this.of(session); return { failures: s.failures, nextAt: s.nextAt, attemptsInWindow: s.attempts.filter(x => this.now() - x < LIMITS.renewWindowMs).length, last: s.last }; }
  // request: { purpose, intentId?, requestHash?, attemptId? }. Resolves with the lease of a READY, re-verified connection.
  async ensure(session, request) {
    if (session.state === 'READY') return session.lease(true);
    if (!PURPOSES.includes(request?.purpose)) fail('FORBIDDEN_SESSION_PURPOSE');
    const s = this.of(session);
    if (!s.inFlight) s.inFlight = this.renew(session, s, request).finally(() => { s.inFlight = null; });
    return s.inFlight;
  }
  async renew(session, s, request) {
    // Another opening already in progress on this connection (a per-intent OTP of the REV2.1 hand-over): wait for it.
    if (session.connecting) { try { await session.connecting; } catch { /* its own failure is reported to its own caller */ } if (session.state === 'READY') return session.lease(true); }
    const t = this.now();
    if (t < s.nextAt || t < session.nextAttemptAt) fail('SESSION_BACKOFF');
    s.attempts = s.attempts.filter(x => t - x < LIMITS.renewWindowMs);
    if (s.attempts.length >= LIMITS.renewMaxPerWindow) { s.nextAt = s.attempts[0] + LIMITS.renewWindowMs; fail('SESSION_RENEWAL_EXHAUSTED'); }
    s.attempts.push(t);
    const started = t;
    try {
      const issued = await this.broker.session(request);
      const lease = await session.acquire({ sessionUrl: issued.sessionUrl, sessionId: issued.sessionId,
        meta: { appId: issued.appId, otpRequestedAt: issued.otpRequestedAt, otpRespondedAt: issued.otpRespondedAt, purpose: request.purpose } });
      s.failures = 0; s.nextAt = 0; this.renewals++; s.last = { ok: true, purpose: request.purpose, at: this.now(), ms: this.now() - started };
      this.log({ event: 'SESSION_RENEWED', session: session.name, purpose: request.purpose, intentId: request.intentId ?? null, generation: lease.generation, ms: this.now() - started });
      return lease;
    } catch (e) {
      const code = codeOf(e); s.failures++;
      // The application's own delay wins; otherwise jittered exponential backoff. A signed refusal waits longer.
      const base = Number.isSafeInteger(e?.retryAfterMs) ? e.retryAfterMs : code === 'SESSION_REFUSED' ? LIMITS.renewRefusedMs : LIMITS.renewBackoffMs[Math.min(s.failures, LIMITS.renewBackoffMs.length - 1)];
      s.nextAt = this.now() + Math.round(base * (1 + this.random() * LIMITS.backoffJitter));
      s.last = { ok: false, purpose: request.purpose, at: this.now(), code, reason: typeof e?.reason === 'string' ? e.reason : null };
      this.log({ event: 'SESSION_RENEWAL_FAILED', session: session.name, purpose: request.purpose, intentId: request.intentId ?? null, code, reason: s.last.reason, failures: s.failures, retryInMs: s.nextAt - this.now() });
      const err = new Error(code); if (typeof e?.reason === 'string') err.reason = e.reason; throw err;
    }
  }
}
