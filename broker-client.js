import { AUTHORIZATION, signedHeaders, equal, signature, LIMITS, fail } from './protocol.js';
import { safeEvidence } from './telemetry.js';

export class BrokerClient {
  constructor({ secret, url, fetcher = fetch, now = Date.now }) {
    const u = new URL(url);
    if (u.protocol !== 'https:' || u.hostname !== 'capitaltrading.lovable.app' ||
        u.pathname !== '/api/public/deriv-d1/broker' || u.search || u.hash || u.username || u.password || u.port)
      fail('INVALID_BROKER_URL');
    this.url = u.href; this.path = u.pathname; this.secret = secret; this.fetcher = fetcher; this.now = now;
  }
  async call(action, data) {
    const body = JSON.stringify({ action, ...data });
    const headers = signedHeaders(this.secret, 'POST', this.path, body, this.now());
    let r;
    try { r = await this.fetcher(this.url, { method: 'POST', headers, body, redirect: 'manual', signal: AbortSignal.timeout(LIMITS.brokerMs) }); }
    catch { fail('BROKER_UNAVAILABLE'); } // unreachable or timed out: one code, never provider text
    // Never return/log provider text, OTP, headers or credentials.
    if (!r.ok && r.status !== 409 && r.status !== 429) fail('BROKER_UNAVAILABLE');
    const reader = r.body?.getReader(); if (!reader) fail('BROKER_INVALID_RESPONSE');
    let text = '', bytes = 0;
    let timer;
    const timeout = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('BROKER_BODY_TIMEOUT')), LIMITS.brokerMs); });
    try {
      const decoder = new TextDecoder();
      while (true) { const chunk = await Promise.race([reader.read(),timeout]); if (chunk.done) break;
        bytes += chunk.value.length; if (bytes > LIMITS.maxBodyBytes) fail('BROKER_INVALID_RESPONSE');
        text += decoder.decode(chunk.value, { stream: true }); }
      text += decoder.decode();
    } finally { clearTimeout(timer); await reader.cancel().catch(() => {}); }
    const expected = signature(this.secret, 'RESPONSE', this.path, headers['x-d1-timestamp'], headers['x-d1-nonce'], text);
    if (!equal(r.headers.get('x-d1-signature'), expected)) fail('BROKER_INVALID_SIGNATURE');
    let result; try { result = JSON.parse(text); } catch { fail('BROKER_INVALID_RESPONSE'); }
    if (!result || typeof result !== 'object' || result.protocol !== 'D1-BROKER-V1') fail('BROKER_INVALID_RESPONSE');
    if (r.status === 429) {
      // REV2.2: the application asks the executor to wait before the next session request (busy lease, rate limit,
      // Deriv unavailable). The delay it names is honoured, within sane bounds.
      if (result.status === 'SESSION_RETRY_LATER') { const e = new Error('SESSION_RETRY_LATER');
        e.retryAfterMs = Number.isSafeInteger(result.retryAfterMs) ? Math.min(600000, Math.max(100, result.retryAfterMs)) : 5000;
        e.reason = typeof result.reason === 'string' && /^[A-Z0-9_]{3,80}$/.test(result.reason) ? result.reason : 'UNCLASSIFIED'; throw e; }
      if (!['DIAGNOSTIC_RATE_LIMIT','DIAGNOSTIC_BUSY'].includes(result.status)) fail('BROKER_INVALID_RESPONSE');
      fail(result.status);
    }
    if (r.status === 409) {
      // REV2: a SIGNED refusal proves the database rejected the command and committed nothing. It keeps its reason code.
      if (result.status === 'FINANCIAL_COMMAND_BLOCKED') { const e = new Error('FINANCIAL_COMMAND_BLOCKED');
        e.reason = typeof result.reason === 'string' && /^[A-Z0-9_]{3,80}$/.test(result.reason) ? result.reason : 'UNCLASSIFIED'; throw e; }
      if (result.status !== 'REPLAY_OR_TIMESTAMP_REJECTED') fail('BROKER_INVALID_RESPONSE');
      fail('REPLAY_OR_TIMESTAMP_REJECTED');
    }
    return result;
  }
  // REV2.2: every command about a V16 intent travels in ONE envelope that the application answers with ONE database
  // round trip (request replay registration + command, in the same transaction). timing = where the time was spent.
  v16(op, data) { return this.call('v16', { op, ...data }); }
  status(p) { return this.v16('status', { intentId: p.intentId }); }
  // A fresh single-use OTP session issued, bound and recorded by the application. purpose WARM/EXECUTE may trade only
  // through the normal gates; MONITOR/ALTERNATE/RECOVERY exist only for an already consumed contract and work during a
  // suspension. A signed refusal carries its reason; the URL is never logged, stored or returned by this process.
  async session({ purpose, intentId, requestHash, attemptId }) {
    let r;
    try { r = await this.v16('session', { purpose, ...(intentId ? { intentId } : {}), ...(requestHash ? { requestHash, attemptId } : {}) }); }
    catch (e) { if (e?.message !== 'FINANCIAL_COMMAND_BLOCKED') throw e; const x = new Error('SESSION_REFUSED'); x.reason = e.reason; throw x; }
    if (r?.status !== 'SESSION_ISSUED' || typeof r.sessionUrl !== 'string' || typeof r.sessionId !== 'string' || !/^[a-f0-9-]{36}$/i.test(r.sessionId) ||
        !Number.isSafeInteger(r.otpRequestedAt) || !Number.isSafeInteger(r.otpRespondedAt) || typeof r.appId !== 'string') fail('BROKER_INVALID_RESPONSE');
    return { sessionUrl: r.sessionUrl, sessionId: r.sessionId, appId: r.appId, otpRequestedAt: r.otpRequestedAt, otpRespondedAt: r.otpRespondedAt };
  }
  diagnostic() { return this.call('diagnostic', {}); }
  async replay(nonce, timestamp, path) {
    const res = await this.call('replay', { nonce, timestamp, path });
    if (res.authorizationId !== AUTHORIZATION || res.accepted !== true) fail('BROKER_INVALID_RESPONSE');
    return res;
  }
  // REV2: replay registration + quote validation + reservation + claim in ONE database transaction (one round trip).
  commit(p, hash, nonce, timestamp, attemptId, q, preBuy, sessionId = p.sessionId) {
    return this.v16('commit', { intentId: p.intentId, sessionId, requestHash: hash, nonce, timestamp, attemptId,
      accountId: p.accountId, pair: p.pair, direction: p.direction, stakeCents: p.stakeCents, durationMinutes: p.durationMinutes,
      decisionAt: p.decisionAt, validUntil: p.validUntil, preBuy,
      quote: Object.fromEntries(['proposalId','askCents','payoutCents','receivedAt','proposalSpotTime','officialStart','officialExpiration'].map(k => [k, q[k]])) });
  }
  // REV2: an unsent intent always ends with a durable reason and, when a quote was read, with what was evaluated.
  close(p, detail) { return this.v16('close', { intentId: p.intentId, ...detail }); }
  // REV2.1: exact follow-up failure of ONE consumed contract. critical=true opens its durable hold in the database.
  hold(p, hash, attemptId, detail) { return this.v16('hold', { intentId: p.intentId, requestHash: hash, attemptId, ...detail }); }
  kill() { return this.call('kill',{}); }
  event(p, hash, attemptId, state, evidence = {}) {
    return this.v16('event', { intentId: p.intentId, requestHash: hash, attemptId, state, evidence:safeEvidence(evidence) });
  }
}