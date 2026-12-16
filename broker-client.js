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
    const r = await this.fetcher(this.url, { method: 'POST', headers, body, redirect: 'manual',
      signal: AbortSignal.timeout(LIMITS.brokerMs) });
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
  status(p) { return this.call('status', { intentId: p.intentId }); }
  diagnostic() { return this.call('diagnostic', {}); }
  async replay(nonce, timestamp, path) {
    const res = await this.call('replay', { nonce, timestamp, path });
    if (res.authorizationId !== AUTHORIZATION || res.accepted !== true) fail('BROKER_INVALID_RESPONSE');
    return res;
  }
  reservePreflight(p, q) { return this.call('reserve_preflight', {intentId:p.intentId,sessionId:p.sessionId,quote:Object.fromEntries(['proposalId','askCents','payoutCents','receivedAt','proposalSpotTime','officialStart','officialExpiration'].map(k=>[k,q[k]]))}); }
  abandonUnsent(p) { return this.call('abandon_unsent',{intentId:p.intentId}); }
  // REV2: replay registration + quote validation + reservation + claim in ONE database transaction (one round trip).
  commit(p, hash, nonce, timestamp, attemptId, q, preBuy) {
    return this.call('commit', { intentId: p.intentId, sessionId: p.sessionId, requestHash: hash, nonce, timestamp, attemptId,
      accountId: p.accountId, pair: p.pair, direction: p.direction, stakeCents: p.stakeCents, durationMinutes: p.durationMinutes,
      decisionAt: p.decisionAt, validUntil: p.validUntil, preBuy,
      quote: Object.fromEntries(['proposalId','askCents','payoutCents','receivedAt','proposalSpotTime','officialStart','officialExpiration'].map(k => [k, q[k]])) });
  }
  // REV2: an unsent intent always ends with a durable reason and, when a quote was read, with what was evaluated.
  close(p, detail) { return this.call('close', { intentId: p.intentId, ...detail }); }
  // REV2.1: exact follow-up failure of ONE consumed contract. critical=true opens its durable hold in the database.
  hold(p, hash, attemptId, detail) { return this.call('hold', { intentId: p.intentId, requestHash: hash, attemptId, ...detail }); }
  kill() { return this.call('kill',{}); }
  claim(p, hash, nonce, attemptId, preBuy) {
    return this.call('claim', { intentId: p.intentId, requestHash: hash, nonce, attemptId,
      accountId: p.accountId, pair: p.pair, direction: p.direction, stakeCents: p.stakeCents,
      durationMinutes: p.durationMinutes, decisionAt: p.decisionAt, validUntil: p.validUntil,sessionId:p.sessionId,preBuy });
  }
  event(p, hash, attemptId, state, evidence = {}) {
    return this.call('event', { intentId: p.intentId, requestHash: hash, attemptId, state, evidence:safeEvidence(evidence) });
  }
}