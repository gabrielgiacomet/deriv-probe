import { validateQuote, proposalRequest } from './economics.js';
import { evaluateParity, validatePolicy, ECONOMIC_REJECTIONS } from './economic-policy.js';
import { RETRYABLE } from './persistent-session.js';
import { AUTHORIZATION, authenticate, validatePayload, intentHash, newId, LIMITS, cents, fail, validAppId } from './protocol.js';
import { ackEvidence, identityEvidence, contractEvidence, readStatement, recoverEvidence } from './evidence.js';
import { latencyMetrics } from './telemetry.js';
import { validateConfig, configWindowOpen, admit, INFRASTRUCTURE_SLOT_LIMIT } from './operational-config.js';

// Outcome classes (V16 REV1, kept). Only codes proven pre-send and benign are listed; anything unknown is TECHNICAL.
export const FAULT_LIMIT = 3;
export const BENIGN_REJECTIONS = Object.freeze([...ECONOMIC_REJECTIONS,'EXPOSURE_BLOCKED','OUTSIDE_CONFIG_WINDOW']);
export const INTEGRITY_VIOLATIONS = Object.freeze(['BROKER_INTENT_MISMATCH','CONFIG_INTENT_MISMATCH','RECOVERY_NOT_BOUND',
  'ACK_QUOTE_PARITY_FAILURE','ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW','DEMO_IDENTITY_NOT_PROVEN','STATEMENT_PARITY_FAILURE','INVALID_APP_ID','UNKNOWN_CONTRACT_PENDING_RECONCILIATION',
  // REV2: a policy the executor cannot trust, or a database that disagrees with the executor about the same quote
  'ECONOMIC_POLICY_INVALID','ECONOMIC_POLICY_EXCEEDS_CEILING','ECONOMIC_POLICY_HASH_MISMATCH','ECONOMIC_PARITY_MISMATCH']);
// Read-only states that may clear by themselves moments after an official settlement. Everything else about the
// statement (amounts, contract, duplicates, changed pages, page limit) is final at the first reading.
export const STATEMENT_PENDING = Object.freeze(['STATEMENT_INCOMPLETE','STATEMENT_UNAVAILABLE']);
// REV2.1 governance: what a failed follow-up of a consumed contract means. The kind travels with the exact code to the
// database, where the hold of THAT contract is durable. Anything not listed is an unknown situation.
export const DIVERGENCE_CODES = Object.freeze(['STATEMENT_PARITY_FAILURE','STATEMENT_DUPLICATE_TRANSACTION','STATEMENT_CHANGED_DURING_PAGINATION',
  'INVALID_SETTLEMENT_EVIDENCE','INVALID_CONTRACT_EVIDENCE','CONTRACT_TIME_PARITY_MISMATCH','CONTRACT_PAYOUT_PARITY_MISMATCH','CONTRACT_GEOMETRY_MISMATCH',
  'CONTRACT_DURATION_NOT_VERIFIED','ACK_QUOTE_PARITY_FAILURE','ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW','DEMO_IDENTITY_NOT_PROVEN']);
export const STATEMENT_UNRESOLVED_CODES = Object.freeze(['STATEMENT_PUBLICATION_TIMEOUT','STATEMENT_PAGE_LIMIT_REQUIRES_HUMAN_REVIEW']);
export const holdKind = code => DIVERGENCE_CODES.includes(code) ? 'FINANCIAL_DIVERGENCE' : STATEMENT_UNRESOLVED_CODES.includes(code) ? 'STATEMENT_UNRESOLVED' : 'UNKNOWN_SITUATION';
// A read-only poll of an open contract that fails this way is read again inside the monitor window (never a buy).
export const FOLLOW_TRANSIENT = Object.freeze([...RETRYABLE, 'DERIV_INVALID_RESPONSE']);
const codeOf = e => typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'UNCLASSIFIED_ERROR';
const UUID = /^[a-f0-9-]{36}$/i;
export const EXPOSURE_REASONS = Object.freeze(['MAX_CONCURRENT','MAX_EXPOSURE','DUPLICATE_DECISION']);
// Phase-aware: a rejection is benign only before any claim/send and outside recovery.
export function classifyOutcome(code, { consumed, recovering }) {
  if (consumed || recovering) return 'UNCERTAIN_EXECUTION';
  if (INTEGRITY_VIOLATIONS.includes(code)) return 'INTEGRITY_VIOLATION';
  if (BENIGN_REJECTIONS.includes(code)) return 'ECONOMIC_REJECTION';
  return 'TECHNICAL_FAILURE';
}
const num = v => (typeof v === 'number' && Number.isFinite(v)) ? v : null;
const centsOrNull = v => { try { return v === undefined || v === null ? null : cents(v); } catch { return null; } };

function snapshotMatches(s, p) {
  return s.authorizationId === p.authorizationId && s.intentId === p.intentId && s.accountId === p.accountId &&
    s.environment === 'DERIV_DEMO' && s.pair === p.pair && s.direction === p.direction &&
    s.stakeCents === p.stakeCents && s.durationMinutes === p.durationMinutes && s.decisionAt === p.decisionAt;
}
// V16: the database-signed canonical config must match the intent exactly; client values are never trusted.
export function configFor(s, p) {
  const c = validateConfig(s?.operationalConfig);
  if (c.configHash !== p.configHash || c.stakeCents !== p.stakeCents || c.durationMinutes !== p.durationMinutes) throw new Error('CONFIG_INTENT_MISMATCH');
  return c;
}
export function buyEvidence(m, p, proposalId) {
  return ackEvidence(m, p, proposalId);
}
export function settlementEvidence(m, bought) {
  const c = m.proposal_open_contract;
  if (!c || String(c.contract_id) !== bought.contractId || cents(c.buy_price) !== bought.buyPriceCents ||
      String(c.transaction_ids?.buy) !== bought.buyTransactionId || c.date_expiry !== bought.expiration ||
      !Number.isSafeInteger(bought.startTime) || bought.expiration-bought.startTime !== bought.durationSeconds)
    fail('INVALID_CONTRACT_EVIDENCE');
  if (c.is_sold !== 1) return null;
  if (!/^[0-9]+$/.test(String(c.transaction_ids?.sell)) || !['won','lost'].includes(c.status) ||
      cents(c.sell_price) - bought.buyPriceCents !== cents(c.profit)) fail('INVALID_SETTLEMENT_EVIDENCE');
  return { ...bought, settlementTransactionId: String(c.transaction_ids.sell),
    sellPriceCents: cents(c.sell_price), pnlCents: cents(c.profit), settledAt: c.sell_time,officialResult:c.status==='won'?'WIN':'LOSS' };
}
export function reconciliationEvidence(m, settled, accountId) {
  const tx = m.statement?.transactions;
  if (!Array.isArray(tx) || tx.length > 200) fail('STATEMENT_UNAVAILABLE');
  const buys=tx.filter(t=>String(t.transaction_id)===settled.buyTransactionId);
  const sells=tx.filter(t=>String(t.transaction_id)===settled.settlementTransactionId);
  // A row of this contract under another transaction id, or the same id twice, is a real inconsistency: never retried.
  const known=[settled.buyTransactionId,settled.settlementTransactionId];
  if (buys.length>1 || sells.length>1 ||
      tx.some(t=>String(t.contract_id)===settled.contractId && !known.includes(String(t.transaction_id)))) fail('STATEMENT_PARITY_FAILURE');
  // Only the plain absence of an expected row is a publication delay (STATEMENT_PENDING).
  if (buys.length!==1 || sells.length!==1) fail('STATEMENT_INCOMPLETE');
  const buy=buys[0],sell=sells[0];
  if (String(buy.contract_id)!==settled.contractId || String(sell.contract_id)!==settled.contractId ||
      buy.action_type!=='buy' || sell.action_type!=='sell' || cents(buy.amount)!==-settled.buyPriceCents ||
      cents(sell.amount)!==settled.sellPriceCents || cents(buy.amount)+cents(sell.amount)!==settled.pnlCents)
    fail('STATEMENT_PARITY_FAILURE');
  return { ...settled, accountId, statementBuyCents:-settled.buyPriceCents, statementSellCents:cents(sell.amount),
    statementBuyId:String(buy.transaction_id),statementSellId:String(sell.transaction_id),
    externalActivity:tx.filter(t=>String(t.transaction_id)!==settled.buyTransactionId && String(t.transaction_id)!==settled.settlementTransactionId)
      .map(t=>({transactionId:String(t.transaction_id),actionType:t.action_type,amountCents:cents(t.amount)})) };
}

// The per-intent OTP binding the application recorded (exact Demo account, issued moments ago). The socket identity
// itself is proven by the persistent session when it connects and again periodically.
export function bindingEvidence(binding, p, now) {
  const a = binding?.account;
  if (!a || a.account_id !== p.accountId || a.account_type !== 'demo' || a.currency !== 'USD' || a.status !== 'active' ||
      binding.intentId !== p.intentId || binding.sessionId !== p.sessionId || binding.otpAccountId !== p.accountId ||
      binding.channel !== '/trading/v1/options/ws/demo' || !Number.isSafeInteger(binding.otpRequestedAt) ||
      !Number.isSafeInteger(binding.otpRespondedAt) || binding.otpRequestedAt > binding.otpRespondedAt ||
      binding.otpRespondedAt > now || !Number.isSafeInteger(binding.validUntil) || binding.validUntil <= now) fail('DEMO_IDENTITY_NOT_PROVEN');
  return { accountId: p.accountId, sessionId: p.sessionId, currency: 'USD', environment: 'DERIV_DEMO',
    otpRequestedAt: binding.otpRequestedAt, otpRespondedAt: binding.otpRespondedAt };
}
const int = v => Number.isSafeInteger(v) ? v : null;

// enabled is injected ONLY by offline tests. The shipped worker always passes the build constant.
export class Executor {
  constructor({ secret, accountId, broker, socketFactory, session, enabled = false, now = Date.now, mono = () => performance.now(), wait = ms => new Promise(r => setTimeout(r, ms)) }) {
    this.secret = secret; this.accountId = accountId; this.broker = broker; this.socketFactory = socketFactory; this.session = session;
    this.enabled = enabled; this.now = now; this.mono = mono; this.wait = wait; this.slots = new Map(); this.killed = false; this.faults = 0;
    this.diagnosticFaults = 0; this.nonces = new Map();
    // Critical reconciliation pendings, ONE ENTRY PER CONTRACT (intent). Never a single flag: reconciling contract B
    // removes only B. The durable authority is the database (deriv_v16_reconciliation_holds); this map only mirrors it.
    this.pending = new Map(); this.noted = new Set();
    this.log = (e) => { try { console.log(JSON.stringify({ d1Telemetry: 'V16_REV2', ...e })); } catch {} };
  }
  get reconcileRequired() { return this.pending.size > 0; }
  // Mirrors the database holds carried by the signed snapshot. A local entry leaves only when a NEWER database reading
  // no longer lists it (resolved there), never because another contract reconciled and never by the passing of time.
  syncHolds(s) {
    const list = s?.reconciliationHolds, at = s?.serverNow;
    if (!Array.isArray(list) || !Number.isSafeInteger(at) || list.some(h => !h || typeof h.intentId !== 'string' || !UUID.test(h.intentId))) return false;
    const listed = new Set(list.map(h => h.intentId));
    for (const h of list) if (!this.pending.has(h.intentId)) this.pending.set(h.intentId, { contractId: typeof h.contractId === 'string' ? h.contractId : null,
      kind: ['UNKNOWN_SITUATION','STATEMENT_UNRESOLVED','FINANCIAL_DIVERGENCE'].includes(h.kind) ? h.kind : 'UNKNOWN_SITUATION', code: 'DATABASE_HOLD', phase: 'UNKNOWN', recordedAt: at });
    for (const [id, e] of this.pending) if (!listed.has(id) && e.recordedAt !== null && at > e.recordedAt) this.pending.delete(id);
    return true;
  }
  phaseOf(bought, settled) {
    if (settled) return 'AFTER_SETTLEMENT'; if (!bought?.contractId) return 'BEFORE_BUY_CONFIRMATION';
    // The buy acknowledgement may omit the expiry; start + the fixed duration is the same instant.
    const expiry = Number.isSafeInteger(bought.expiration) ? bought.expiration
      : Number.isSafeInteger(bought.startTime) && Number.isSafeInteger(bought.durationSeconds) ? bought.startTime + bought.durationSeconds : null;
    if (expiry === null) return 'UNKNOWN';
    return this.now() < expiry * 1000 ? 'BEFORE_EXPIRY' : 'AFTER_EXPIRY';
  }
  // Synchronous local block of ONE contract (before any await), then the durable record with the exact code.
  block(p, bought, code, settled) {
    const old = this.pending.get(p.intentId), kind = old?.kind === 'FINANCIAL_DIVERGENCE' ? old.kind : holdKind(code);
    this.pending.set(p.intentId, { contractId: bought?.contractId ?? null, kind, code, phase: this.phaseOf(bought, settled), recordedAt: old?.recordedAt ?? null });
  }
  async reportHold(p, hash, attemptId, bought, code, settled) {
    const detail = { kind: holdKind(code), code, phase: this.phaseOf(bought, settled), critical: true, observedAt: this.now(), faults: this.faults,
      ...(Number.isSafeInteger(bought?.expiration) ? { expiration: bought.expiration } : {}) };
    for (let attempt = 1; attempt <= LIMITS.holdAttempts; attempt++) {
      try {
        const r = await this.broker.hold(p, hash, attemptId, detail), e = this.pending.get(p.intentId);
        if (r?.reason === 'ALREADY_RECONCILED') this.pending.delete(p.intentId); // the statement already proved this very contract
        else if (e && Number.isSafeInteger(r?.serverNow)) e.recordedAt = r.serverNow;
        this.log({ event: 'RECONCILIATION_HOLD_RECORDED', intentId: p.intentId, contractId: bought?.contractId ?? null, kind: detail.kind, code, phase: detail.phase, recorded: r?.recorded === true, attempt });
        return true;
      } catch (e) {
        // A signed refusal is final; an unreachable broker is retried a few times. Either way the local block stays and the
        // database's own overdue detection still names the contract without this process.
        if (e?.message === 'FINANCIAL_COMMAND_BLOCKED' || attempt === LIMITS.holdAttempts) {
          this.log({ event: 'RECONCILIATION_HOLD_NOT_RECORDED', intentId: p.intentId, contractId: bought?.contractId ?? null, kind: detail.kind, code, reason: e?.message === 'FINANCIAL_COMMAND_BLOCKED' ? e.reason : codeOf(e), attempt });
          return false;
        }
        await this.wait(LIMITS.holdRetryMs[Math.min(attempt - 1, LIMITS.holdRetryMs.length - 1)]);
      }
    }
    return false;
  }
  // A failure the monitor is still re-reading: its exact code goes to the database once per contract and code. It blocks
  // nothing and never delays the monitor.
  note(p, hash, attemptId, bought, code, settled) {
    const key = p.intentId + ':' + code; if (this.noted.has(key)) return; this.noted.add(key);
    const phase = this.phaseOf(bought, settled);
    this.log({ event: 'MONITOR_FAULT_TRANSIENT', intentId: p.intentId, contractId: bought?.contractId ?? null, code, phase });
    void Promise.resolve().then(() => this.broker.hold(p, hash, attemptId, { kind: holdKind(code), code, phase, critical: false, observedAt: this.now(),
      ...(Number.isSafeInteger(bought?.expiration) ? { expiration: bought.expiration } : {}) })).catch(() => { this.noted.delete(key); });
  }
  kill() { this.killed = true; } // Does not close an already-bought contract's read-only monitoring.
  // Local replay memory: the durable registration happens inside the atomic database commit (or the close).
  seen(nonce) {
    const t = this.now(); for (const [k, at] of this.nonces) if (t - at > LIMITS.nonceMemoryMs) this.nonces.delete(k);
    if (this.nonces.has(nonce)) return true; this.nonces.set(nonce, t); return false;
  }
  async handle({ method, path, headers, raw }) {
    if (method !== 'POST' || !['/demo/execute','/demo/recover','/demo/kill','/demo/diagnostic'].includes(path)) return { code: 405, status: 'METHOD_NOT_ALLOWED' };
    const receivedAt = this.now(), started = this.mono();
    try {
      const nonce = authenticate(headers, method, path, raw, this.secret, this.now());
      if (path === '/demo/diagnostic') {
        if (raw !== '{}') fail('INVALID_D1_INTENT');
        const replayRes = await this.broker.replay(nonce, Number(headers['x-d1-timestamp']), path);
        if (!replayRes || replayRes.authorizationId !== AUTHORIZATION || replayRes.accepted !== true) fail('BROKER_INVALID_RESPONSE');
        const diag = await this.broker.diagnostic();
        if (!diag || diag.authorizationId !== AUTHORIZATION || diag.status !== 'DIAGNOSTIC_OK' ||
            diag.accountId !== this.accountId || diag.BUY_ENABLED !== false ||
            diag.DEMO_EXECUTION !== false || diag.REAL_EXECUTION !== false ||
            diag.operationalEffect !== 'ZERO') fail('BROKER_DIAGNOSTIC_MISMATCH');
        // Controlled recovery (REV1, unchanged): never clears kill, pending reconciliation or a busy slot.
        if (this.faults > 0 && !this.killed && !this.reconcileRequired && this.slots.size === 0) {
          this.log({ event: 'CIRCUIT_RECOVERED', faultsBefore: this.faults }); this.faults = 0; }
        this.log({ event: 'DIAGNOSTIC', session: this.session?.status() ?? null, faults: this.faults, slots: this.slots.size });
        return { code: 200, status: 'BIDIRECTIONAL_HMAC_VERIFIED' };
      }
      if (path === '/demo/kill') {
        if (raw !== '{}') fail('INVALID_D1_INTENT');
        this.kill();
        await this.broker.replay(nonce, Number(headers['x-d1-timestamp']), path);
        await this.broker.kill();
        return { code: 200, status: 'KILL_SWITCH_ACTIVE' };
      }
      let body; try { body = JSON.parse(raw); } catch { fail('INVALID_D1_INTENT'); }
      const recovering = path === '/demo/recover';
      validatePayload(body, this.accountId, this.now(), recovering);
      if (!recovering && !this.enabled) return { code: 423, status: 'BUY_DISABLED' };
      const { snapshot, ...p } = body;
      if (recovering) await this.broker.replay(nonce, Number(headers['x-d1-timestamp']), path);
      else { if (!snapshot) fail('INVALID_D1_INTENT'); if (this.seen(nonce)) return { code: 409, status: 'REPLAY_OR_TIMESTAMP_REJECTED' }; }
      if (this.slots.has(p.intentId)) return { code: 409, status: 'DUPLICATE_INTENT' };
      if (this.slots.size >= INFRASTRUCTURE_SLOT_LIMIT) return { code: 429, status: 'EXECUTOR_BUSY' };
      if (!recovering) this.syncHolds(snapshot); // database truth first: holds survive any restart of this process
      if (!recovering && (this.killed || this.faults >= FAULT_LIMIT || this.reconcileRequired)) return { code: 423, status: 'EXECUTOR_CIRCUIT_OPEN' };
      const slot = { intentId: p.intentId, monitor: null, socket: null };
      this.slots.set(p.intentId, slot);
      try { return recovering ? await this.recover(p, slot) : await this.execute(p, snapshot, nonce, Number(headers['x-d1-timestamp']), slot, receivedAt, started); }
      finally { if (!slot.monitor) this.slots.delete(p.intentId); }
    } catch (e) {
      if (path === '/demo/diagnostic') {
        this.diagnosticFaults++;
        if (e?.message === 'REPLAY_OR_TIMESTAMP_REJECTED') return { code: 409, status: 'REPLAY_OR_TIMESTAMP_REJECTED' };
        if (e?.message === 'AUTHENTICATION_FAILED') return { code: 401, status: 'AUTHENTICATION_FAILED' };
        if (e?.message === 'INVALID_D1_INTENT') return { code: 400, status: 'INVALID_D1_INTENT' };
        if (e?.message === 'BROKER_INVALID_SIGNATURE') return { code: 502, status: 'BROKER_INVALID_SIGNATURE' };
        if (e?.message === 'BROKER_UNAVAILABLE') return { code: 503, status: 'BROKER_UNAVAILABLE' };
        return { code: 502, status: 'DIAGNOSTIC_FAILED' };
      }
      this.faults++;
      if (e?.message === 'REPLAY_OR_TIMESTAMP_REJECTED') return { code: 409, status: 'REPLAY_OR_TIMESTAMP_REJECTED' };
      const safe = ['AUTHENTICATION_FAILED','INVALID_D1_INTENT','INVALID_DEMO_SESSION'];
      return { code: e?.message === 'AUTHENTICATION_FAILED' ? 401 : 400,
        status: safe.includes(e?.message) ? e.message : 'EXECUTOR_BLOCKED' };
    }
  }

  // Fresh natural execution on the persistent session. Database round trips before the buy: exactly one (the atomic commit).
  async execute(p, s, nonce, dispatchedAt, slot, receivedAt, started) {
    const hash = intentHash(p), attemptId = newId();
    let consumed = false, bought = null, quote = null, quoteMetrics = null, evaluation = null, lease = null, refusal = null, phase = 'SNAPSHOT';
    const stages = {}; const lap = (key, from) => { stages[key] = Math.max(0, Math.round(this.mono() - from)); };
    lap('authenticationMs', started);
    try {
      let mark = this.mono();
      if (!snapshotMatches(s, p)) fail('BROKER_INTENT_MISMATCH');
      const config = configFor(s, p), policy = validatePolicy(s.economicPolicy);
      if (!configWindowOpen(config, this.now())) fail('OUTSIDE_CONFIG_WINDOW');
      if (!Array.isArray(s.openContracts) || !Array.isArray(s.reconciliationHolds) || s.reconciliationHolds.length) fail('BROKER_INVALID_RESPONSE');
      const blockReason = admit(config, s.openContracts.filter(x => x.intentId !== p.intentId));
      // An unknown contract is a critical state, never a benign exposure rejection.
      if (blockReason === 'UNKNOWN_CONTRACT_PENDING_RECONCILIATION') fail('UNKNOWN_CONTRACT_PENDING_RECONCILIATION');
      if (blockReason) fail('EXPOSURE_BLOCKED');
      if ([...this.slots.keys()].filter(k => k !== p.intentId).length >= config.maxConcurrent) fail('EXPOSURE_BLOCKED');
      if (s.killSwitch !== false || s.safetyVerified !== true || s.status !== 'VALIDATING' || s.otpAccountVerified !== true || s.requestHash ||
          s.administrativeAuthorizationActive !== true || !Number.isSafeInteger(s.administrativeValidUntil) ||
          s.administrativeValidUntil <= this.now() || p.validUntil > s.administrativeValidUntil) fail('GOVERNANCE_BLOCKED');
      const identityAudit = bindingEvidence(s.sessionBinding, p, this.now());
      if (!validAppId(s.appId)) fail('INVALID_APP_ID');
      if (typeof s.decisionProbability !== 'number' || typeof s.requiredEdge !== 'number') fail('PROBABILITY_UNAVAILABLE');
      const decision = { pair: p.pair, direction: p.direction, decisionAt: p.decisionAt, stakeCents: p.stakeCents, durationMinutes: p.durationMinutes, window: config.window };
      lap('snapshotValidationMs', mark);

      phase = 'SESSION'; mark = this.mono();
      lease = await this.session.acquire({ sessionUrl: p.sessionUrl, sessionId: p.sessionId });
      lap('sessionAcquireMs', mark);
      const websocketConnectedAt = this.now();

      phase = 'PROPOSAL'; mark = this.mono(); const proposalRequestedAt = this.now();
      quote = await this.session.rpc(proposalRequest(decision), 'proposal', lease);
      lap('proposalMs', mark);
      const q = quote.proposal, proposalReceivedAt = this.now();
      quoteMetrics = validateQuote(quote, decision, proposalReceivedAt, this.now());

      phase = 'ECONOMICS'; mark = this.mono();
      evaluation = evaluateParity(policy, { stakeCents: p.stakeCents, probability: s.decisionProbability, paperEdge: s.requiredEdge,
        paperPayoutCents: int(s.paper?.payoutCents), demoPayoutCents: quoteMetrics.payoutCents });
      lap('evaluationMs', mark);
      if (!evaluation.approved) fail(evaluation.reason);
      validatePayload({ ...p }, this.accountId, this.now());
      if (this.killed) fail('KILL_SWITCH_ACTIVE');
      const paper = s.paper ?? {};
      const preBuy = { ...identityAudit, ...(lease.reused ? {} : { balanceBeforeCents: lease.balanceCents }), proposalId: q.id, appId: s.appId, pair: p.pair, direction: p.direction, stakeCents: p.stakeCents,
        configHash: config.configHash, configVersion: config.configVersion, intelligenceVersion: config.intelligenceVersion,
        shortcode: typeof q.shortcode === 'string' ? q.shortcode : null, quoteAskCents: quoteMetrics.askCents, quotePayoutCents: quoteMetrics.payoutCents,
        signalTimestamp: p.decisionAt, dispatchedAt: int(dispatchedAt), executorReceivedAt: receivedAt, websocketConnectedAt, proposalRequestedAt, proposalReceivedAt, buyRequestedAt: this.now(),
        quoteStartEpoch: quoteMetrics.officialStart, quoteExpirationEpoch: quoteMetrics.officialExpiration,
        sessionReused: lease.reused, sessionGeneration: lease.generation,
        decisionId: s.decisionId ?? null, paperTradeId: s.paperTradeId ?? null,
        paperEntryPrice: paper.entryPrice ?? null, paperBarrier: paper.barrier ?? null, paperExpiration: int(paper.expiration), paperPayoutCents: int(paper.payoutCents),
        paperEntryPriceSource: paper.entryPriceSource ?? null, paperQuotedAskCents: int(paper.quotedAskCents), paperStakeCents: int(paper.stakeCents),
        paperReturnOnStake: paper.returnOnStake ?? null, paperProbability: paper.probability ?? null, paperEconomicEdge: paper.economicEdge ?? null,
        paperBreakEven: paper.breakEven ?? null, paperProposalAt: int(paper.proposalAt) };

      // One database transaction registers the request nonce, validates the quote under the SAME policy, reserves the
      // exposure and marks SUBMITTING. A lost answer may hide a committed send right, so it counts as consumed.
      phase = 'COMMIT'; mark = this.mono(); const commitSentAt = this.now(); consumed = true;
      let claim;
      try { claim = await this.broker.commit(p, hash, nonce, dispatchedAt, attemptId, quoteMetrics, preBuy); }
      catch (e) {
        if (e?.message !== 'FINANCIAL_COMMAND_BLOCKED') throw e;
        consumed = false; refusal = e.reason; // signed proof that nothing was committed
        fail(refusal === 'ECONOMIC_POLICY_REJECTED' ? 'ECONOMIC_PARITY_MISMATCH' : 'COMMIT_REFUSED');
      }
      lap('commitMs', mark); const commitAnsweredAt = this.now();
      if (claim?.granted !== true) {
        consumed = false; refusal = typeof claim?.reason === 'string' && /^[A-Z0-9_]{3,80}$/.test(claim.reason) ? claim.reason : 'UNCLASSIFIED';
        fail(EXPOSURE_REASONS.includes(refusal) ? 'EXPOSURE_BLOCKED' : 'COMMIT_NOT_GRANTED');
      }
      // Once claimed, any failure or late kill consumes the right permanently, including before send.
      if (claim.requestHash !== hash || claim.attemptId !== attemptId || claim.intentId !== p.intentId) fail('SEND_ABORTED_AFTER_CLAIM');
      const clockSkewMs = Number.isSafeInteger(claim.serverNow) ? Math.round(claim.serverNow - (commitSentAt + commitAnsweredAt) / 2) : null;
      // No buy during a reconnection, on another connection than the one that quoted, after a kill or past either deadline.
      if (this.killed || p.validUntil <= this.now() || !this.session.valid(lease)) fail('SEND_ABORTED_AFTER_CLAIM');
      validatePayload({ ...p }, this.accountId, this.now());
      validateQuote(quote, decision, quoteMetrics.receivedAt, this.now());

      phase = 'BUY'; mark = this.mono(); const buyRequestedAt = this.now();
      const ack = await this.session.rpc({ buy: q.id, price: p.stakeCents / 100 }, 'buy', lease); // by proposal id: cannot be bought twice
      lap('buyMs', mark);
      const { quoteStartEpoch, quoteExpirationEpoch, ...financialEvidence } = preBuy;
      bought = { ...financialEvidence, ...buyEvidence(ack, p, q.id), durationSeconds: p.durationMinutes * 60, buyRequestedAt, buyAcknowledgedAt: this.now() };
      // Official Deriv buy_response.schema.json omits expiry_time (confirmed in proposal_open_contract)
      // and buy.start_time may legitimately advance within the 30s quote freshness window; duration and payout never relax.
      const ackShift = bought.startTime !== undefined ? bought.startTime - quoteStartEpoch : null;
      if (bought.demoPayoutCents !== quoteMetrics.payoutCents ||
          (bought.startTime !== undefined && (ackShift < 0 || ackShift > 30)) ||
          (bought.expiration !== undefined && (bought.startTime === undefined || bought.expiration - bought.startTime !== p.durationMinutes * 60)))
        fail('ACK_QUOTE_PARITY_FAILURE');
      lap('totalExecutorMs', started);
      bought.latencies = latencyMetrics(bought); bought.stages = { ...stages }; bought.clockSkewMs = clockSkewMs; bought.economics = { ...evaluation };
      const identified = bought.buyTransactionId && bought.buyPriceCents === p.stakeCents && !bought.evidenceErrors.length;
      this.log({ event: 'ATTEMPT_ENDED', outcome: 'BUY_SENT', intentId: p.intentId, decisionId: s.decisionId ?? null, stages, clockSkewMs, sessionReused: lease.reused,
        latencyDecisionToBuyAckMs: bought.buyAcknowledgedAt - p.decisionAt, economics: evaluation });
      await this.broker.event(p, hash, attemptId, identified ? 'BUY_CONFIRMED' : 'EXECUTION_STATUS_UNKNOWN', bought);
      const deadline = this.now() + LIMITS.monitorMs;
      this.startMonitor(p, hash, attemptId, bought, slot, this.monitorRpc(deadline, c => this.note(p, hash, attemptId, bought, c, false)), deadline);
      return { code: 202, status: identified ? 'BUY_CONFIRMED' : 'BUY_IDENTIFIED_DETAILS_PENDING' };
    } catch (e) {
      const code = typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'UNCLASSIFIED_ERROR';
      const cls = classifyOutcome(code, { consumed, recovering: false });
      const faultsBefore = this.faults;
      if (cls !== 'ECONOMIC_REJECTION') this.faults++;
      lap('totalExecutorMs', started);
      this.log({ event: 'ATTEMPT_ENDED', outcome: cls, code, phase, refusal, decisionId: s?.decisionId ?? null, intentId: p.intentId, pair: p.pair, direction: p.direction,
        economics: evaluation, demoPayoutCents: quoteMetrics?.payoutCents ?? null, stages, sessionReused: lease?.reused ?? null,
        latencyDecisionToExecutorMs: receivedAt - p.decisionAt, faultsBefore, faultsAfter: this.faults,
        circuitOpenBefore: faultsBefore >= FAULT_LIMIT, circuitOpenAfter: this.faults >= FAULT_LIMIT });
      if (consumed) {
        // Unknown result: never resend; new buys stop until the official state is reconciled.
        this.block(p, bought, code, false);
        await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought || {}).catch(() => {});
        await this.reportHold(p, hash, attemptId, bought, code, false);
        if (bought?.contractId) { const deadline = this.now() + LIMITS.monitorMs; this.startMonitor(p, hash, attemptId, bought, slot, this.monitorRpc(deadline, c => this.note(p, hash, attemptId, bought, c, false)), deadline); }
        return { code: 409, status: 'EXECUTION_STATUS_UNKNOWN' };
      }
      // Never silent: the terminal reason and whatever was quoted and evaluated become a durable database record.
      try {
        await this.broker.close(p, { reason: code, phase, ...(refusal ? { refusal } : {}), stages,
          ...(quoteMetrics ? { quote: { proposalId: quoteMetrics.proposalId, askCents: quoteMetrics.askCents, payoutCents: quoteMetrics.payoutCents, receivedAt: quoteMetrics.receivedAt, proposalSpotTime: quoteMetrics.proposalSpotTime } } : {}) });
      } catch {
        if (cls === 'ECONOMIC_REJECTION') this.faults++;
        this.log({ event: 'RESERVATION_RELEASE_FAILED', intentId: p.intentId, code, faultsAfter: this.faults });
        return { code: 503, status: 'RESERVATION_RELEASE_FAILED' };
      }
      // Outward statuses stay the REV1 ones, so the application's continuity and circuit readers need no change.
      if (cls === 'ECONOMIC_REJECTION') return { code: 409, status: ECONOMIC_REJECTIONS.includes(code) ? 'REJECTED_INSUFFICIENT_ECONOMIC_EDGE' : 'REJECTED_' + code };
      return { code: 423, status: cls === 'INTEGRITY_VIOLATION' ? 'INTEGRITY_BLOCKED' : 'EXECUTOR_BLOCKED' };
    }
  }

  // Bound read-only recovery of an already consumed contract (REV1 behaviour, own short-lived socket and OTP).
  async recover(p, slot) {
    const hash = intentHash(p);
    let bought = null, s = null, attemptId = null;
    const socket = this.socketFactory(); slot.socket = socket;
    const timer = setTimeout(() => socket.close(), LIMITS.totalMs), recoverDeadline = this.now() + LIMITS.totalMs - LIMITS.rpcMs;
    try {
      s = await this.broker.status(p);
      if (!snapshotMatches(s, p)) fail('BROKER_INTENT_MISMATCH');
      configFor(s, p);
      if (!s.requestHash || s.requestHash !== hash || !s.attemptId) fail('RECOVERY_NOT_BOUND');
      attemptId = s.attemptId;
      await socket.connect(p.sessionUrl);
      const identity = await socket.rpc({ balance: 1 }, 'balance');
      const identityAudit = identityEvidence(identity.balance, s.sessionBinding, p, this.now());
      bought = s.evidence?.contractId ? s.evidence : await recoverEvidence(socket, s, p);
      bought = { ...bought, ...identityAudit, durationSeconds: p.durationMinutes * 60 };
      if (!/^[0-9]+$/.test(bought.contractId) || !Number.isSafeInteger(Number(bought.contractId)) || Number(bought.contractId) <= 0) fail('INVALID_CONTRACT_EVIDENCE');
      if (s.status === 'SETTLED') {
        const reconciliation = await this.settledStatement((body, type) => socket.rpc(body, type), bought, p, recoverDeadline, c => this.note(p, hash, attemptId, bought, c, true));
        await this.broker.event(p, hash, attemptId, 'RECONCILED', reconciliation);
        return { code: 200, status: 'READ_ONLY_RECONCILED' };
      }
      clearTimeout(timer);
      this.startMonitor(p, hash, attemptId, bought, slot, (body, type) => socket.rpc(body, type), this.now() + LIMITS.monitorMs, () => socket.close());
      return { code: 202, status: 'READ_ONLY_RECOVERY_STARTED' };
    } catch (e) {
      const code = codeOf(e), settled = s?.status === 'SETTLED';
      this.faults++; this.block(p, bought, code, settled);
      this.log({ event: 'ATTEMPT_ENDED', outcome: 'UNCERTAIN_EXECUTION', code, phase: 'RECOVERY', intentId: p.intentId, faultsAfter: this.faults });
      if (!settled) await this.broker.event(p, hash, attemptId ?? newId(), 'EXECUTION_STATUS_UNKNOWN', bought || {}).catch(() => {});
      if (attemptId) await this.reportHold(p, hash, attemptId, bought, code, settled);
      if (bought?.contractId && attemptId) this.startMonitor(p, hash, attemptId, bought, slot, (body, type) => socket.rpc(body, type), this.now() + LIMITS.monitorMs, () => socket.close());
      return { code: 409, status: 'EXECUTION_STATUS_UNKNOWN' };
    } finally {
      clearTimeout(timer);
      if (!slot.monitor) { socket.close(); slot.socket = null; }
    }
  }

  // A monitor shares the persistent socket. While the session is down it waits; it never reconnects with a stale OTP
  // and never buys. If the session does not return before the monitor window ends, the contract is declared of UNKNOWN
  // result exactly as in REV1: the database suspends the authorization and raises the kill switch, new buys stop, and
  // the application's bound read-only recovery (own OTP) reconciles it later. Reconciling never re-enables buying:
  // only the Admin's two-step activation does.
  monitorRpc(deadline, onFault) {
    return async (body, type) => {
      for (;;) {
        try { return await this.session.rpc(body, type, null, 'monitor'); }
        catch (e) {
          if (!RETRYABLE.includes(e?.message)) throw e;
          onFault?.(e.message);
          if (this.now() + LIMITS.monitorRetryMs >= deadline) fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
          await this.wait(LIMITS.monitorRetryMs);
        }
      }
    };
  }
  startMonitor(p, hash, attemptId, bought, slot = { monitor: null }, rpc, deadline, release) {
    this.slots.set(p.intentId, slot);
    const track = { settled: false, bought };
    slot.monitor = this.follow(p, hash, attemptId, bought, rpc, deadline, track).catch(async e => {
      const code = codeOf(e);
      // This contract (and only this one) is now critically pending: locally at once, durably in the database with its code.
      this.faults++; this.block(p, track.bought, code, track.settled);
      this.log({ event: 'MONITOR_ENDED_UNKNOWN', intentId: p.intentId, contractId: bought.contractId, code, kind: holdKind(code), phase: this.phaseOf(track.bought, track.settled), faultsAfter: this.faults });
      // Before the official settlement the contract itself becomes of unknown result (installed rule). After it, the
      // official result stays recorded and immutable and only the hold is opened.
      if (!track.settled) await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought).catch(() => {});
      await this.reportHold(p, hash, attemptId, track.bought, code, track.settled);
    }).finally(() => { release?.(); slot.monitor = null; this.slots.delete(p.intentId); for (const k of this.noted) if (k.startsWith(p.intentId + ':')) this.noted.delete(k); });
  }
  // Statement reconciliation of an officially SETTLED contract. Read-only and bounded: the settlement and its statement
  // rows are published by Deriv at different moments, so the plain absence of a row (or an unreadable page) is read
  // again a limited number of times inside the monitor window. A row that disagrees with the contract fails at once,
  // and an absence that outlives the limit ends as an unknown situation exactly as before: authorization suspended.
  // Nothing here can send a buy, release a reservation or reactivate anything.
  async settledStatement(rpc, settled, p, deadline, onPending) {
    const startedAt = this.now();
    for (let attempt = 1; ; attempt++) {
      let code;
      try {
        const statement = await readStatement({ rpc }, settled.startTime - 60, settled.expiration + 120);
        const reconciliation = reconciliationEvidence(statement, settled, p.accountId);
        if (attempt > 1) this.log({ event: 'STATEMENT_PUBLICATION_RESOLVED', intentId: p.intentId, contractId: settled.contractId, attempts: attempt, waitedMs: this.now() - startedAt });
        return reconciliation;
      } catch (e) { code = e?.message; if (!STATEMENT_PENDING.includes(code)) throw e; }
      const pause = LIMITS.statementRetryMs[Math.min(attempt - 1, LIMITS.statementRetryMs.length - 1)];
      if (attempt >= LIMITS.statementAttempts || this.now() + pause >= deadline) {
        this.log({ event: 'STATEMENT_PUBLICATION_TIMEOUT', intentId: p.intentId, contractId: settled.contractId, attempts: attempt, code, waitedMs: this.now() - startedAt });
        fail('STATEMENT_PUBLICATION_TIMEOUT');
      }
      this.log({ event: 'STATEMENT_PUBLICATION_PENDING', intentId: p.intentId, contractId: settled.contractId, attempt, code, retryInMs: pause });
      onPending?.(code); // exact code to the database once; the normal re-reading blocks nothing
      await this.wait(pause);
    }
  }
  async follow(p, hash, attemptId, bought, rpc, deadline, track = { settled: false, bought }) {
    let announced = false;
    while (this.now() < deadline) {
      let result;
      try { result = await rpc({ proposal_open_contract: 1, contract_id: Number(bought.contractId) }, 'proposal_open_contract'); }
      catch (e) {
        // A failed read of a contract that is still open (or just expired) is not a verdict about it: the exact code is
        // recorded and the contract is read again, never past the monitor window. Evidence that disagrees is not retried.
        const code = codeOf(e);
        if (!FOLLOW_TRANSIENT.includes(code)) throw e;
        this.note(p, hash, attemptId, bought, code, false);
        if (this.now() + LIMITS.monitorRetryMs >= deadline) fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
        await this.wait(LIMITS.monitorRetryMs); continue;
      }
      bought = contractEvidence(result.proposal_open_contract, bought, p); track.bought = bought;
      if (bought.evidenceErrors?.length) fail('ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW');
      if (!announced) {
        await this.broker.event(p, hash, attemptId, 'BUY_CONFIRMED', bought);
        await this.broker.event(p, hash, attemptId, 'SETTLEMENT_PENDING', bought);
        announced = true;
      }
      const settled = settlementEvidence(result, bought);
      if (settled) {
        await this.broker.event(p, hash, attemptId, 'SETTLED', settled); track.settled = true; track.bought = settled;
        const reconciliation = await this.settledStatement(rpc, settled, p, deadline, c => this.note(p, hash, attemptId, settled, c, true));
        const balance = await rpc({ balance: 1 }, 'balance');
        if (balance.balance?.loginid !== p.accountId || balance.balance?.currency !== 'USD') fail('DEMO_IDENTITY_NOT_PROVEN');
        reconciliation.balanceAfterSettlementCents = cents(balance.balance.balance);
        await this.broker.event(p, hash, attemptId, 'RECONCILED', reconciliation);
        // Only THIS contract's pending is cleared, and never a proven divergence (that one needs the Admin's review in the
        // database). Every other contract keeps its own block, here and in the database.
        if (this.pending.get(p.intentId)?.kind !== 'FINANCIAL_DIVERGENCE') this.pending.delete(p.intentId);
        return;
      }
      // The duration is fixed, so the contract is read once now and again only after its official expiry (the
      // trading bucket is shared by every open contract: 80 calls per minute per user).
      const untilExpiry = bought.expiration * 1000 + LIMITS.settleLagMs - this.now();
      await this.wait(Math.max(5000, Math.min(untilExpiry, deadline - this.now())));
    }
    fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
  }
}
