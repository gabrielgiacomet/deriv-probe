import { validateQuote, proposalRequest } from './economics.js';
import { evaluateParity, validatePolicy, ECONOMIC_REJECTIONS } from './economic-policy.js';
import { RETRYABLE, UNANSWERED } from './persistent-session.js';
import { RENEW_TRANSIENT } from './session-renewal.js';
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
export const FOLLOW_TRANSIENT = Object.freeze([...new Set([...RETRYABLE, ...RENEW_TRANSIENT, 'DERIV_INVALID_RESPONSE'])]);
// REV2.2: what one bounded read-only recovery attempt may end with and simply be tried again later (never a verdict).
export const RECOVERY_RETRY = Object.freeze([...FOLLOW_TRANSIENT, 'MONITOR_TIMEOUT_REQUIRES_RECOVERY', 'EXECUTION_STATUS_UNKNOWN', 'STATEMENT_PUBLICATION_TIMEOUT', 'STATEMENT_INCOMPLETE', 'STATEMENT_UNAVAILABLE', 'ALTERNATE_EVIDENCE_INCONCLUSIVE']);
// Contract states the database may already hold; an executor event never tries to move a contract backwards.
const UNKNOWN_ALLOWED_FROM = Object.freeze(['SUBMITTING', 'BUY_CONFIRMED']);
export const expiryOf = b => Number.isSafeInteger(b?.expiration) ? b.expiration
  : Number.isSafeInteger(b?.startTime) && Number.isSafeInteger(b?.durationSeconds) ? b.startTime + b.durationSeconds : null;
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

// REV2.2 — independent official source for a contract that was ALREADY BOUGHT: the account statement. Used only when the
// contract query itself stays unanswered after the expiry. It never guesses: the result is read only when the ledger shows
// exactly one buy row and one sell row of this contract, the sell happened at or after the official expiry, and the sell
// amount is exactly the contracted payout (WIN) or zero (LOSS). null = not published yet. Any other shape is
// inconclusive: nothing is declared and the contract keeps being read.
export function statementSettlement(m, bought, p) {
  const tx = m?.statement?.transactions, expiry = expiryOf(bought);
  if (!Array.isArray(tx)) fail('STATEMENT_UNAVAILABLE');
  if (!bought?.contractId || !bought.buyTransactionId || !Number.isSafeInteger(bought.startTime) || expiry === null || !Number.isSafeInteger(bought.demoPayoutCents) ||
      expiry - bought.startTime !== p.durationMinutes * 60) return null; // not enough official identity to read a result from the ledger
  const rows = tx.filter(t => String(t.contract_id) === bought.contractId), buys = rows.filter(t => t.action_type === 'buy'), sells = rows.filter(t => t.action_type === 'sell');
  if (rows.length !== buys.length + sells.length || buys.length > 1 || sells.length > 1) fail('ALTERNATE_EVIDENCE_INCONCLUSIVE');
  if (buys.length !== 1 || sells.length !== 1) return null;
  const buy = buys[0], sell = sells[0]; let buyCents, sellCents;
  try { buyCents = cents(buy.amount); sellCents = cents(sell.amount); } catch { fail('ALTERNATE_EVIDENCE_INCONCLUSIVE'); }
  if (String(buy.transaction_id) !== bought.buyTransactionId || buyCents !== -p.stakeCents || !/^[1-9][0-9]{0,18}$/.test(String(sell.transaction_id)) ||
      !Number.isSafeInteger(sell.transaction_time) || sell.transaction_time < expiry || sell.transaction_time > expiry + LIMITS.statementSettleMaxLagS ||
      ![0, bought.demoPayoutCents].includes(sellCents)) fail('ALTERNATE_EVIDENCE_INCONCLUSIVE');
  return { ...bought, expiration: expiry, buyPriceCents: p.stakeCents, settlementTransactionId: String(sell.transaction_id), sellPriceCents: sellCents,
    pnlCents: sellCents - p.stakeCents, settledAt: sell.transaction_time, officialResult: sellCents > p.stakeCents ? 'WIN' : 'LOSS', settlementSource: 'OFFICIAL_STATEMENT' };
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
  constructor({ secret, accountId, broker, session, aux, renewer, enabled = false, now = Date.now, mono = () => performance.now(), random = Math.random, wait = ms => new Promise(r => setTimeout(r, ms)) }) {
    this.secret = secret; this.accountId = accountId; this.broker = broker; this.session = session; this.aux = aux; this.renewer = renewer;
    this.enabled = enabled; this.now = now; this.mono = mono; this.random = random; this.wait = wait; this.slots = new Map(); this.killed = false; this.faults = 0;
    this.diagnosticFaults = 0; this.nonces = new Map();
    // Critical reconciliation pendings, ONE ENTRY PER CONTRACT (intent). Never a single flag: reconciling contract B
    // removes only B. The durable authority is the database (deriv_v16_reconciliation_holds); this map only mirrors it.
    this.pending = new Map(); this.noted = new Set();
    // REV2.2: read-only recoveries the executor keeps trying by itself after a contract became of unknown result. They
    // hold no execution slot, never buy and never reactivate anything; the authorization stays suspended meanwhile.
    this.recoveries = new Map();
    this.log = (e) => { try { console.log(JSON.stringify({ d1Telemetry: 'V16_REV2_2', ...e })); } catch {} };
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
    const expiry = expiryOf(bought); // the buy acknowledgement may omit the expiry; start + the fixed duration is the same instant
    if (expiry === null) return 'UNKNOWN';
    return this.now() < expiry * 1000 ? 'BEFORE_EXPIRY' : 'AFTER_EXPIRY';
  }
  // Synchronous local block of ONE contract (before any await), then the durable record with the exact code.
  block(p, bought, code, settled) {
    const old = this.pending.get(p.intentId), kind = old?.kind === 'FINANCIAL_DIVERGENCE' ? old.kind : holdKind(code);
    this.pending.set(p.intentId, { contractId: bought?.contractId ?? null, kind, code, phase: this.phaseOf(bought, settled), recordedAt: old?.recordedAt ?? null });
  }
  // Only THIS contract's pending is cleared, and never a proven divergence (that one needs the Admin's review in the database).
  cleared(p) { if (this.pending.get(p.intentId)?.kind !== 'FINANCIAL_DIVERGENCE') this.pending.delete(p.intentId); }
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
  backoff(n) { const base = LIMITS.monitorBackoffMs[Math.min(Math.max(n, 1) - 1, LIMITS.monitorBackoffMs.length - 1)]; return Math.round(base * (1 + this.random() * LIMITS.backoffJitter)); }
  // Pre-warmed session (timer in the worker, or a test). The database decides whether a session may be issued at all
  // (authorization active, kill switch off, window open, nothing pending); a refusal simply schedules the next try.
  async keepWarm() {
    const t = this.now();
    if (this.aux.state === 'READY' && !this.recoveries.size && t - this.aux.lastUsedAt > LIMITS.auxIdleMs) this.aux.close();
    if (!this.enabled || this.killed || this.faults >= FAULT_LIMIT || this.reconcileRequired) return 'BLOCKED';
    if (this.session.state === 'READY') {
      if (this.slots.size || t - this.session.identity.openedAt <= LIMITS.sessionMaxAgeMs) return 'READY';
      this.session.close(); // an idle connection past its maximum age is replaced by a freshly issued one
    }
    try { await this.renewer.ensure(this.session, { purpose: 'WARM' }); return 'WARMED'; } catch (e) { return codeOf(e); }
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
        this.log({ event: 'DIAGNOSTIC', session: this.session?.status() ?? null, aux: this.aux?.status() ?? null, faults: this.faults, slots: this.slots.size, recoveries: this.recoveries.size });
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
      // This very process is already recovering that contract read-only: the request only brings the next attempt forward.
      if (this.recoveries.has(p.intentId)) { if (recovering) this.recoveries.get(p.intentId).kick?.(); return { code: 409, status: 'DUPLICATE_INTENT' }; }
      if (this.slots.size >= INFRASTRUCTURE_SLOT_LIMIT) return { code: 429, status: 'EXECUTOR_BUSY' };
      if (!recovering) this.syncHolds(snapshot); // database truth first: holds survive any restart of this process
      if (!recovering && (this.killed || this.faults >= FAULT_LIMIT || this.reconcileRequired)) return { code: 423, status: 'EXECUTOR_CIRCUIT_OPEN' };
      const slot = { intentId: p.intentId, monitor: null };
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
    const hash = intentHash(p), attemptId = newId(), persistent = p.sessionUrl === undefined;
    let consumed = false, bought = null, quote = null, quoteMetrics = null, evaluation = null, lease = null, refusal = null, phase = 'SNAPSHOT', preBuy = null, identityAudit = null;
    const stages = {}; const lap = (key, from) => { stages[key] = Math.max(0, Math.round(this.mono() - from)); };
    lap('authenticationMs', started);
    // Transport timings from the signed application hand-over, measured there with its monotonic clock. They are
    // telemetry only, never a filter or financial input. Paper/intent instants remain on the database clock.
    for (const key of ['appInfoMs','appInheritanceMs','appPrepareMs']) if (Number.isSafeInteger(s?.appTiming?.[key]) && s.appTiming[key]>=0) stages[key]=s.appTiming[key];
    if (Number.isSafeInteger(s?.timeline?.paperAdmittedAt)) stages.paperAdmissionMs=Math.max(0,s.timeline.paperAdmittedAt-p.decisionAt);
    if (Number.isSafeInteger(s?.timeline?.paperAdmittedAt)&&Number.isSafeInteger(s?.timeline?.intentCreatedAt)) stages.intentCreationMs=Math.max(0,s.timeline.intentCreatedAt-s.timeline.paperAdmittedAt);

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
      // Without a per-intent OTP the session binding is made by the database inside the commit, from the session it issued.
      if (s.killSwitch !== false || s.safetyVerified !== true || s.status !== 'VALIDATING' || (!persistent && s.otpAccountVerified !== true) || s.requestHash ||
          s.administrativeAuthorizationActive !== true || !Number.isSafeInteger(s.administrativeValidUntil) ||
          s.administrativeValidUntil <= this.now() || p.validUntil > s.administrativeValidUntil) fail('GOVERNANCE_BLOCKED');
      if (!persistent) { identityAudit = bindingEvidence(s.sessionBinding, p, this.now()); if (!validAppId(s.appId)) fail('INVALID_APP_ID'); }
      if (typeof s.decisionProbability !== 'number' || typeof s.requiredEdge !== 'number') fail('PROBABILITY_UNAVAILABLE');
      const decision = { pair: p.pair, direction: p.direction, decisionAt: p.decisionAt, stakeCents: p.stakeCents, durationMinutes: p.durationMinutes, window: config.window };
      lap('snapshotValidationMs', mark);

      phase = 'SESSION'; mark = this.mono();
      if (persistent) {
        const request = { purpose: 'EXECUTE', intentId: p.intentId };
        lease = await this.renewer.ensure(this.session, request);
        // A connection opened with a per-intent OTP carries no issuance record: it is replaced by a recorded one.
        if (!lease.appId) { this.session.close(); lease = await this.renewer.ensure(this.session, request); }
        if (!validAppId(lease.appId) || !Number.isSafeInteger(lease.otpRequestedAt) || !Number.isSafeInteger(lease.otpRespondedAt) ||
            this.now() - lease.verifiedAt > LIMITS.warmIdentityMaxAgeMs) fail('DEMO_IDENTITY_NOT_PROVEN');
        identityAudit = { accountId: p.accountId, sessionId: lease.sessionId, currency: 'USD', environment: 'DERIV_DEMO', otpRequestedAt: lease.otpRequestedAt, otpRespondedAt: lease.otpRespondedAt };
      } else lease = await this.session.acquire({ sessionUrl: p.sessionUrl, sessionId: p.sessionId });
      lap('sessionAcquireMs', mark);
      const websocketConnectedAt = this.now(), appId = persistent ? lease.appId : s.appId, sessionId = persistent ? lease.sessionId : p.sessionId;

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
      preBuy = { ...identityAudit, ...(lease.reused ? {} : { balanceBeforeCents: lease.balanceCents }), proposalId: q.id, appId, pair: p.pair, direction: p.direction, stakeCents: p.stakeCents,
        configHash: config.configHash, configVersion: config.configVersion, intelligenceVersion: config.intelligenceVersion,
        shortcode: typeof q.shortcode === 'string' ? q.shortcode : null, quoteAskCents: quoteMetrics.askCents, quotePayoutCents: quoteMetrics.payoutCents,
        signalTimestamp: p.decisionAt, dispatchedAt: int(dispatchedAt), executorReceivedAt: receivedAt, websocketConnectedAt, proposalRequestedAt, proposalReceivedAt, buyRequestedAt: this.now(),
        quoteStartEpoch: quoteMetrics.officialStart, quoteExpirationEpoch: quoteMetrics.officialExpiration,
        sessionReused: lease.reused, sessionGeneration: lease.generation, sessionPersistent: persistent,
        decisionId: s.decisionId ?? null, paperTradeId: s.paperTradeId ?? null,
        paperEntryPrice: paper.entryPrice ?? null, paperBarrier: paper.barrier ?? null, paperExpiration: int(paper.expiration), paperPayoutCents: int(paper.payoutCents),
        paperEntryPriceSource: paper.entryPriceSource ?? null, paperQuotedAskCents: int(paper.quotedAskCents), paperStakeCents: int(paper.stakeCents),
        paperReturnOnStake: paper.returnOnStake ?? null, paperProbability: paper.probability ?? null, paperEconomicEdge: paper.economicEdge ?? null,
        paperBreakEven: paper.breakEven ?? null, paperProposalAt: int(paper.proposalAt) };

      // One database transaction registers the request nonce, validates the quote under the SAME policy, reserves the
      // exposure and marks SUBMITTING. A lost answer may hide a committed send right, so it counts as consumed.
      phase = 'COMMIT'; mark = this.mono(); const commitSentAt = this.now(); consumed = true;
      let claim;
      try { claim = await this.broker.commit(p, hash, nonce, dispatchedAt, attemptId, quoteMetrics, preBuy, sessionId); }
      catch (e) {
        if (e?.message !== 'FINANCIAL_COMMAND_BLOCKED') throw e;
        consumed = false; refusal = e.reason; // signed proof that nothing was committed
        fail(refusal === 'ECONOMIC_POLICY_REJECTED' ? 'ECONOMIC_PARITY_MISMATCH' : 'COMMIT_REFUSED');
      }
      lap('commitMs', mark); const commitAnsweredAt = this.now();
      // Where the commit time went: inside the application (appMs) and inside the database round trip (dbMs); the rest is
      // the network between this host and the application. Measured by the application's own monotonic clock.
      for (const [k, key] of [['appMs', 'commitAppMs'], ['dbMs', 'commitDbMs']]) if (Number.isSafeInteger(claim?.timing?.[k]) && claim.timing[k] >= 0) stages[key] = claim.timing[k];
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
      this.log({ event: 'ATTEMPT_ENDED', outcome: 'BUY_SENT', intentId: p.intentId, decisionId: s.decisionId ?? null, stages, clockSkewMs, sessionReused: lease.reused, sessionPersistent: persistent,
        latencyDecisionToBuyAckMs: bought.buyAcknowledgedAt - p.decisionAt, economics: evaluation });
      await this.broker.event(p, hash, attemptId, identified ? 'BUY_CONFIRMED' : 'EXECUTION_STATUS_UNKNOWN', bought);
      this.startMonitor(p, hash, attemptId, bought, slot, this.now() + LIMITS.monitorMs, { dbStatus: identified ? 'BUY_CONFIRMED' : 'EXECUTION_STATUS_UNKNOWN' });
      return { code: 202, status: identified ? 'BUY_CONFIRMED' : 'BUY_IDENTIFIED_DETAILS_PENDING' };
    } catch (e) {
      const code = typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'UNCLASSIFIED_ERROR';
      const cls = classifyOutcome(code, { consumed, recovering: false });
      const faultsBefore = this.faults;
      if (cls !== 'ECONOMIC_REJECTION') this.faults++;
      lap('totalExecutorMs', started);
      this.log({ event: 'ATTEMPT_ENDED', outcome: cls, code, phase, refusal, decisionId: s?.decisionId ?? null, intentId: p.intentId, pair: p.pair, direction: p.direction,
        economics: evaluation, demoPayoutCents: quoteMetrics?.payoutCents ?? null, stages, sessionReused: lease?.reused ?? null, sessionPersistent: persistent,
        latencyDecisionToExecutorMs: receivedAt - p.decisionAt, faultsBefore, faultsAfter: this.faults,
        circuitOpenBefore: faultsBefore >= FAULT_LIMIT, circuitOpenAfter: this.faults >= FAULT_LIMIT });
      if (consumed) {
        // Unknown result: never resend; new buys stop until the official state is reconciled.
        this.block(p, bought, code, false);
        await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought || {}).catch(() => {});
        await this.reportHold(p, hash, attemptId, bought, code, false);
        if (bought?.contractId) this.startMonitor(p, hash, attemptId, bought, slot, this.now() + LIMITS.monitorMs, { dbStatus: 'EXECUTION_STATUS_UNKNOWN' });
        // The buy answer was lost (or never arrived): the contract, if it exists, is looked for read-only by its own
        // official fingerprint. Nothing is ever sent again for this opportunity.
        else if (holdKind(code) !== 'FINANCIAL_DIVERGENCE' && preBuy) this.keepRecovering(p, hash, attemptId, null, { preBuy, identity: identityAudit });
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

  // One reading on a renewable connection. When the connection is not READY the executor itself obtains a fresh OTP bound
  // to this contract (no other execution is needed), proves the Demo identity again and only then reads. A request left
  // unanswered makes the connection suspect at once (probe; dropped after repeated silence).
  reader(session, request, f) {
    return async (body, type) => {
      const before = session.generation;
      await this.renewer.ensure(session, request);
      if (f && session.generation !== before) f.sessionRenewals++;
      try { return await session.rpc(body, type, null, 'monitor'); }
      catch (e) { if (UNANSWERED.includes(e?.message)) await session.suspect(); throw e; }
    };
  }
  // The same reading repeated with jittered backoff while the failure is transient, never past the deadline.
  retrying(read, deadline, onFault) {
    return async (body, type) => {
      for (let n = 1; ; n++) {
        try { return await read(body, type); }
        catch (e) {
          const code = codeOf(e); if (!FOLLOW_TRANSIENT.includes(code)) throw e;
          onFault?.(code); const pause = this.backoff(n);
          if (this.now() + pause >= deadline) fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
          await this.wait(pause);
        }
      }
    };
  }
  // Bound read-only recovery asked by the application (after a restart, or its periodic check). The OTP it bound to THIS
  // contract opens the independent read-only connection. One short bounded attempt answers now; whatever is still open
  // is then followed in the background. No execution slot stays occupied for 20 minutes without progress.
  async recover(p, slot) {
    const hash = intentHash(p);
    let bought = null, s = null, attemptId = null, track = null;
    try {
      s = await this.broker.status(p);
      if (!snapshotMatches(s, p)) fail('BROKER_INTENT_MISMATCH');
      configFor(s, p);
      if (!s.requestHash || s.requestHash !== hash || !s.attemptId) fail('RECOVERY_NOT_BOUND');
      attemptId = s.attemptId;
      if (s.status === 'RECONCILED') { this.cleared(p); return { code: 200, status: 'READ_ONLY_RECONCILED' }; }
      const identityAudit = bindingEvidence(s.sessionBinding, p, this.now());
      if (this.aux.state !== 'READY' && !this.aux.connecting) await this.aux.acquire({ sessionUrl: p.sessionUrl, sessionId: p.sessionId, meta: { purpose: 'RECOVERY' } }); // proves the Demo identity
      const request = { purpose: 'RECOVERY', intentId: p.intentId, requestHash: hash, attemptId };
      track = { settled: s.status === 'SETTLED', bought: null, announced: false, dbStatus: s.status, followUp: this.counters() };
      const read = this.reader(this.aux, request, track.followUp), deadline = this.now() + LIMITS.totalMs - 6000;
      bought = s.evidence?.contractId ? s.evidence : await recoverEvidence({ rpc: read }, s, p);
      bought = { ...bought, ...identityAudit, durationSeconds: p.durationMinutes * 60 }; track.bought = bought;
      if (!/^[0-9]+$/.test(bought.contractId) || !Number.isSafeInteger(Number(bought.contractId)) || Number(bought.contractId) <= 0) fail('INVALID_CONTRACT_EVIDENCE');
      const expiry = expiryOf(bought);
      if (s.status === 'SETTLED' || (expiry !== null && this.now() >= expiry * 1000)) {
        try {
          if (s.status === 'SETTLED') await this.reconcile(p, hash, attemptId, bought, this.retrying(read, deadline, c => this.note(p, hash, attemptId, bought, c, true)), deadline, track);
          else await this.follow(p, hash, attemptId, bought, deadline, track, { read, independent: true });
          return { code: 200, status: 'READ_ONLY_RECONCILED' };
        } catch (e) { if (!RECOVERY_RETRY.includes(codeOf(e))) throw e; }
        this.block(p, track.bought, 'RECOVERY_IN_PROGRESS', track.settled);
        await this.reportHold(p, hash, attemptId, track.bought, 'RECOVERY_IN_PROGRESS', track.settled); // durable before returning a background-monitor status
        this.keepRecovering(p, hash, attemptId, track.bought, { dbStatus: track.dbStatus, settled: track.settled });
        return { code: 202, status: 'READ_ONLY_RECOVERY_STARTED' };
      }
      // Still open: the normal read-only monitor resumes on the renewable connections, inside the usual window.
      this.startMonitor(p, hash, attemptId, bought, slot, Math.min(this.now() + LIMITS.monitorMs, expiry === null ? Infinity : expiry * 1000 + LIMITS.monitorMs - p.durationMinutes * 60000), { dbStatus: s.status });
      return { code: 202, status: 'READ_ONLY_RECOVERY_STARTED' };
    } catch (e) {
      const code = codeOf(e), settled = track?.settled === true || s?.status === 'SETTLED';
      this.faults++; this.block(p, track?.bought ?? bought, code, settled);
      this.log({ event: 'ATTEMPT_ENDED', outcome: 'UNCERTAIN_EXECUTION', code, phase: 'RECOVERY', intentId: p.intentId, faultsAfter: this.faults });
      // The contract is never moved backwards: "unknown" is recorded only from a state that allows it.
      if (attemptId && !settled && UNKNOWN_ALLOWED_FROM.includes(track?.dbStatus ?? s?.status)) await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought || {}).catch(() => {});
      if (attemptId) await this.reportHold(p, hash, attemptId, track?.bought ?? bought, code, settled);
      if (attemptId && holdKind(code) !== 'FINANCIAL_DIVERGENCE' && RECOVERY_RETRY.includes(code))
        this.keepRecovering(p, hash, attemptId, track?.bought ?? bought, { dbStatus: 'EXECUTION_STATUS_UNKNOWN', settled, preBuy: s?.preBuy ?? null, identity: null });
      return { code: 409, status: 'EXECUTION_STATUS_UNKNOWN' };
    }
  }
  counters() { return { transientFaults: 0, sessionRenewals: 0, alternateReads: 0 }; }

  // Read-only monitor of one bought contract. While its window lasts it renews the connection by itself, backs off with
  // jitter and, after the expiry, also asks the independent official source. If the window ends without an official
  // answer the contract becomes of UNKNOWN result exactly as before: the database suspends the authorization and raises
  // the kill switch, and the executor keeps trying read-only in the background. Reconciling never re-enables buying:
  // only the Admin's two-step activation does.
  startMonitor(p, hash, attemptId, bought, slot = { monitor: null }, deadline, { dbStatus = 'BUY_CONFIRMED' } = {}) {
    this.slots.set(p.intentId, slot);
    const track = { settled: false, bought, announced: false, dbStatus, followUp: this.counters() };
    slot.monitor = this.follow(p, hash, attemptId, bought, deadline, track).catch(async e => {
      const code = codeOf(e);
      // This contract (and only this one) is now critically pending: locally at once, durably in the database with its code.
      this.faults++; this.block(p, track.bought, code, track.settled);
      this.log({ event: 'MONITOR_ENDED_UNKNOWN', intentId: p.intentId, contractId: bought.contractId, code, kind: holdKind(code), phase: this.phaseOf(track.bought, track.settled), faultsAfter: this.faults, followUp: track.followUp });
      // Before the official settlement the contract itself becomes of unknown result (installed rule), once. After it, the
      // official result stays recorded and immutable and only the hold is opened.
      if (!track.settled && UNKNOWN_ALLOWED_FROM.includes(track.dbStatus)) { await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought).catch(() => {}); track.dbStatus = 'EXECUTION_STATUS_UNKNOWN'; }
      await this.reportHold(p, hash, attemptId, track.bought, code, track.settled);
      // Persistent unavailability is not a verdict: the read-only recovery goes on, spaced, without occupying a slot.
      if (holdKind(code) !== 'FINANCIAL_DIVERGENCE') this.keepRecovering(p, hash, attemptId, track.bought, { dbStatus: track.dbStatus, settled: track.settled });
    }).finally(() => { slot.monitor = null; this.slots.delete(p.intentId); for (const k of this.noted) if (k.startsWith(p.intentId + ':')) this.noted.delete(k); });
  }
  // Spaced, bounded, read-only attempts on the independent connection (own OTP bound to the contract), also while the
  // authorization is suspended. It ends when the contract is officially reconciled, when a real disagreement is proven
  // (durable hold for human review) or when the recovery window closes. It never sends a buy, never repeats a signal and
  // never reactivates the authorization.
  keepRecovering(p, hash, attemptId, bought, extra = {}) {
    if (this.recoveries.has(p.intentId)) return;
    const r = { attempts: 0, startedAt: this.now(), kick: null, bought, settled: extra.settled === true, dbStatus: extra.dbStatus ?? 'EXECUTION_STATUS_UNKNOWN', followUp: this.counters() };
    this.recoveries.set(p.intentId, r);
    r.task = (async () => {
      const until = this.now() + LIMITS.recoveryWindowMs;
      while (this.now() < until) {
        const base = LIMITS.recoveryRetryMs[Math.min(r.attempts, LIMITS.recoveryRetryMs.length - 1)];
        await Promise.race([this.wait(Math.round(base * (1 + this.random() * LIMITS.backoffJitter))), new Promise(res => { r.kick = res; })]); r.kick = null;
        r.attempts++;
        try {
          if (await this.recoverOnce(p, hash, attemptId, extra, r)) { this.log({ event: 'RECOVERY_RECONCILED', intentId: p.intentId, contractId: r.bought?.contractId ?? null, attempts: r.attempts, waitedMs: this.now() - r.startedAt }); return; }
        } catch (e) {
          const code = codeOf(e); this.block(p, r.bought, code, r.settled);
          this.log({ event: 'RECOVERY_ENDED_DIVERGENCE', intentId: p.intentId, contractId: r.bought?.contractId ?? null, code, kind: holdKind(code), attempts: r.attempts });
          await this.reportHold(p, hash, attemptId, r.bought, code, r.settled); return;
        }
      }
      this.log({ event: 'RECOVERY_WINDOW_ENDED', intentId: p.intentId, contractId: r.bought?.contractId ?? null, attempts: r.attempts });
    })().catch(() => {}).finally(() => { this.recoveries.delete(p.intentId); });
  }
  async recoverOnce(p, hash, attemptId, extra, r) {
    const deadline = this.now() + LIMITS.recoveryAttemptMs, request = { purpose: 'RECOVERY', intentId: p.intentId, requestHash: hash, attemptId };
    const read = this.reader(this.aux, request, r.followUp);
    const track = { settled: r.settled, bought: r.bought, announced: false, dbStatus: r.dbStatus, followUp: r.followUp };
    try {
      if (!r.bought?.contractId) {
        if (!extra.preBuy) return false; // nothing official to look for
        r.bought = { ...await recoverEvidence({ rpc: read }, { preBuy: extra.preBuy, evidence: null }, p), ...(extra.identity ?? {}), durationSeconds: p.durationMinutes * 60 }; track.bought = r.bought;
      }
      if (r.settled) await this.reconcile(p, hash, attemptId, r.bought, this.retrying(read, deadline, c => this.note(p, hash, attemptId, r.bought, c, true)), deadline, track);
      else await this.follow(p, hash, attemptId, r.bought, deadline, track, { read, independent: true });
      return true;
    } catch (e) {
      r.bought = track.bought ?? r.bought; r.settled = track.settled; r.dbStatus = track.dbStatus;
      const code = codeOf(e);
      if (code === 'SESSION_REFUSED' && e.reason === 'CONTRACT_ALREADY_RECONCILED') { this.cleared(p); return true; }
      if (RECOVERY_RETRY.includes(code)) return false;
      throw e;
    }
  }
  // Statement reconciliation of an officially SETTLED contract. Read-only and bounded: the settlement and its statement
  // rows are published by Deriv at different moments, so the plain absence of a row (or an unreadable page) is read
  // again a limited number of times inside the monitor window. A row that disagrees with the contract fails at once,
  // and an absence that outlives the limit ends as an unknown situation exactly as before: authorization suspended.
  // Nothing here can send a buy, release a reservation or reactivate anything. first = a statement already read.
  async settledStatement(rpc, settled, p, deadline, onPending, first = null) {
    const startedAt = this.now();
    for (let attempt = 1; ; attempt++) {
      let code;
      try {
        const statement = attempt === 1 && first ? first : await readStatement({ rpc }, settled.startTime - 60, settled.expiration + 120);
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
  // Official statement + balance of a settled contract -> RECONCILED. rpc already retries transient failures.
  async reconcile(p, hash, attemptId, settled, rpc, deadline, track, first = null) {
    const reconciliation = await this.settledStatement(rpc, settled, p, deadline, c => this.note(p, hash, attemptId, settled, c, true), first);
    const balance = await rpc({ balance: 1 }, 'balance');
    if (balance.balance?.loginid !== p.accountId || balance.balance?.currency !== 'USD') fail('DEMO_IDENTITY_NOT_PROVEN');
    reconciliation.balanceAfterSettlementCents = cents(balance.balance.balance);
    reconciliation.followUp = { ...track.followUp, ...(Number.isSafeInteger(settled.expiration) ? { reconciledAfterExpiryMs: Math.max(0, this.now() - settled.expiration * 1000) } : {}) };
    await this.broker.event(p, hash, attemptId, 'RECONCILED', reconciliation); track.dbStatus = 'RECONCILED';
    this.cleared(p);
  }
  // The independent official reading of a contract already bought: another connection, opened with its own OTP bound to
  // this contract. First the same contract query; if that also stays unanswered, the account statement (another call and
  // another rate bucket). Returns null while nothing official is available; throws only on evidence that disagrees.
  async alternate(p, hash, attemptId, bought, track, opts = {}) {
    const f = track.followUp; f.alternateReads++;
    const read = opts.read ?? this.reader(this.aux, { purpose: 'ALTERNATE', intentId: p.intentId, requestHash: hash, attemptId }, f);
    try {
      if (!opts.statementOnly) {
        try {
          const result = await read({ proposal_open_contract: 1, contract_id: Number(bought.contractId) }, 'proposal_open_contract');
          return { result, read, source: 'CONTRACT_ALTERNATE_CONNECTION' };
        } catch (e) { const code = codeOf(e); if (!FOLLOW_TRANSIENT.includes(code)) throw e; this.note(p, hash, attemptId, bought, code, false); }
      }
      const expiry = expiryOf(bought);
      if (!Number.isSafeInteger(bought.startTime) || expiry === null) return null;
      const statement = await readStatement({ rpc: read }, bought.startTime - 60, expiry + 120);
      const settled = statementSettlement(statement, bought, p);
      return settled ? { settled, read, source: 'OFFICIAL_STATEMENT', statement } : null;
    } catch (e) {
      const code = codeOf(e);
      if (code === 'SESSION_REFUSED' && e.reason === 'CONTRACT_ALREADY_RECONCILED') throw e;
      if (!FOLLOW_TRANSIENT.includes(code) && !STATEMENT_PENDING.includes(code) && code !== 'ALTERNATE_EVIDENCE_INCONCLUSIVE') throw e;
      this.note(p, hash, attemptId, bought, code, false);
      this.log({ event: 'ALTERNATE_READ_UNAVAILABLE', intentId: p.intentId, contractId: bought.contractId, code });
      return null;
    }
  }
  // The database may already be ahead (a late event of another follow-up, a recovery after a restart): its answer says
  // so and nothing is ever moved backwards.
  async record(p, hash, attemptId, state, evidence, track) {
    const r = await this.broker.event(p, hash, attemptId, state, evidence);
    track.dbStatus = r?.superseded === true && typeof r.status === 'string' ? r.status : state === 'SETTLEMENT_PENDING' ? track.dbStatus : state;
    return track.dbStatus;
  }
  async follow(p, hash, attemptId, bought, deadline, track, opts = {}) {
    track.bought = bought; const f = track.followUp;
    const request = { purpose: 'MONITOR', intentId: p.intentId, requestHash: hash, attemptId };
    const main = opts.read ?? this.reader(this.session, request, f), poc = { proposal_open_contract: 1, contract_id: Number(bought.contractId) };
    let failures = 0, stalledSince = null;
    while (this.now() < deadline) {
      let result = null, settled = null, read = main, source = 'CONTRACT', statement = null;
      try { result = await main(poc, 'proposal_open_contract'); failures = 0; stalledSince = null; }
      catch (e) {
        // A failed read of a contract that is still open (or just expired) is not a verdict about it: the exact code is
        // recorded and the contract is read again, never past the window. Evidence that disagrees is not retried.
        const code = codeOf(e);
        if (code === 'SESSION_REFUSED' && e.reason === 'CONTRACT_ALREADY_RECONCILED') { this.cleared(p); return; }
        if (!FOLLOW_TRANSIENT.includes(code)) throw e;
        this.note(p, hash, attemptId, bought, code, false); f.transientFaults++; failures++; stalledSince ??= this.now();
        const expiry = expiryOf(bought);
        if (expiry !== null && this.now() >= expiry * 1000 && (opts.independent || failures >= LIMITS.alternateAfterFailures || this.now() - stalledSince >= LIMITS.alternateAfterMs)) {
          let alt = null;
          try { alt = await this.alternate(p, hash, attemptId, bought, track, opts.independent ? { read: main, statementOnly: true } : {}); }
          catch (x) { if (codeOf(x) === 'SESSION_REFUSED' && x.reason === 'CONTRACT_ALREADY_RECONCILED') { this.cleared(p); return; } throw x; }
          if (alt) { result = alt.result ?? null; settled = alt.settled ?? null; read = alt.read; source = alt.source; statement = alt.statement ?? null; }
        }
        if (!result && !settled) {
          // After expiry, 45 s without progress is enough: durable uncertainty, release the execution slot, and keep
          // only short spaced read-only recoveries. Never wait 20 minutes on a connection with no progress.
          if (expiry !== null && this.now() >= expiry * 1000 && this.now() - stalledSince >= LIMITS.monitorStallMs) fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
          const pause = this.backoff(failures);
          if (this.now() + pause >= deadline) fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
          await this.wait(pause); continue;
        }
      }
      if (result) {
        bought = contractEvidence(result.proposal_open_contract, bought, p); track.bought = bought;
        if (bought.evidenceErrors?.length) fail('ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW');
        if (!track.announced) {
          if (await this.record(p, hash, attemptId, 'BUY_CONFIRMED', bought, track) === 'BUY_CONFIRMED') await this.record(p, hash, attemptId, 'SETTLEMENT_PENDING', bought, track);
          track.announced = true;
          if (track.dbStatus === 'RECONCILED') { this.cleared(p); return; }
        }
        settled = settlementEvidence(result, bought);
        if (settled && source !== 'CONTRACT') settled.settlementSource = source;
      }
      if (settled) {
        const rpc = this.retrying(read, deadline, c => { this.note(p, hash, attemptId, settled, c, true); f.transientFaults++; });
        if (await this.record(p, hash, attemptId, 'SETTLED', settled, track) === 'RECONCILED') { this.cleared(p); return; }
        track.settled = true; track.bought = settled;
        await this.reconcile(p, hash, attemptId, settled, rpc, deadline, track, statement);
        return;
      }
      // The duration is fixed, so the contract is read once now and again only after its official expiry (the
      // trading bucket is shared by every open contract: 80 calls per minute per user).
      const untilExpiry = bought.expiration * 1000 + LIMITS.settleLagMs - this.now();
      await this.wait(Math.max(opts.independent ? 1000 : 5000, Math.min(untilExpiry, deadline - this.now())));
    }
    fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
  }
}
