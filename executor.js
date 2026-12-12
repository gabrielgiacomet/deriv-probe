import { evaluateProposal } from './economics.js';
import { AUTHORIZATION, authenticate, validatePayload, intentHash, newId, LIMITS, cents, fail, validAppId } from './protocol.js';
import { ackEvidence, identityEvidence, contractEvidence, readStatement, recoverEvidence } from './evidence.js';
import { latencyMetrics } from './telemetry.js';
import { validateConfig, configWindowOpen, admit, INFRASTRUCTURE_SLOT_LIMIT } from './operational-config.js';

// Outcome classes (V16 REV1). Only codes proven pre-send and benign are listed; anything unknown is TECHNICAL.
export const FAULT_LIMIT = 3;
export const BENIGN_REJECTIONS = Object.freeze(['INSUFFICIENT_ECONOMIC_EDGE','EXPOSURE_BLOCKED','OUTSIDE_CONFIG_WINDOW']);
export const INTEGRITY_VIOLATIONS = Object.freeze(['BROKER_INTENT_MISMATCH','CONFIG_INTENT_MISMATCH','RECOVERY_NOT_BOUND',
  'ACK_QUOTE_PARITY_FAILURE','ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW','DEMO_IDENTITY_NOT_PROVEN','STATEMENT_PARITY_FAILURE','INVALID_APP_ID','UNKNOWN_CONTRACT_PENDING_RECONCILIATION']);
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

// enabled is injected ONLY by offline tests. The shipped worker always passes false.
export class Executor {
  constructor({ secret, accountId, broker, socketFactory, enabled = false, now = Date.now, wait = ms => new Promise(r => setTimeout(r, ms)) }) {
    this.secret = secret; this.accountId = accountId; this.broker = broker; this.socketFactory = socketFactory;
    this.enabled = enabled; this.now = now; this.wait = wait; this.slots = new Map(); this.killed = false; this.faults = 0;
    this.diagnosticFaults = 0;
    this.reconcileRequired = false;
    this.log = (e) => { try { console.log(JSON.stringify({ d1Telemetry: 'V16_REV1', ...e })); } catch {} };
  }
  kill() { this.killed = true; } // Does not close an already-bought contract's read-only monitoring.
  async handle({ method, path, headers, raw }) {
    if (method !== 'POST' || !['/demo/execute','/demo/recover','/demo/kill','/demo/diagnostic'].includes(path)) return { code: 405, status: 'METHOD_NOT_ALLOWED' };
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
        // Controlled recovery: authenticated, non-financial round trip proves broker/DB health;
        // never clears kill, pending reconciliation or a busy slot (time alone never resets).
        if (this.faults > 0 && !this.killed && !this.reconcileRequired && this.slots.size === 0) {
          this.log({ event: 'CIRCUIT_RECOVERED', faultsBefore: this.faults }); this.faults = 0; }
        return { code: 200, status: 'BIDIRECTIONAL_HMAC_VERIFIED' };
      }
      if (path === '/demo/kill') {
        if (raw !== '{}') fail('INVALID_D1_INTENT');
        this.kill();
        await this.broker.replay(nonce, Number(headers['x-d1-timestamp']), path);
        await this.broker.kill();
        return { code: 200, status: 'KILL_SWITCH_ACTIVE' };
      }
      let p; try { p = JSON.parse(raw); } catch { fail('INVALID_D1_INTENT'); }
      validatePayload(p, this.accountId, this.now(), path === '/demo/recover');
      if (path === '/demo/execute' && !this.enabled) return { code: 423, status: 'BUY_DISABLED' };
      await this.broker.replay(nonce, Number(headers['x-d1-timestamp']), path);
      if (this.slots.has(p.intentId)) return { code: 409, status: 'DUPLICATE_INTENT' };
      if (this.slots.size >= INFRASTRUCTURE_SLOT_LIMIT) return { code: 429, status: 'EXECUTOR_BUSY' };
      if (path === '/demo/execute' && (this.killed || this.faults >= FAULT_LIMIT || this.reconcileRequired)) return { code: 423, status: 'EXECUTOR_CIRCUIT_OPEN' };
      const slot = { intentId: p.intentId, monitor: null, socket: null };
      this.slots.set(p.intentId, slot);
      try { return await this.run(p, nonce, path === '/demo/recover', slot); }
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
  async run(p, nonce, recovering, slot = { monitor: null, socket: null }) {
    const hash = intentHash(p);
    let attemptId = newId();
    let consumed = false, bought = null, s = null, quote = null, phase = 'STATUS';
    const t0 = this.now();
    const socket = this.socketFactory(); slot.socket = socket;
    const deadline = setTimeout(() => socket.close(), LIMITS.totalMs);
    try {
      s = await this.broker.status(p);
      if (!snapshotMatches(s, p)) fail('BROKER_INTENT_MISMATCH');
      const config = configFor(s, p);
      if (!recovering) {
        if (!configWindowOpen(config, this.now())) fail('OUTSIDE_CONFIG_WINDOW');
        if (!Array.isArray(s.openContracts)) fail('BROKER_INVALID_RESPONSE');
        const blockReason = admit(config, s.openContracts.filter(x => x.intentId !== p.intentId));
        // An unknown contract is a critical state, never a benign exposure rejection.
        if (blockReason === 'UNKNOWN_CONTRACT_PENDING_RECONCILIATION') fail('UNKNOWN_CONTRACT_PENDING_RECONCILIATION');
        if (blockReason) fail('EXPOSURE_BLOCKED');
        if ([...this.slots.keys()].filter(k => k !== p.intentId).length >= config.maxConcurrent) fail('EXPOSURE_BLOCKED');
      }
      if (!recovering && (s.killSwitch !== false || s.safetyVerified !== true || s.status !== 'VALIDATING' ||
          s.otpAccountVerified !== true || s.requestHash ||
          s.administrativeAuthorizationActive !== true || !Number.isSafeInteger(s.administrativeValidUntil) ||
          s.administrativeValidUntil <= this.now() || p.validUntil > s.administrativeValidUntil)) fail('GOVERNANCE_BLOCKED');
      if (recovering && (!s.requestHash || s.requestHash !== hash || !s.attemptId)) fail('RECOVERY_NOT_BOUND');
      if (recovering) attemptId = s.attemptId;
      await socket.connect(p.sessionUrl);
      const identity = await socket.rpc({ balance: 1 }, 'balance');
      const identityAudit = identityEvidence(identity.balance, s.sessionBinding, p, this.now());
      if (recovering) {
        bought = s.evidence?.contractId ? s.evidence : await recoverEvidence(socket,s,p);
        bought = { ...bought, ...identityAudit, durationSeconds:p.durationMinutes*60 };
        if (!/^[0-9]+$/.test(bought.contractId) || !Number.isSafeInteger(Number(bought.contractId)) ||
            Number(bought.contractId) <= 0) fail('INVALID_CONTRACT_EVIDENCE');
        if(s.status==='SETTLED'){
          const statement=await readStatement(socket,bought.startTime-60,bought.expiration+120);
          const reconciliation=reconciliationEvidence(statement,bought,p.accountId);
          await this.broker.event(p,hash,s.attemptId,'RECONCILED',reconciliation);
          return {code:200,status:'READ_ONLY_RECONCILED'};
        }
        clearTimeout(deadline);
        this.startMonitor(p, hash, s.attemptId, socket, bought, slot);
        return { code: 202, status: 'READ_ONLY_RECOVERY_STARTED' };
      }
      const websocketConnectedAt = this.now(), proposalRequestedAt = this.now();
      phase = 'PROPOSAL'; quote = await socket.rpc({ proposal: 1, amount: p.stakeCents / 100, basis: 'stake', contract_type: p.direction,
        currency: 'USD', duration: p.durationMinutes, duration_unit: 'm', underlying_symbol: 'frx' + p.pair.replace('/','') }, 'proposal');
      const q = quote.proposal;
      const quoteMetrics = evaluateProposal(quote,{pair:p.pair,direction:p.direction,decisionAt:p.decisionAt,stakeCents:p.stakeCents,durationMinutes:p.durationMinutes,probability:s.decisionProbability,requiredEdge:s.requiredEdge,window:config.window},this.now(),this.now());
      if (!q || typeof q.id !== 'string' || !q.id || q.id.startsWith('RWQ1:') || q.id.length > 128 ||
          cents(q.ask_price) !== p.stakeCents || cents(q.payout) <= p.stakeCents || !Number.isFinite(q.spot_time) ||
          q.spot_time * 1000 > this.now() || this.now() - q.spot_time * 1000 > 30000 ||
          typeof s.decisionProbability !== 'number' || s.decisionProbability < 0 || s.decisionProbability > 1 ||
          typeof s.requiredEdge !== 'number' || s.requiredEdge < 0 || s.requiredEdge > 1 ||
          s.decisionProbability - q.ask_price / q.payout < s.requiredEdge) fail('INELIGIBLE_EXACT_PROPOSAL');
      validatePayload(p, this.accountId, this.now());
      if (!validAppId(s.appId)) fail('INVALID_APP_ID');
      if (this.killed) fail('KILL_SWITCH_ACTIVE');
      const preBuy = { ...identityAudit,proposalId:q.id,appId:s.appId,pair:p.pair,direction:p.direction,stakeCents:p.stakeCents,configHash:config.configHash,configVersion:config.configVersion,intelligenceVersion:config.intelligenceVersion,
        shortcode:typeof q.shortcode==='string'?q.shortcode:null,quoteAskCents:cents(q.ask_price),quotePayoutCents:cents(q.payout),
        signalTimestamp:p.decisionAt,websocketConnectedAt,proposalRequestedAt,proposalReceivedAt:this.now(),buyRequestedAt:this.now(),
        quoteStartEpoch:quoteMetrics.officialStart,quoteExpirationEpoch:quoteMetrics.officialExpiration,
        decisionId:s.decisionId ?? null,paperTradeId:s.paperTradeId ?? null,
        paperEntryPrice:s.paper?.entryPrice ?? null,paperBarrier:s.paper?.barrier ?? null,
        paperExpiration:s.paper?.expiration ?? null,paperPayoutCents:s.paper?.payoutCents ?? null,
        paperEntryPriceSource:s.paper?.entryPriceSource ?? null,paperQuotedAskCents:s.paper?.quotedAskCents ?? null,
        paperStakeCents:s.paper?.stakeCents ?? null,paperReturnOnStake:s.paper?.returnOnStake ?? null,
        paperProbability:s.paper?.probability ?? null,paperEconomicEdge:s.paper?.economicEdge ?? null };
      phase = 'RESERVATION';
      const reserved = await this.broker.reservePreflight(p,quoteMetrics);
      if(reserved.reserved !== true || reserved.intentId !== p.intentId) fail('D1_RESERVATION_BLOCKED');
      s = await this.broker.status(p);
      if(s.status !== 'CAPITAL_RESERVED' || s.killSwitch !== false || s.safetyVerified !== true ||
         s.administrativeAuthorizationActive !== true || !Number.isSafeInteger(s.administrativeValidUntil) ||
         s.administrativeValidUntil <= this.now() || p.validUntil > s.administrativeValidUntil) fail('D1_RESERVATION_BLOCKED');
      // The durable broker atomically marks SUBMITTING and stores hash/nonce/attempt before any buy.
      evaluateProposal(quote,{pair:p.pair,direction:p.direction,decisionAt:p.decisionAt,stakeCents:p.stakeCents,durationMinutes:p.durationMinutes,probability:s.decisionProbability,requiredEdge:s.requiredEdge,window:config.window},quoteMetrics.receivedAt,this.now());
      phase = 'CLAIM'; consumed = true; // Claim response loss may hide a committed permanent send marker.
      const claim = await this.broker.claim(p, hash, nonce, attemptId, preBuy);
      if (claim.granted !== true || claim.requestHash !== hash || claim.attemptId !== attemptId || claim.intentId !== p.intentId)
        return { code: 409, status: 'ALREADY_CONSUMED' };
      // Once claimed, any failure or late kill consumes the right permanently, including before send.
      if (this.killed || p.validUntil <= this.now()) fail('SEND_ABORTED_AFTER_CLAIM');
      const last = await this.broker.status(p);
      if (last.killSwitch !== false || last.safetyVerified !== true || last.requestHash !== hash || last.attemptId !== attemptId ||
          last.status !== 'SUBMITTING' || last.administrativeAuthorizationActive !== true ||
          !Number.isSafeInteger(last.administrativeValidUntil) || last.administrativeValidUntil <= this.now() ||
          p.validUntil > last.administrativeValidUntil) fail('SEND_ABORTED_AFTER_CLAIM');
      if(this.killed)fail('SEND_ABORTED_AFTER_CLAIM');
      // The final status read can cross either deadline or the 17:00 BRT boundary.
      validatePayload(p,this.accountId,this.now());
      evaluateProposal(quote,{pair:p.pair,direction:p.direction,decisionAt:p.decisionAt,stakeCents:p.stakeCents,durationMinutes:p.durationMinutes,probability:s.decisionProbability,requiredEdge:s.requiredEdge,window:config.window},quoteMetrics.receivedAt,this.now());
      const buyRequestedAt=this.now();
      const ack = await socket.rpc({ buy: q.id, price: p.stakeCents / 100 }, 'buy');
      const {quoteStartEpoch,quoteExpirationEpoch,...financialEvidence}=preBuy;
      bought = { ...financialEvidence,...buyEvidence(ack, p, q.id),durationSeconds:p.durationMinutes*60,buyRequestedAt,buyAcknowledgedAt:this.now() };
      // Official Deriv buy_response.schema.json omits expiry_time (confirmed in proposal_open_contract)
      // and buy.start_time may legitimately advance within the 30s quote freshness window; duration (900s) and payout never relax.
      const ackShift = bought.startTime !== undefined ? bought.startTime - quoteStartEpoch : null;
      if (bought.demoPayoutCents !== quoteMetrics.payoutCents ||
          (bought.startTime !== undefined && (ackShift < 0 || ackShift > 30)) ||
          (bought.expiration !== undefined && (bought.startTime === undefined || bought.expiration - bought.startTime !== p.durationMinutes * 60)))
        fail('ACK_QUOTE_PARITY_FAILURE');
      bought.latencies=latencyMetrics(bought);
      const identified = bought.buyTransactionId && bought.buyPriceCents===p.stakeCents && !bought.evidenceErrors.length;
      await this.broker.event(p, hash, attemptId, identified?'BUY_CONFIRMED':'EXECUTION_STATUS_UNKNOWN', bought);
      clearTimeout(deadline);
      this.startMonitor(p, hash, attemptId, socket, bought, slot);
      return { code: 202, status: identified ? 'BUY_CONFIRMED' : 'BUY_IDENTIFIED_DETAILS_PENDING' };
    } catch (e) {
      const code = typeof e?.message === 'string' && /^[A-Z0-9_]{3,64}$/.test(e.message) ? e.message : 'UNCLASSIFIED_ERROR';
      const cls = classifyOutcome(code, { consumed, recovering });
      const faultsBefore = this.faults;
      if (cls !== 'ECONOMIC_REJECTION') this.faults++;
      const q = quote?.proposal, ask = centsOrNull(q?.ask_price), pay = centsOrNull(q?.payout);
      const prob = num(s?.decisionProbability), req = num(s?.requiredEdge);
      const demoBe = ask && pay ? ask / pay : null, demoEdge = prob !== null && demoBe !== null ? prob - demoBe : null;
      const paperBe = num(s?.paper?.quotedAskCents) && num(s?.paper?.payoutCents) ? s.paper.quotedAskCents / s.paper.payoutCents : null;
      this.log({ event: 'ATTEMPT_ENDED', outcome: cls, code, phase, decisionId: s?.decisionId ?? null, intentId: p.intentId,
        pair: p.pair, direction: p.direction, probability: prob, paperAskCents: num(s?.paper?.quotedAskCents), paperPayoutCents: num(s?.paper?.payoutCents),
        paperBreakEven: paperBe, paperEdge: num(s?.paper?.economicEdge), requiredEdge: req, demoAskCents: ask, demoPayoutCents: pay,
        demoBreakEven: demoBe, demoEdge, edgeGap: demoEdge !== null && req !== null ? demoEdge - req : null,
        latencyDecisionToExecutorMs: Number.isSafeInteger(p.decisionAt) ? t0 - p.decisionAt : null,
        latencyExecutorToProposalMs: quote ? this.now() - t0 : null, faultsBefore, faultsAfter: this.faults,
        circuitOpenBefore: faultsBefore >= FAULT_LIMIT, circuitOpenAfter: this.faults >= FAULT_LIMIT });
      if (consumed || recovering) {
        // Unknown result: never resend; new buys stop until the official state is reconciled.
        if (consumed) this.reconcileRequired = true;
        await this.broker.event(p, hash, attemptId, 'EXECUTION_STATUS_UNKNOWN', bought || {}).catch(() => {});
        if (bought?.contractId) this.startMonitor(p,hash,attemptId,socket,bought,slot);
        return { code: 409, status: 'EXECUTION_STATUS_UNKNOWN' };
      }
      try { await this.broker.abandonUnsent(p); }
      catch {
        // Never silent: a reservation that could not be released is a technical fault and stays visible.
        if (cls === 'ECONOMIC_REJECTION') this.faults++;
        this.log({ event: 'RESERVATION_RELEASE_FAILED', intentId: p.intentId, code, faultsAfter: this.faults });
        return { code: 503, status: 'RESERVATION_RELEASE_FAILED' };
      }
      if (cls === 'ECONOMIC_REJECTION') return { code: 409, status: 'REJECTED_' + code };
      return { code: 423, status: cls === 'INTEGRITY_VIOLATION' ? 'INTEGRITY_BLOCKED' : 'EXECUTOR_BLOCKED' };
    } finally {
      clearTimeout(deadline);
      if (!slot.monitor) { socket.close(); slot.socket = null; }
    }
  }
  startMonitor(p, hash, attemptId, socket, bought, slot = { monitor: null }) {
    this.slots.set(p.intentId, slot);
    slot.monitor = this.follow(p, hash, attemptId, socket, bought).catch(async () => {
      this.faults++;
      await this.broker.event(p,hash,attemptId,'EXECUTION_STATUS_UNKNOWN',bought).catch(()=>{});
    })
      .finally(() => { socket.close(); slot.monitor = null; this.slots.delete(p.intentId); });
  }
  async follow(p, hash, attemptId, socket, bought) {
    const start = this.now();
    while (this.now() - start < LIMITS.monitorMs) {
      const result = await socket.rpc({ proposal_open_contract: 1, contract_id: Number(bought.contractId) }, 'proposal_open_contract');
      bought = contractEvidence(result.proposal_open_contract,bought,p);
      if (bought.evidenceErrors?.length) fail('ACK_INTEGRITY_REQUIRES_HUMAN_REVIEW');
      await this.broker.event(p, hash, attemptId, 'BUY_CONFIRMED', bought);
      await this.broker.event(p, hash, attemptId, 'SETTLEMENT_PENDING', bought);
      const settled = settlementEvidence(result, bought);
      if (settled) {
        await this.broker.event(p, hash, attemptId, 'SETTLED', settled);
        const statement=await readStatement(socket,bought.startTime-60,bought.expiration+120);
        const reconciliation=reconciliationEvidence(statement,settled,p.accountId);
        const balance = await socket.rpc({balance:1},'balance');
        if(balance.balance?.loginid!==p.accountId || balance.balance?.currency!=='USD')fail('DEMO_IDENTITY_NOT_PROVEN');
        reconciliation.balanceAfterSettlementCents=cents(balance.balance.balance);
        await this.broker.event(p,hash,attemptId,'RECONCILED',reconciliation);
        this.reconcileRequired = false; // database still blocks while any other contract is unknown
        return;
      }
      await this.wait(5000);
    }
    fail('MONITOR_TIMEOUT_REQUIRES_RECOVERY');
  }
}