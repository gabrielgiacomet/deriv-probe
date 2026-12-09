import { cents, fail, PAIRS } from './protocol.js';
import { configWindowOpen } from './operational-config.js';

// Preparation only: data adapters never modify the BI15 decision or its Paper book.
// V16: stake and duration come from the canonical config attached by the database to the row.
function decisionConfig(row) {
  const c = row?.operationalConfig;
  if (!c || !Number.isSafeInteger(c.stakeCents) || !Number.isSafeInteger(c.durationMinutes)) fail('CONFIG_REQUIRED');
  return c;
}
export function naturalDecision(row, signal, now = Date.now()) {
  if (!row || !signal || row.account_id !== 'BI15_CONTEXT_MULTI_CANARY_PAPER_V2' ||
      row.signal_id !== signal.id || row.pair !== signal.pair || row.direction !== signal.direction ||
      signal.signal_population !== 'APPROVED_SHADOW_SIGNAL' || signal.arm !== 'BI15_TF_MULTI_1M_5M' ||
      Date.parse(signal.decision_time) !== Date.parse(row.decision_time) ||
      row.status !== 'OPEN' || !PAIRS.includes(row.pair) || !['CALL', 'PUT'].includes(row.direction)) fail('NATURAL_DECISION_REQUIRED');
  const decisionAt = Date.parse(row.decision_time), expiry = Date.parse(row.expiry_time);
  if (!Number.isSafeInteger(decisionAt) || expiry - decisionAt !== decisionConfig(row).durationMinutes * 60000 ||
      decisionAt > now || now - decisionAt >= 60000 || !configWindowOpen(decisionConfig(row), now) || !configWindowOpen(decisionConfig(row), decisionAt)) fail('NATURAL_DECISION_EXPIRED_OR_OUTSIDE_WINDOW');
  const probability = row.break_even_probability + row.economic_edge;
  if (!Number.isFinite(probability) || probability < 0 || probability > 1 ||
      !Number.isFinite(row.economic_edge) || row.economic_edge < 0 || row.economic_edge > 1) fail('PROBABILITY_UNAVAILABLE');
  return Object.freeze({ paperTradeId: row.id, decisionId: row.signal_id, pair: row.pair,
    direction: row.direction, decisionAt, durationMinutes: decisionConfig(row).durationMinutes, stakeCents: decisionConfig(row).stakeCents, configHash: row.operationalConfig.configHash, probability, window: decisionConfig(row).window,
    requiredEdge: row.economic_edge, paperExpiration: expiry });
}

export function proposalRequest(decision) {
  if (!PAIRS.includes(decision.pair) || !['CALL', 'PUT'].includes(decision.direction)) fail('INVALID_INSTRUMENT');
  return { proposal: 1, amount: decision.stakeCents / 100, basis: 'stake', contract_type: decision.direction,
    currency: 'USD', duration: decision.durationMinutes, duration_unit: 'm', underlying_symbol: 'frx' + decision.pair.replace('/', '') };
}

export function evaluateProposal(message, decision, receivedAt, now = Date.now()) {
  const q = message?.proposal, echo = message?.echo_req, expected = proposalRequest(decision);
  if (message?.msg_type !== 'proposal' || message.error || !q || !echo ||
      Object.entries(expected).some(([key, value]) => echo[key] !== value) ||
      typeof q.id !== 'string' || !q.id || q.id.trim() !== q.id || q.id.startsWith('RWQ1:') || q.id.length > 128 ||
      cents(q.ask_price) !== decision.stakeCents || cents(q.payout) <= decision.stakeCents ||
      !Number.isSafeInteger(q.spot_time) || q.spot_time * 1000 > receivedAt || receivedAt - q.spot_time * 1000 > 30000 ||
      !Number.isSafeInteger(receivedAt) || receivedAt > now || now - receivedAt > 30000 ||
      now - decision.decisionAt >= 60000 || decision.decisionAt > now || !configWindowOpen({ window: decision.window }, now) ||
      !Number.isSafeInteger(q.date_start) || !Number.isSafeInteger(q.date_expiry) ||
      q.date_expiry - q.date_start !== decision.durationMinutes * 60 || q.date_start * 1000 > receivedAt ||
      receivedAt - q.date_start * 1000 > 30000 || q.date_expiry * 1000 <= now) fail('EXACT_DEMO_PROPOSAL_REQUIRED');
  const askCents = cents(q.ask_price), payoutCents = cents(q.payout);
  const probability = decision.probability, requiredEdge = decision.requiredEdge;
  if (!Number.isFinite(probability) || probability < 0 || probability > 1 ||
      !Number.isFinite(requiredEdge) || requiredEdge < 0 || requiredEdge > 1) fail('PROBABILITY_UNAVAILABLE');
  const breakEvenProbability = askCents / payoutCents;
  const edge = probability - breakEvenProbability;
  if (edge < requiredEdge || probability * payoutCents - askCents <= 0) fail('INSUFFICIENT_ECONOMIC_EDGE');
  return Object.freeze({ proposalId: q.id, askCents, payoutCents,
    netReturnRatio: (payoutCents - askCents) / askCents, breakEvenProbability,
    probability, economicEdgeProbability: edge, economicEdgePp: edge * 100,
    expectedValueCents: probability * payoutCents - askCents,
    receivedAt, proposalSpotTime: q.spot_time, officialStart: q.date_start, officialExpiration: q.date_expiry });
}