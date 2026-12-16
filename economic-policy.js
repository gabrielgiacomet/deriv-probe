import { createHash } from 'node:crypto';

// BI15 Demo economic parity (V16 REV2). Pure: no I/O, no clock, no model. One versioned policy, read from the
// database-signed snapshot, decides whether a live Demo quote is still economically eligible for a signal that
// Paper already approved. The SQL twin is public.deriv_v16_economic_evaluate (integer math on both sides).
export const POLICY_ID = 'BI15_DEMO_ECONOMIC_PARITY';
// Code ceiling: the database may lower the tolerance or return to the strict rule, never raise it. A higher
// tolerance needs a new build, a new package hash and a new human homologation.
export const PAYOUT_TOLERANCE_CEILING_BPS = 70;
// Minimum margin the shared engine really requires (src/lib/bi15/engine.ts, decide()): a signal is tradable
// iff round4(P - round4(ask/payout)) >= 0. This is the engine's floor, not the edge a signal happened to reach.
export const CANONICAL_MIN_EDGE = 0;
export const SCALE = 10000; // probabilities, break-evens and edges are 4-decimal quantities in the engine
export const MODES = Object.freeze(['STRICT_PAPER_EDGE', 'PAYOUT_TOLERANCE']);
export const POLICY_FIELDS = Object.freeze(['policyId', 'policyVersion', 'mode', 'payoutToleranceBps', 'minEdge']);
export const ECONOMIC_REJECTIONS = Object.freeze(['PAYOUT_BELOW_TOLERANCE', 'NON_POSITIVE_EXPECTED_VALUE', 'EDGE_BELOW_MINIMUM', 'EDGE_BELOW_PAPER', 'PAPER_REFERENCE_UNAVAILABLE']);
const bad = c => { throw new Error(c); };
const int = v => Number.isSafeInteger(v);

export function policyText(p) { return JSON.stringify(POLICY_FIELDS.map(k => [k, p[k]])); }
export function policyHash(p) { return createHash('sha256').update(policyText(p)).digest('hex'); }
export function validatePolicy(p, ceiling = PAYOUT_TOLERANCE_CEILING_BPS) {
  if (!p || typeof p !== 'object' || Array.isArray(p)) bad('ECONOMIC_POLICY_INVALID');
  const keys = Object.keys(p).filter(k => k !== 'policyHash');
  if (keys.length !== POLICY_FIELDS.length || keys.some(k => !POLICY_FIELDS.includes(k)) || p.policyId !== POLICY_ID ||
      !int(p.policyVersion) || p.policyVersion < 1 || !MODES.includes(p.mode) || !int(p.payoutToleranceBps) || p.payoutToleranceBps < 0 ||
      (p.mode === 'STRICT_PAPER_EDGE' && p.payoutToleranceBps !== 0) || p.minEdge !== CANONICAL_MIN_EDGE) bad('ECONOMIC_POLICY_INVALID');
  if (p.payoutToleranceBps > ceiling) bad('ECONOMIC_POLICY_EXCEEDS_CEILING');
  if (p.policyHash !== undefined && p.policyHash !== policyHash(p)) bad('ECONOMIC_POLICY_HASH_MISMATCH');
  return Object.freeze({ ...p });
}
// Proportional to the stake, rounded DOWN to whole cents (conservative): US$10.00 at 70 bps = 7 cents; US$0.50 = 0.
export function toleranceCents(stakeCents, bps) { return Math.floor(stakeCents * bps / 10000); }
// round-half-up of stake/payout to 4 decimals, in integers (same quantity the engine stores as break_even_probability)
const breakEven = (stake, payout) => Math.floor((stake * 2 * SCALE + payout) / (2 * payout));
const scaled = (v) => { const n = Math.round(v * SCALE); return Number.isFinite(v) && Math.abs(v * SCALE - n) < 1e-6 ? n : null; };

// x: { stakeCents, probability, paperEdge, paperPayoutCents, demoPayoutCents }
//   probability = the probability frozen with the operational decision; paperEdge = the edge Paper recorded;
//   paperPayoutCents = gross payout of the Paper reference proposal for the same stake (null when it was not recorded).
export function evaluateParity(policy, x, ceiling = PAYOUT_TOLERANCE_CEILING_BPS) {
  const pol = validatePolicy(policy, ceiling);
  const S = x?.stakeCents, PD = x?.demoPayoutCents, P = typeof x?.probability === 'number' ? scaled(x.probability) : null;
  const E = typeof x?.paperEdge === 'number' ? scaled(x.paperEdge) : null;
  const PP = int(x?.paperPayoutCents) && x.paperPayoutCents > S ? x.paperPayoutCents : null;
  if (!int(S) || S <= 0 || !int(PD) || PD <= S) bad('ECONOMIC_INPUT_INVALID');
  if (P === null || P <= 0 || P > SCALE || (E !== null && (E < 0 || E > SCALE))) bad('PROBABILITY_UNAVAILABLE');
  const beDemo = breakEven(S, PD), edgeDemo = P - beDemo, evDemo = P * PD - S * SCALE;
  const bePaper = PP !== null ? breakEven(S, PP) : E !== null ? P - E : null;
  const edgePaper = E !== null ? E : PP !== null ? P - breakEven(S, PP) : null;
  const evPaper = PP !== null ? P * PP - S * SCALE : null;
  const tolerant = pol.mode === 'PAYOUT_TOLERANCE' && PP !== null;
  const difference = PP !== null ? Math.max(0, PP - PD) : null, tolerance = tolerant ? toleranceCents(S, pol.payoutToleranceBps) : 0;
  const minEdge = Math.round(pol.minEdge * SCALE);
  // What the previous (REV1) clause answers for the same inputs: unrounded Demo break-even against the 4-decimal Paper
  // break-even. Mixed precision: it refuses an identical quote whenever Paper's break-even was rounded down. Kept only
  // as evidence, never as a gate.
  const rev1Rule = E !== null ? S * SCALE <= (P - E) * PD : null;
  const checks = { paperReference: PP !== null || E !== null, evPositive: evDemo > 0, edgeAtLeastMinimum: edgeDemo >= minEdge };
  if (tolerant) checks.payoutWithinTolerance = difference <= tolerance;
  // Strict rule (zero tolerance): Demo edge >= Paper edge, both sides in ONE precision. Stake and probability are the
  // same on both sides, so with the Paper payout recorded this is exactly "Demo payout >= Paper payout" in whole cents;
  // without it only Paper's 4-decimal figures exist and the Demo edge is compared in that same 4-decimal precision.
  else checks.demoEdgeAtLeastPaper = PP !== null ? PD >= PP : E !== null && edgeDemo >= E;
  const precision = PP !== null ? 'PAYOUT_CENTS' : 'FOUR_DECIMAL_EDGE';
  const reason = !checks.paperReference ? 'PAPER_REFERENCE_UNAVAILABLE'
    : tolerant && !checks.payoutWithinTolerance ? 'PAYOUT_BELOW_TOLERANCE'
    : !tolerant && !checks.demoEdgeAtLeastPaper ? 'EDGE_BELOW_PAPER'
    : !checks.evPositive ? 'NON_POSITIVE_EXPECTED_VALUE'
    : !checks.edgeAtLeastMinimum ? 'EDGE_BELOW_MINIMUM' : null;
  const d = v => v === null ? null : v / SCALE;
  return Object.freeze({ policyId: pol.policyId, policyVersion: pol.policyVersion, mode: pol.mode, appliedRule: tolerant ? 'PAYOUT_TOLERANCE' : 'STRICT_PAPER_EDGE',
    stakeCents: S, probability: d(P), paperPayoutCents: PP, demoPayoutCents: PD, payoutDifferenceCents: difference,
    payoutToleranceBps: pol.payoutToleranceBps, toleranceCents: tolerance, minEdge: d(minEdge),
    breakEvenPaper: d(bePaper), breakEvenDemo: d(beDemo), edgePaper: d(edgePaper), edgeDemo: d(edgeDemo),
    evPaperCents: d(evPaper), evDemoCents: d(evDemo), comparisonPrecision: precision, rev1RuleApproved: rev1Rule,
    checks: Object.freeze(checks), approved: reason === null, reason });
}
