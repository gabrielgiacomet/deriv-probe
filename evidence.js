import { cents, fail, validAppId } from './protocol.js';

export function officialId(value) {
  if (typeof value === 'number' && (!Number.isSafeInteger(value) || value <= 0)) fail('INVALID_OFFICIAL_ID');
  if (!['string','number'].includes(typeof value) || !/^[1-9][0-9]{0,18}$/.test(String(value))) fail('INVALID_OFFICIAL_ID');
  return String(value);
}
export function marketPrice(value) {
  const s = typeof value === 'number' && Number.isFinite(value) ? String(value) : value;
  if (typeof s !== 'string' || !/^(?:0|[1-9][0-9]{0,15})(?:\.[0-9]{1,18})?$/.test(s)) fail('INVALID_MARKET_PRICE');
  return s; // Never rounded to USD cents.
}
export function identityEvidence(balance, binding, p, now) {
  const a = binding?.account;
  if (!a || a.account_id !== p.accountId || a.account_type !== 'demo' || a.currency !== 'USD' || a.status !== 'active' ||
      binding.intentId !== p.intentId || binding.sessionId !== p.sessionId || binding.otpAccountId !== p.accountId ||
      binding.channel !== '/trading/v1/options/ws/demo' || !Number.isSafeInteger(binding.otpRequestedAt) ||
      !Number.isSafeInteger(binding.otpRespondedAt) || binding.otpRequestedAt > binding.otpRespondedAt ||
      binding.otpRespondedAt > now || !Number.isSafeInteger(binding.validUntil) || binding.validUntil <= now || balance?.loginid !== p.accountId || balance?.currency !== 'USD' ||
      (balance.is_virtual !== undefined && balance.is_virtual !== 1)) fail('DEMO_IDENTITY_NOT_PROVEN');
  return { accountId:p.accountId,sessionId:p.sessionId,currency:'USD',environment:'DERIV_DEMO',
    balanceBeforeCents:cents(balance.balance),otpRequestedAt:binding.otpRequestedAt,otpRespondedAt:binding.otpRespondedAt };
}
export function ackEvidence(message, p, proposalId) {
  const b = message.buy;
  if (!b) fail('INVALID_BUY_EVIDENCE');
  const evidence = { proposalId, contractId:officialId(b.contract_id), evidenceErrors:[] };
  const fields = { transaction_id:['buyTransactionId',officialId],buy_price:['buyPriceCents',cents],
    balance_after:['balanceAfterBuyCents',cents],payout:['demoPayoutCents',cents],
    purchase_time:['purchaseTime',epoch],start_time:['startTime',epoch],expiry_time:['expiration',epoch],
    shortcode:['shortcode',v=>{if(typeof v!=='string'||!v||v.length>512)fail('INVALID_SHORTCODE');return v;}] };
  for (const [field,[key,parse]] of Object.entries(fields)) {
    if (b[field] === undefined) continue;
    try { evidence[key] = parse(b[field]); } catch { evidence.evidenceErrors.push(field); }
  }
  if (evidence.buyPriceCents !== undefined && evidence.buyPriceCents !== p.stakeCents) evidence.evidenceErrors.push('STAKE_MISMATCH');
  return evidence; // Official IDs survive absent or invalid complementary fields.
}
export function epoch(v) { if(!Number.isSafeInteger(v)||v<=0)fail('INVALID_EPOCH');return v; }
export function contractEvidence(c, bought, p) {
  if (!c || officialId(c.contract_id) !== bought.contractId || !p || cents(c.buy_price) !== p.stakeCents) fail('INVALID_CONTRACT_EVIDENCE');
  const e = { ...bought };
  if (c.transaction_ids?.buy !== undefined) e.buyTransactionId = officialId(c.transaction_ids.buy);
  if (bought.buyTransactionId && e.buyTransactionId !== bought.buyTransactionId) fail('INVALID_CONTRACT_EVIDENCE');
  e.buyPriceCents = cents(c.buy_price);
  if (c.date_start !== undefined) {
    const start = epoch(c.date_start);
    if (bought.startTime !== undefined && start !== bought.startTime) fail('CONTRACT_TIME_PARITY_MISMATCH');
    e.startTime = start;
  }
  if (c.date_expiry !== undefined) {
    const exp = epoch(c.date_expiry);
    if (bought.expiration !== undefined && exp !== bought.expiration) fail('CONTRACT_TIME_PARITY_MISMATCH');
    e.expiration = exp;
  }
  if (!e.startTime || !e.expiration || e.expiration - e.startTime !== p.durationMinutes * 60) fail('CONTRACT_DURATION_NOT_VERIFIED');
  if (p && (c.currency !== 'USD' || c.underlying_symbol !== 'frx'+p.pair.replace('/','') || c.contract_type !== p.direction)) fail('CONTRACT_GEOMETRY_MISMATCH');
  if (c.entry_spot !== undefined && c.entry_spot !== null) e.demoEntryPrice = marketPrice(c.entry_spot);
  if (c.barrier !== undefined && c.barrier !== null) e.demoBarrier = marketPrice(c.barrier);
  if (c.payout !== undefined && c.payout !== null) {
    const payout = cents(c.payout);
    if (bought.demoPayoutCents !== undefined && payout !== bought.demoPayoutCents) fail('CONTRACT_PAYOUT_PARITY_MISMATCH');
    e.demoPayoutCents = payout;
  }
  if (c.exit_spot !== undefined && c.exit_spot !== null) e.officialExitSpot = marketPrice(c.exit_spot);
  return e;
}

export const STATEMENT_LIMIT = 25, STATEMENT_MAX_PAGES = 8;
// Offset pagination, newest first. While it is being read new rows can enter at the top, which pushes older rows down:
// the next page then starts by repeating the LAST rows of what was already read. That, and only that, is a legitimate
// page overlap (same transaction id, same content, same order, at the start of the page). Anything else that repeats a
// transaction id is financial duplicity and is never deduplicated away:
//   - the same id twice inside one page,
//   - a repeated id after a new row of the page, or repeating a row that is not at the tail of what was read,
//   - the same id with a different content (STATEMENT_CHANGED_DURING_PAGINATION).
export async function readStatement(socket, from, to) {
  if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to) || from >= to || to-from>7200) fail('INVALID_STATEMENT_WINDOW');
  const rows = [], seen = new Map(); let overlapRows = 0;
  for (let page=0;page<STATEMENT_MAX_PAGES;page++) {
    const m = await socket.rpc({statement:1,limit:STATEMENT_LIMIT,offset:page*STATEMENT_LIMIT,description:1,date_from:from,date_to:to},'statement');
    const tx=m.statement?.transactions;
    if(!Array.isArray(tx)||tx.length>STATEMENT_LIMIT)fail('STATEMENT_UNAVAILABLE');
    const ids=tx.map(t=>officialId(t.transaction_id));
    if(new Set(ids).size!==ids.length)fail('STATEMENT_DUPLICATE_TRANSACTION');
    let overlap=0; while(overlap<ids.length&&seen.has(ids[overlap]))overlap++;
    for(let k=0;k<ids.length;k++) {
      const encoded=JSON.stringify(tx[k]);
      if(k<overlap) {
        if(seen.get(ids[k])!==encoded)fail('STATEMENT_CHANGED_DURING_PAGINATION');
        if(officialId(rows[rows.length-overlap+k].transaction_id)!==ids[k])fail('STATEMENT_DUPLICATE_TRANSACTION');
      } else if(seen.has(ids[k])) fail(seen.get(ids[k])!==encoded?'STATEMENT_CHANGED_DURING_PAGINATION':'STATEMENT_DUPLICATE_TRANSACTION');
    }
    for(let k=overlap;k<ids.length;k++){seen.set(ids[k],JSON.stringify(tx[k]));rows.push(tx[k]);}
    overlapRows+=overlap;
    if(tx.length<STATEMENT_LIMIT)return {statement:{transactions:rows},complete:true,pages:page+1,overlapRows};
  }
  fail('STATEMENT_PAGE_LIMIT_REQUIRES_HUMAN_REVIEW'); // Partial scans never establish uniqueness.
}
export async function recoverEvidence(socket, s, p) {
  const before=s.preBuy;
  if(!before || !validAppId(before.appId) || !before.proposalId || !Number.isSafeInteger(before.buyRequestedAt) ||
      before.pair!==p.pair || before.direction!==p.direction || before.stakeCents!==p.stakeCents || before.configHash!==p.configHash)fail('RECOVERY_FINGERPRINT_MISSING');
  const at=Math.floor(before.buyRequestedAt/1000);
  const statement=await readStatement(socket,at-30,at+1800);
  const matches=statement.statement.transactions.filter(t=>{
    try { return t.action_type==='buy' && String(t.app_id)===String(before.appId) && (!before.shortcode || t.shortcode===before.shortcode) &&
      cents(t.amount)===-p.stakeCents && Number.isSafeInteger(t.transaction_time) && t.transaction_time>=at-2 && t.transaction_time<=at+30 &&
      (!s.evidence?.contractId || String(t.contract_id)===s.evidence.contractId) &&
      (!s.evidence?.buyTransactionId || String(t.transaction_id)===s.evidence.buyTransactionId); } catch { return false; }
  });
  if(matches.length>8)fail('EXECUTION_STATUS_UNKNOWN');
  const verified=[];
  for(const t of matches) {
    const e={proposalId:before.proposalId,contractId:officialId(t.contract_id),buyTransactionId:officialId(t.transaction_id),
      buyPriceCents:p.stakeCents,purchaseTime:t.transaction_time};
    if(typeof t.shortcode==='string')e.shortcode=t.shortcode;
    const m=await socket.rpc({proposal_open_contract:1,contract_id:Number(e.contractId)},'proposal_open_contract');
    try {
      const evidence=contractEvidence(m.proposal_open_contract,e,p);
      if(evidence.startTime<at-2 || evidence.startTime>at+30 || evidence.demoPayoutCents!==before.quotePayoutCents)continue;
      verified.push(evidence);
    } catch { /* An incompatible official contract is not this intent. */ }
  }
  if(verified.length!==1)fail('EXECUTION_STATUS_UNKNOWN');
  return verified[0]; // Complete scan + app/time/stake + official geometry/economics, never value alone.
}