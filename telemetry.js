import { fail } from './protocol.js';
export const EVIDENCE_FIELDS = Object.freeze(['proposalId','contractId','buyTransactionId','buyPriceCents','purchaseTime','startTime',
  'expiration','demoPayoutCents','shortcode','balanceAfterBuyCents','evidenceErrors','accountId','sessionId','currency','environment',
  'balanceBeforeCents','otpRequestedAt','otpRespondedAt','appId','pair','direction','stakeCents','quoteAskCents','quotePayoutCents',
  'signalTimestamp','websocketConnectedAt','proposalRequestedAt','proposalReceivedAt','buyRequestedAt','buyAcknowledgedAt',
  'demoEntryPrice','demoBarrier','officialExitSpot','settlementTransactionId','sellPriceCents','pnlCents','settledAt',
  'statementBuyCents','statementSellCents','statementBuyId','statementSellId','externalActivity','paperTradeId','decisionId',
  'paperEntryPrice','paperBarrier','paperExpiration','paperPayoutCents','paperEntryPriceSource','paperQuotedAskCents',
  'paperStakeCents','paperReturnOnStake','paperProbability','paperEconomicEdge','balanceAfterSettlementCents','officialResult','latencies',
  'durationSeconds','configHash','configVersion','intelligenceVersion']);
export function safeEvidence(value) {
  if(!value || typeof value!=='object' || Array.isArray(value) || Object.keys(value).some(k=>!EVIDENCE_FIELDS.includes(k)) ||
      JSON.stringify(value).length>7000)fail('INVALID_TELEMETRY');
  if(value.configHash!==undefined && (typeof value.configHash!=='string'||!/^[a-f0-9]{64}$/.test(value.configHash)))fail('INVALID_TELEMETRY');
  if(value.configVersion!==undefined && (!Number.isSafeInteger(value.configVersion)||value.configVersion<1))fail('INVALID_TELEMETRY');
  if(value.durationSeconds!==undefined && (!Number.isSafeInteger(value.durationSeconds)||value.durationSeconds<60||value.durationSeconds>86400))fail('INVALID_TELEMETRY');
  // Every nested value has a narrow shape; no arbitrary provider body, token, URL or error message.
  if(value.externalActivity && (!Array.isArray(value.externalActivity)||value.externalActivity.some(t=>
    Object.keys(t).some(k=>!['transactionId','actionType','amountCents'].includes(k)) ||
    !/^[0-9]+$/.test(t.transactionId) || !['buy','sell','deposit','withdrawal','adjustment'].includes(t.actionType) || !Number.isSafeInteger(t.amountCents))))fail('INVALID_TELEMETRY');
  if(value.latencies && (typeof value.latencies!=='object'||Array.isArray(value.latencies)||Object.entries(value.latencies).some(([key,v])=>
    !['otp','proposal','buy','signalToBuy'].includes(key)||(v!==null&&(!Number.isSafeInteger(v)||v<0)))))fail('INVALID_TELEMETRY');
  if(value.evidenceErrors && (!Array.isArray(value.evidenceErrors)||value.evidenceErrors.some(x=>
    !['transaction_id','buy_price','balance_after','payout','purchase_time','start_time','expiry_time','shortcode','STAKE_MISMATCH'].includes(x))))fail('INVALID_TELEMETRY');
  for(const [key,v] of Object.entries(value)) {
    if(v!==null && typeof v==='object' && !['externalActivity','evidenceErrors','latencies'].includes(key))fail('INVALID_TELEMETRY');
    if(typeof v==='string' && (/https?:|wss?:|Bearer\s/i.test(v)||v.length>512))fail('INVALID_TELEMETRY');
    if(v!==null && (key.endsWith('Cents') || key.endsWith('At') || ['signalTimestamp','startTime','purchaseTime','expiration','settledAt'].includes(key)) && !Number.isSafeInteger(v))fail('INVALID_TELEMETRY');
  }
  return value;
}
export function latencyMetrics(e) {
  const stages={otp:['otpRequestedAt','otpRespondedAt'],proposal:['proposalRequestedAt','proposalReceivedAt'],
    buy:['buyRequestedAt','buyAcknowledgedAt'],signalToBuy:['signalTimestamp','buyAcknowledgedAt']};
  return Object.fromEntries(Object.entries(stages).map(([key,[a,b]])=>[key,
    Number.isSafeInteger(e[a])&&Number.isSafeInteger(e[b])&&e[b]>=e[a]?e[b]-e[a]:null]));
}