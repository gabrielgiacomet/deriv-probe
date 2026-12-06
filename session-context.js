import { demoUrl, validAppId, fail } from './protocol.js';

export const SESSION_PATH = '/demo/session-diagnostic';
export function sessionContext(value, accountId, now = Date.now()) {
  const keys = ['purpose','contextId','accountId','account','appId','sessionUrl','requestedAt','respondedAt','validUntil'];
  if (!value || Object.keys(value).length !== keys.length || Object.keys(value).some(k => !keys.includes(k)) ||
      value.purpose !== 'READ_ONLY_BALANCE' || !/^[a-f0-9-]{36}$/i.test(value.contextId ?? '') ||
      !/^DOT[0-9]+$/.test(accountId) || value.accountId !== accountId ||
      value.account?.account_id !== accountId || value.account?.account_type !== 'demo' ||
      value.account?.currency !== 'USD' || value.account?.status !== 'active' ||
      Object.keys(value.account).length !== 4 || !validAppId(value.appId) ||
      !Number.isSafeInteger(value.requestedAt) || !Number.isSafeInteger(value.respondedAt) ||
      !Number.isSafeInteger(value.validUntil) || value.requestedAt > value.respondedAt ||
      value.respondedAt > now || value.validUntil <= now || value.validUntil - value.respondedAt !== 30000) fail('INVALID_READ_ONLY_CONTEXT');
  demoUrl(value.sessionUrl);
  return value;
}