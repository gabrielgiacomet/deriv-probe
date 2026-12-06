import { authenticate, cents, fail } from './protocol.js';
import { sessionContext, SESSION_PATH } from './session-context.js';

export class ReadOnlySession {
  constructor({ secret, accountId, broker, socketFactory, now = Date.now }) {
    this.secret = secret; this.accountId = accountId; this.broker = broker;
    this.socketFactory = socketFactory; this.now = now;
  }
  async handle({ headers, raw }) {
    const nonce = authenticate(headers, 'POST', SESSION_PATH, raw, this.secret, this.now());
    if (raw.length > 8192) fail('REQUEST_TOO_LARGE');
    const c = sessionContext(JSON.parse(raw), this.accountId, this.now());
    // The DB owns replay/rate/concurrency; a restart does not forget admission.
    const admitted = await this.broker.call('session_diagnostic_admit', { nonce,
      timestamp: Number(headers['x-d1-timestamp']), path: SESSION_PATH, contextId: c.contextId });
    if (admitted?.accepted !== true || admitted?.contextId !== c.contextId) fail('DIAGNOSTIC_ADMISSION_DENIED');
    const socket = this.socketFactory();
    const timer = setTimeout(() => socket.close(), Math.min(15000, c.validUntil - this.now()));
    try {
      await socket.connect(c.sessionUrl);
      // There is no externally supplied message/command or buy/sell path here.
      const response = await socket.rpc({ balance: 1 }, 'balance');
      const b = response?.balance;
      if (response?.msg_type !== 'balance' || !b || b.loginid !== this.accountId || b.currency !== 'USD' ||
          (b.is_virtual !== undefined && b.is_virtual !== 1) || this.now() >= c.validUntil) fail('DEMO_SESSION_IDENTITY_NOT_RETURNED');
      return { status: 'DEMO_RAILWAY_READ_ONLY_VERIFIED', contextId: c.contextId,
        accountId: this.accountId, currency: 'USD', balanceCents: cents(b.balance),
        BUY_ENABLED: false, DEMO_EXECUTION: false, REAL_EXECUTION: false, operationalEffect: 'ZERO' };
    } finally {
      clearTimeout(timer); socket.close();
      await this.broker.call('session_diagnostic_release', { contextId: c.contextId }).catch(() => {});
    }
  }
}