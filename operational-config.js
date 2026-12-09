import { createHash } from 'node:crypto';

// Canonical operational configuration of one apartment, read by the database from the
// Paper account itself (stake, concurrency, window). Pure: no I/O, no defaults that buy.
export const CONFIG_FIELDS = Object.freeze(['configId','configVersion','marketId','environment','intelligenceVersion',
  'stakeCents','durationMinutes','maxConcurrent','maxExposureCents','window','REAL_EXECUTION']);
// Window, duration, stake and concurrency are NOT chosen here: the database derives them from the Paper
// ledger's own rules (bi15_paper_accounts + bi15_paper_enter + bi15_paper_trades CHECK) and signs them.
// Window format (canonical, generic): '<IANA zone>|<ISO weekdays>|HH:MM|HH:MM', e.g. 'America/Sao_Paulo|1,2,3,4,5|04:00|17:00'.
export const WINDOW_RE = /^([A-Za-z_]+\/[A-Za-z_]+)\|([1-7](?:,[1-7]){0,6})\|([01]\d|2[0-3]):([0-5]\d)\|([01]\d|2[0-4]):([0-5]\d)$/;
// Technical limits (documented in INSTALAR-NA-RAILWAY.md), never operational choices:
// MIN_STAKE_CENTS = Deriv minimum stake (US$0.35); MAX_STAKE_CENTS = infrastructure sanity bound per contract;
// INFRASTRUCTURE_SLOT_LIMIT = simultaneous Deriv sockets one Railway process keeps safely. A canonical config
// above any of them is REJECTED LOUDLY (CONFIG_EXCEEDS_INFRASTRUCTURE_LIMIT), the database records the event and
// nothing is sent, so Paper and Demo can never diverge silently.
export const MIN_STAKE_CENTS = 35, MAX_STAKE_CENTS = 100000, INFRASTRUCTURE_SLOT_LIMIT = 50;
const bad = c => { throw new Error(c); };

export function stableConfig(c) { return JSON.stringify(CONFIG_FIELDS.map(k => [k, c[k]])); }
export function configHash(c) { return createHash('sha256').update(stableConfig(c)).digest('hex'); }

export function validateConfig(c) {
  if (!c || typeof c !== 'object' || Array.isArray(c)) bad('CONFIG_INVALID');
  const keys = Object.keys(c).filter(k => k !== 'configHash');
  if (keys.length !== CONFIG_FIELDS.length || keys.some(k => !CONFIG_FIELDS.includes(k))) bad('CONFIG_INVALID');
  if (typeof c.configId !== 'string' || !/^[A-Z0-9_]{3,80}$/.test(c.configId) ||
      !Number.isSafeInteger(c.configVersion) || c.configVersion < 1 ||
      typeof c.marketId !== 'string' || !/^[A-Z0-9_]{2,32}$/.test(c.marketId) ||
      c.environment !== 'DERIV_DEMO' || c.REAL_EXECUTION !== false ||
      typeof c.intelligenceVersion !== 'string' || !c.intelligenceVersion || c.intelligenceVersion.length > 120 ||
      !Number.isSafeInteger(c.stakeCents) || c.stakeCents < MIN_STAKE_CENTS ||
      !Number.isSafeInteger(c.durationMinutes) || c.durationMinutes < 1 || c.durationMinutes > 1440 ||
      !Number.isSafeInteger(c.maxConcurrent) || c.maxConcurrent < 1 ||
      c.maxExposureCents !== c.stakeCents * c.maxConcurrent || !parseWindow(c.window)) bad('CONFIG_INVALID');
  if (c.maxConcurrent > INFRASTRUCTURE_SLOT_LIMIT || c.stakeCents > MAX_STAKE_CENTS) bad('CONFIG_EXCEEDS_INFRASTRUCTURE_LIMIT');
  if (typeof c.configHash !== 'string' || c.configHash !== configHash(c)) bad('CONFIG_HASH_MISMATCH');
  return Object.freeze({ ...c });
}

export function parseWindow(w) {
  const m = typeof w === 'string' ? WINDOW_RE.exec(w) : null; if (!m) return null;
  try { new Intl.DateTimeFormat('en-US', { timeZone: m[1] }); } catch { return null; }
  const from = +m[3] * 60 + +m[4], to = +m[5] * 60 + +m[6]; if (to <= from || to > 1440) return null;
  return Object.freeze({ zone: m[1], days: m[2].split(',').map(Number), from, to });
}
const DOW = { Mon: 1, Tue: 2, Wed: 3, Thu: 4, Fri: 5, Sat: 6, Sun: 7 };
export function configWindowOpen(c, now) {
  const w = parseWindow(c?.window); if (!w || !Number.isFinite(now)) return false;
  const parts = Object.fromEntries(new Intl.DateTimeFormat('en-US', { timeZone: w.zone, weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' })
    .formatToParts(new Date(now)).map(x => [x.type, x.value]));
  const minute = +parts.hour * 60 + +parts.minute;
  return w.days.includes(DOW[parts.weekday]) && minute >= w.from && minute < w.to;
}

// Admission against live slots: exposure counts every unresolved contract, unknown ones included.
export function admit(c, open) {
  const n = open.length, exposure = open.reduce((s, x) => s + x.stakeCents, 0);
  if (open.some(x => x.status === 'EXECUTION_STATUS_UNKNOWN')) return 'UNKNOWN_CONTRACT_PENDING_RECONCILIATION';
  if (n >= c.maxConcurrent) return 'MAX_CONCURRENT';
  if (exposure + c.stakeCents > c.maxExposureCents) return 'MAX_EXPOSURE';
  return null;
}
