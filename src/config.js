// All runtime settings come from the environment, validated once at startup so a
// typo fails the boot instead of surfacing mid-sale.

const MODES = new Set(['naive', 'resilient']);

function intFrom(env, key, fallback, { min = 0 } = {}) {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min) throw new Error(`${key} must be an integer >= ${min}, got "${raw}"`);
  return n;
}

function secretFrom(env, key) {
  const v = env[key];
  if (!v || v.length < 16) throw new Error(`${key} must be set to at least 16 characters`);
  return v;
}

export function loadConfig(env = process.env) {
  const mode = env.MODE ?? 'resilient';
  if (!MODES.has(mode)) throw new Error(`MODE must be "naive" or "resilient", got "${mode}"`);
  const resilient = mode === 'resilient';

  return {
    mode,
    port: intFrom(env, 'PORT', 8080),
    databaseUrl: env.DATABASE_URL ?? 'postgres://flash:flash@localhost:5432/flash',
    redisUrl: env.REDIS_URL ?? 'redis://localhost:6379',

    // The naive build does what a first draft usually does: a big pool and no
    // acquire timeout, so under load requests queue for connections forever.
    pgPoolMax: intFrom(env, 'PG_POOL_MAX', resilient ? 20 : 200, { min: 1 }),
    pgAcquireTimeoutMs: intFrom(env, 'PG_ACQUIRE_TIMEOUT_MS', resilient ? 1000 : 0),
    pgStatementTimeoutMs: intFrom(env, 'PG_STATEMENT_TIMEOUT_MS', resilient ? 2000 : 0),

    eventId: intFrom(env, 'EVENT_ID', 1, { min: 1 }),
    seatCount: intFrom(env, 'SEAT_COUNT', 5000, { min: 1 }),
    priceCents: intFrom(env, 'PRICE_CENTS', 4500, { min: 1 }),

    holdTtlMs: intFrom(env, 'HOLD_TTL_MS', 120_000, { min: 1000 }),
    admitPerSecond: intFrom(env, 'ADMIT_PER_SECOND', 250, { min: 1 }),
    maxActiveShoppers: intFrom(env, 'MAX_ACTIVE_SHOPPERS', 1500, { min: 1 }),
    activeSessionTtlMs: intFrom(env, 'ACTIVE_SESSION_TTL_MS', 180_000, { min: 1000 }),
    accessTokenTtlMs: intFrom(env, 'ACCESS_TOKEN_TTL_MS', 600_000, { min: 1000 }),
    admitTickMs: intFrom(env, 'ADMIT_TICK_MS', 500, { min: 50 }),

    maxInflight: intFrom(env, 'MAX_INFLIGHT', 400, { min: 1 }),
    lagShedMs: intFrom(env, 'LAG_SHED_MS', 120, { min: 1 }),

    tokenSecret: secretFrom(env, 'TOKEN_SECRET'),
    webhookSecret: secretFrom(env, 'WEBHOOK_SECRET'),
  };
}
