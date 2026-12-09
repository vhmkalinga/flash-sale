import { EventEmitter } from 'node:events';
import { newDb } from 'pg-mem';
import RedisMock from 'ioredis-mock';
import { loadConfig } from '../src/config.js';
import { migrate, seed } from '../src/db.js';
import { createMetrics } from '../src/metrics.js';

EventEmitter.defaultMaxListeners = 100; // every test env adds a few ioredis-mock listeners

export function testConfig(overrides = {}) {
  return loadConfig({
    TOKEN_SECRET: 'test-token-secret-0123456789',
    WEBHOOK_SECRET: 'test-webhook-secret-0123456789',
    SEAT_COUNT: '20',
    HOLD_TTL_MS: '60000',
    ...overrides,
  });
}

// A real-SQL in-memory Postgres (pg-mem) and a Redis mock that runs the real
// Lua scripts, so tests exercise the same queries and scripts as production.
export async function makeEnv(overrides = {}) {
  const config = testConfig(overrides);
  const db = newDb();
  db.public.registerFunction({ name: 'random', returns: 'float', implementation: Math.random, impure: true });
  const { Pool } = db.adapters.createPg();
  const pool = new Pool();
  await migrate(pool, { advisoryLock: false });
  await seed(pool, config);
  const redis = new RedisMock();
  await redis.flushall();
  const metrics = createMetrics({ mode: config.mode, service: 'test' });
  return { config, pool, redis, metrics, db };
}

export const seat = (config, n) => config.eventId * 1_000_000 + n;
