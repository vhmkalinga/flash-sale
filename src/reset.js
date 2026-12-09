// Puts a build's sale back to "doors about to open": no bookings, no
// payments, an empty waiting room, every seat available.
//
//   docker compose run --rm worker node src/reset.js [naive|resilient|all]
//
// The two builds keep separate tables, so resetting one leaves the other's
// results (and its oversold count on the dashboard) in place.

import { pathToFileURL } from 'node:url';
import Redis from 'ioredis';
import { loadConfig } from './config.js';
import { createPool, seed } from './db.js';
import { ResilientBooking } from './resilient.js';
import { keys } from './redisStore.js';

const TABLES = { naive: ['naive_bookings', 'naive_payments'], resilient: ['bookings', 'payment_events'] };

export async function resetSale({ pool, redis, config }, scope = 'all') {
  if (!['naive', 'resilient', 'all'].includes(scope)) throw new Error(`scope must be naive, resilient or all, got "${scope}"`);
  await seed(pool, config);
  const tables = scope === 'all' ? [...TABLES.naive, ...TABLES.resilient] : TABLES[scope];
  for (const table of tables) await pool.query(`TRUNCATE ${table}`);
  if (scope === 'naive') return { free: config.seatCount };

  for (const pattern of [`fs:{${config.eventId}}:*`, 'fs:idem:*']) {
    let cursor = '0';
    do {
      const [next, found] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 1000);
      if (found.length) await redis.del(...found);
      cursor = next;
    } while (cursor !== '0');
  }
  await redis.del(keys.paymentStream); // the worker recreates its consumer group

  const booking = new ResilientBooking({ pool, redis, config });
  return booking.reconcileAvailability();
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const scope = process.argv[2] ?? 'all';
  const config = loadConfig({ ...process.env, MODE: 'resilient' });
  const pool = createPool(config, { max: 2 });
  const redis = new Redis(config.redisUrl);
  const r = await resetSale({ pool, redis, config }, scope);
  console.log(JSON.stringify({ msg: 'sale reset', scope, seats_available: r.free }));
  await pool.end();
  await redis.quit();
}
