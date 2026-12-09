import http from 'node:http';
import { hostname } from 'node:os';
import Redis from 'ioredis';
import { loadConfig } from './config.js';
import { createPool, migrate, seed } from './db.js';
import { createMetrics } from './metrics.js';
import { ResilientBooking } from './resilient.js';
import { WaitingRoom } from './waitingRoom.js';
import { RedisStreamQueue } from './paymentQueue.js';
import { keys } from './redisStore.js';
import { audit } from './audit.js';

// Background side of the resilient build, plus the scoreboard for both:
//  - applies queued payment events (idempotently)
//  - expires lapsed holds and puts their seats back
//  - rebuilds the Redis browse hint from Postgres
//  - audits both builds for oversold seats and duplicate charges

const config = loadConfig({ ...process.env, MODE: 'resilient' });
const metrics = createMetrics({ mode: 'resilient', service: 'worker' });
const pool = createPool(config, { max: 6 });
const redis = new Redis(config.redisUrl);
const blocking = new Redis(config.redisUrl); // XREADGROUP BLOCK ties up its connection
for (const r of [redis, blocking]) r.on('error', (err) => log('redis error', { err: err.message }));

const waitingRoom = new WaitingRoom({ redis, config, metrics });
const booking = new ResilientBooking({ pool, redis, config, metrics, waitingRoom });
const consumer = `worker-${hostname()}-${process.pid}`;
const queue = new RedisStreamQueue(blocking, { consumer });
// Same consumer identity on the non-blocking connection, for claims and stats.
const control = new RedisStreamQueue(redis, { consumer });
let ready = false;
let stopping = false;

function log(msg, extra = {}) {
  console.log(JSON.stringify({ msg, ...extra }));
}

async function retry(name, fn) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await fn();
    } catch (err) {
      if (attempt >= 30) throw err;
      log(`${name} failed, retrying`, { attempt, err: err.message });
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

async function handleBatch(messages) {
  const done = [];
  // Ten at a time: enough to keep up, few enough to leave the pool room.
  for (let i = 0; i < messages.length; i += 10) {
    await Promise.all(
      messages.slice(i, i + 10).map(async ({ id, event }) => {
        if (!event) {
          log('dropping malformed payment message', { id });
          done.push(id);
          return;
        }
        try {
          await booking.processPaymentEvent(event);
          done.push(id);
        } catch (err) {
          // Not acked: it stays pending and claimStale() retries it later.
          log('payment event failed', { id, err: err.message });
        }
      }),
    );
  }
  await queue.ack(done);
}

async function consumeLoop() {
  await retry('ensure group', () => queue.ensureGroup());
  while (!stopping) {
    try {
      await handleBatch(await queue.read({ count: 100, blockMs: 2000 }));
    } catch (err) {
      log('consume failed', { err: err.message });
      await new Promise((r) => setTimeout(r, 500));
    }
  }
}

function every(ms, name, fn) {
  const t = setInterval(() => fn().catch((err) => log(`${name} failed`, { err: err.message })), ms);
  t.unref();
}

async function refreshGauges() {
  const a = await audit(pool);
  for (const path of ['naive', 'resilient']) {
    metrics.oversold.set({ path }, a[path].oversold);
    metrics.duplicateCharges.set({ path }, a[path].duplicateCharges);
    metrics.seatsSold.set({ path }, a[path].sold);
    metrics.seatsPending.set({ path }, a[path].pending);
  }
  metrics.refundsDue.set(a.refundsDue);
  const e = config.eventId;
  const [seq, admitted, active, avail] = await Promise.all([
    redis.get(keys.seq(e)),
    redis.get(keys.admitted(e)),
    redis.zcount(keys.active(e), Date.now(), '+inf'),
    redis.scard(keys.avail(e)),
  ]);
  metrics.queueDepth.set(Math.max(0, Number(seq ?? 0) - Number(admitted ?? 0)));
  metrics.activeShoppers.set(Number(active));
  metrics.availHint.set(Number(avail));
  metrics.streamPending.set(await control.pendingCount());
}

const server = http.createServer(async (req, res) => {
  if (req.url === '/metrics') {
    res.writeHead(200, { 'content-type': metrics.registry.contentType });
    return res.end(await metrics.registry.metrics());
  }
  if (req.url === '/healthz') {
    res.writeHead(ready ? 200 : 503).end(ready ? 'ok' : 'starting');
    return;
  }
  res.writeHead(404).end();
});
server.listen(Number(process.env.WORKER_PORT ?? 9100));

await retry('migrate', () => migrate(pool));
await retry('seed', () => seed(pool, config));
await retry('reconcile', () => booking.reconcileAvailability());
ready = true;
log('worker ready', { seats: config.seatCount });

every(2000, 'sweeper', () => booking.expireStaleHolds());
every(15_000, 'claim stale', async () => handleBatch(await control.claimStale({ minIdleMs: 30_000 })));
every(30_000, 'reconcile', () => booking.reconcileAvailability());
every(5000, 'audit', refreshGauges);
refreshGauges().catch(() => {});
consumeLoop().catch((err) => {
  // Without a consumer group no payment is ever applied: exit so the
  // container restarts instead of idling as "healthy".
  log('payment consumer stopped', { err: err.message });
  process.exit(1);
});

function shutdown() {
  stopping = true;
  server.close();
  setTimeout(() => {
    Promise.allSettled([pool.end(), redis.quit(), blocking.quit()]).then(() => process.exit(0));
  }, 2500).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
