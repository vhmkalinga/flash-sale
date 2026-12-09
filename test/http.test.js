import { test } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { makeEnv, seat } from './helpers.js';
import { createApp } from '../src/app.js';
import { ResilientBooking } from '../src/resilient.js';
import { NaiveBooking } from '../src/naive.js';
import { WaitingRoom } from '../src/waitingRoom.js';
import { LoadShedder } from '../src/shedder.js';
import { MemoryQueue } from '../src/paymentQueue.js';
import { keys } from '../src/redisStore.js';
import { sign, webhookSignature } from '../src/tokens.js';

async function start(overrides = {}, { maxInflight = 100 } = {}) {
  const env = await makeEnv(overrides);
  const waitingRoom = new WaitingRoom(env);
  const queue = new MemoryQueue();
  const service =
    env.config.mode === 'resilient'
      ? new ResilientBooking({ ...env, waitingRoom })
      : new NaiveBooking(env);
  if (service.reconcileAvailability) await service.reconcileAvailability();
  const shedder = env.config.mode === 'resilient' ? new LoadShedder({ maxInflight, lagShedMs: 100, lagSource: () => 0 }) : undefined;
  const server = http.createServer(createApp({ ...env, service, waitingRoom, queue, shedder }));
  await new Promise((r) => server.listen(0, r));
  const base = `http://127.0.0.1:${server.address().port}`;
  const call = async (method, path, { headers = {}, body } = {}) => {
    const res = await fetch(base + path, {
      method,
      headers: { 'content-type': 'application/json', ...headers },
      body: body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body),
    });
    return { status: res.status, headers: res.headers, body: await res.json().catch(() => null) };
  };
  return { ...env, service, waitingRoom, queue, server, call, close: () => server.close() };
}

const webhook = (app, evt, secret = app.config.webhookSecret) => {
  const raw = JSON.stringify(evt);
  return app.call('POST', '/api/webhooks/payments', { headers: { 'x-signature': webhookSignature(secret, raw) }, body: raw });
};

test('resilient journey: queue -> admitted -> hold -> webhook -> confirmed', async (t) => {
  const app = await start({ ADMIT_PER_SECOND: '2', ADMIT_TICK_MS: '500' });
  t.after(app.close);

  const joins = [];
  for (const u of ['ann', 'bob', 'cat']) {
    joins.push((await app.call('POST', '/api/events/1/queue', { headers: { 'x-user-id': u } })).body);
  }
  assert.deepEqual(joins.map((j) => j.position), [1, 2, 3]);
  assert.ok(joins.every((j) => j.poll_after_ms >= 800));

  const statusOf = (j) => app.call('GET', '/api/events/1/queue/status', { headers: { 'x-queue-ticket': j.ticket } });
  assert.equal((await statusOf(joins[0])).body.state, 'waiting');

  const tick = await app.waitingRoom.tick();
  assert.equal(tick.admitted, 1, '2/s with 500ms ticks admits one per tick');
  assert.equal(await app.waitingRoom.tick(), null, 'only one admitter per tick');

  const ann = (await statusOf(joins[0])).body;
  assert.equal(ann.state, 'admitted');
  const bob = (await statusOf(joins[1])).body;
  assert.deepEqual([bob.state, bob.position], ['waiting', 1]);

  const s = seat(app.config, 1);
  const noPass = await app.call('POST', '/api/events/1/holds', { body: { seat_id: s } });
  assert.equal(noPass.status, 401, 'cannot skip the line');

  const auth = { authorization: `Bearer ${ann.access_token}`, 'idempotency-key': 'ann-attempt-0001' };
  const hold = await app.call('POST', '/api/events/1/holds', { headers: auth, body: { seat_id: s } });
  assert.equal(hold.status, 201);
  const retry = await app.call('POST', '/api/events/1/holds', { headers: auth, body: { seat_id: s } });
  assert.equal(retry.status, 201, 'a retried request replays the original answer');
  assert.equal(retry.body.booking_id, hold.body.booking_id);
  assert.equal(retry.headers.get('idempotent-replayed'), 'true');
  const reused = await app.call('POST', '/api/events/1/holds', { headers: auth, body: { seat_id: seat(app.config, 2) } });
  assert.equal(reused.status, 422, 'same key, different request');

  const evt = { id: 'evt_ann_1', booking_id: hold.body.booking_id, outcome: 'succeeded', amount_cents: hold.body.price_cents };
  assert.equal((await webhook(app, evt, 'not-the-real-secret-123')).status, 401);
  assert.equal((await webhook(app, evt)).status, 202);
  assert.equal((await webhook(app, evt)).status, 202, 'provider redelivery is accepted');
  const queued = app.queue.drain();
  assert.equal(queued.length, 2);
  for (const e of queued) await app.service.processPaymentEvent(e);

  const booking = await app.call('GET', `/api/bookings/${hold.body.booking_id}`, { headers: { authorization: auth.authorization } });
  assert.equal(booking.body.status, 'confirmed');
  const charges = await app.pool.query('SELECT count(*)::int AS n FROM payment_events');
  assert.equal(charges.rows[0].n, 1);

  const forged = sign('someone-elses-secret-0123', { t: 'access', e: 1, u: 'zed', exp: Date.now() + 60_000 });
  const f = await app.call('POST', '/api/events/1/holds', { headers: { authorization: `Bearer ${forged}` }, body: { seat_id: s } });
  assert.equal(f.status, 401);
});

test('waiting room caps shoppers inside and reports sold out', async (t) => {
  const app = await start({ ADMIT_PER_SECOND: '100', ADMIT_TICK_MS: '500', MAX_ACTIVE_SHOPPERS: '2', SEAT_COUNT: '3' });
  t.after(app.close);
  const tickets = [];
  for (let i = 0; i < 4; i++) tickets.push((await app.waitingRoom.join(`u${i}`)).ticket);
  assert.equal((await app.waitingRoom.tick()).admitted, 2, 'room for two shoppers only');
  for (const tk of tickets.slice(0, 2)) assert.equal((await app.waitingRoom.status(tk)).state, 'admitted');
  await app.redis.del(keys.admitLock(1));
  assert.equal((await app.waitingRoom.tick()).admitted, 0, 'full until someone leaves');
  await app.waitingRoom.leave('u0');
  await app.redis.del(keys.admitLock(1));
  assert.equal((await app.waitingRoom.tick()).admitted, 1);

  assert.equal((await app.waitingRoom.status('forged.ticket')).state, 'invalid');
  await app.redis.del(keys.avail(1));
  assert.equal((await app.waitingRoom.join('late')).state, 'sold_out');
  assert.equal((await app.waitingRoom.status(tickets[3])).state, 'sold_out');
});

test('under overload, browsing is shed with Retry-After but webhooks still get through', async (t) => {
  const app = await start({}, { maxInflight: 1 });
  t.after(app.close);
  const browse = await app.call('GET', '/api/events/1/availability');
  assert.equal(browse.status, 503);
  assert.ok(Number(browse.headers.get('retry-after')) >= 1);
  const evt = { id: 'evt_1', booking_id: '00000000-0000-4000-8000-000000000000', outcome: 'failed', amount_cents: 0 };
  assert.equal((await webhook(app, evt)).status, 202);
  const metrics = await (await fetch(`http://127.0.0.1:${app.server.address().port}/metrics`)).text();
  assert.match(metrics, /flashsale_requests_shed_total\{priority="normal",mode="resilient",service="test"\} 1/);
});

test('resilient build answers 503, not 500, when Postgres fails', async (t) => {
  const app = await start();
  t.after(app.close);
  const room = await app.waitingRoom.join('u');
  await app.waitingRoom.tick();
  const { access_token: token } = await app.waitingRoom.status(room.ticket);
  app.pool.query = async () => {
    throw new Error('connection refused');
  };
  app.pool.connect = app.pool.query;
  const r = await app.call('POST', '/api/events/1/holds', { headers: { authorization: `Bearer ${token}` }, body: { seat_id: seat(app.config, 1) } });
  assert.equal(r.status, 503);
  assert.equal(r.headers.get('retry-after'), '2');
  assert.equal(Number(await app.redis.sismember(keys.avail(1), seat(app.config, 1))), 1, 'lock released, seat still on sale');
});

test('input validation', async (t) => {
  const app = await start({ MODE: 'naive' });
  t.after(app.close);
  assert.equal((await app.call('POST', '/api/events/1/holds', { body: { seat_id: 1 } })).status, 400, 'naive still needs x-user-id');
  const h = { 'x-user-id': 'u1' };
  assert.equal((await app.call('POST', '/api/events/1/holds', { headers: h, body: '{oops' })).status, 400);
  assert.equal((await app.call('POST', '/api/events/1/holds', { headers: h, body: { seat_id: '7' } })).status, 400);
  assert.equal((await app.call('POST', '/api/events/1/holds', { headers: h, body: 'x'.repeat(20_000) })).status, 413);
  assert.equal((await app.call('GET', '/api/events/1/holds')).status, 405);
  assert.equal((await app.call('POST', '/api/events/1/queue', { headers: h })).status, 404, 'no waiting room in naive');
  assert.equal((await app.call('GET', '/nope')).status, 404);
  assert.equal((await app.call('GET', '/healthz')).status, 200);
  assert.equal((await app.call('GET', '/readyz')).status, 200);
  const hold = await app.call('POST', '/api/events/1/holds', { headers: h, body: { seat_id: seat(app.config, 1) } });
  assert.equal(hold.status, 201);
  const evt = { id: 'evt_1', booking_id: hold.body.booking_id, outcome: 'succeeded', amount_cents: 4500 };
  assert.equal((await webhook(app, evt)).status, 200, 'naive applies webhooks inline');
});
