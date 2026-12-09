import { test } from 'node:test';
import assert from 'node:assert/strict';
import { makeEnv, seat } from './helpers.js';
import { ResilientBooking } from '../src/resilient.js';
import { NaiveBooking } from '../src/naive.js';
import { WaitingRoom } from '../src/waitingRoom.js';
import { audit } from '../src/audit.js';
import { keys } from '../src/redisStore.js';

async function resilient(overrides) {
  const env = await makeEnv(overrides);
  const waitingRoom = new WaitingRoom(env);
  const booking = new ResilientBooking({ ...env, waitingRoom });
  await booking.reconcileAvailability();
  return { ...env, booking, waitingRoom };
}

const paid = (b, id = `evt_${b.booking_id}`) => ({ id, booking_id: b.booking_id, outcome: 'succeeded', amount_cents: b.price_cents });
const status = async (pool, id) => (await pool.query('SELECT status FROM bookings WHERE id = $1', [id])).rows[0].status;
const inHint = async (env, s) => Number(await env.redis.sismember(keys.avail(env.config.eventId), s)) === 1;

test('50 shoppers racing for one seat: exactly one wins', async () => {
  const env = await resilient();
  const s = seat(env.config, 7);
  const results = await Promise.all(
    Array.from({ length: 50 }, (_, i) => env.booking.hold({ userId: `u${i}`, seatId: s })),
  );
  assert.equal(results.filter((r) => r.status === 201).length, 1);
  assert.equal(results.filter((r) => r.status === 409).length, 49);
  assert.equal(await inHint(env, s), false, 'held seat leaves the browse hint');
});

test('the naive build double-books the same race', async () => {
  const env = await makeEnv();
  const naive = new NaiveBooking(env);
  const s = seat(env.config, 7);
  const results = await Promise.all(Array.from({ length: 10 }, (_, i) => naive.hold({ userId: `u${i}`, seatId: s })));
  const winners = results.filter((r) => r.status === 201);
  assert.ok(winners.length > 1, `expected a double-booking, got ${winners.length} winner(s)`);
  for (const w of winners) {
    const evt = { id: `evt_${w.body.booking_id}`, booking_id: w.body.booking_id, outcome: 'succeeded', amount_cents: 4500 };
    await naive.applyPayment(evt);
    await naive.applyPayment(evt); // provider redelivers
  }
  const a = await audit(env.pool);
  assert.equal(a.naive.oversold, 1);
  assert.equal(a.naive.duplicateCharges, winners.length);
});

test('one live hold per shopper', async () => {
  const env = await resilient();
  assert.equal((await env.booking.hold({ userId: 'u', seatId: seat(env.config, 1) })).status, 201);
  const second = await env.booking.hold({ userId: 'u', seatId: seat(env.config, 2) });
  assert.deepEqual([second.status, second.body.error], [409, 'user_has_hold']);
  assert.equal(await inHint(env, seat(env.config, 2)), true, 'refused seat stays available');
});

test('unknown seats are 404 and leave no lock behind', async () => {
  const env = await resilient();
  assert.equal((await env.booking.hold({ userId: 'u', seatId: seat(env.config, 999) })).status, 404);
  assert.equal((await env.booking.hold({ userId: 'u', seatId: 42 })).status, 404);
  assert.equal((await env.booking.hold({ userId: 'u', seatId: seat(env.config, 1) })).status, 201);
});

test('a redelivered payment webhook is applied once', async () => {
  const env = await resilient();
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: seat(env.config, 3) });
  assert.equal((await env.booking.processPaymentEvent(paid(b))).result, 'confirmed');
  assert.equal((await env.booking.processPaymentEvent(paid(b))).result, 'duplicate');
  assert.equal(await status(env.pool, b.booking_id), 'confirmed');
  const rows = (await env.pool.query('SELECT * FROM payment_events')).rows;
  assert.equal(rows.length, 1);
  assert.equal(await env.redis.get(keys.hold(env.config.eventId, seat(env.config, 3))), `sold:${b.booking_id}`);
  const a = await audit(env.pool);
  assert.deepEqual([a.resilient.sold, a.resilient.duplicateCharges, a.resilient.oversold], [1, 0, 0]);
});

test('a second, different payment for a paid booking is flagged for refund', async () => {
  const env = await resilient();
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: seat(env.config, 3) });
  await env.booking.processPaymentEvent(paid(b, 'evt_a'));
  assert.equal((await env.booking.processPaymentEvent(paid(b, 'evt_b'))).result, 'double_payment_refund');
  assert.equal((await audit(env.pool)).refundsDue, 1);
});

test('failed payment frees the seat; wrong amount changes nothing', async () => {
  const env = await resilient();
  const s = seat(env.config, 4);
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: s });
  const wrong = await env.booking.processPaymentEvent({ ...paid(b, 'evt_x'), amount_cents: 1 });
  assert.equal(wrong.result, 'amount_mismatch');
  assert.equal(await status(env.pool, b.booking_id), 'pending');

  const failed = await env.booking.processPaymentEvent({ ...paid(b, 'evt_y'), outcome: 'failed' });
  assert.equal(failed.result, 'payment_failed');
  assert.equal(await status(env.pool, b.booking_id), 'failed');
  assert.equal(await inHint(env, s), true);
  assert.equal((await env.booking.hold({ userId: 'v', seatId: s })).status, 201, 'someone else can now buy it');
  assert.equal(
    (await env.booking.processPaymentEvent({ id: 'evt_z', booking_id: '00000000-0000-4000-8000-000000000000', outcome: 'succeeded', amount_cents: 1 })).result,
    'unknown_booking',
  );
});

test('expired holds are swept and their seats return', async () => {
  const env = await resilient();
  const s = seat(env.config, 5);
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: s });
  assert.equal(await env.booking.expireStaleHolds(), 0, 'nothing has lapsed yet');
  const later = new Date(Date.now() + env.config.holdTtlMs + 10_000);
  assert.equal(await env.booking.expireStaleHolds({ now: later }), 1);
  assert.equal(await status(env.pool, b.booking_id), 'expired');
  assert.equal(await inHint(env, s), true);
  assert.equal((await env.booking.hold({ userId: 'u', seatId: s })).status, 201, 'shopper may hold again');
});

test('lapsed hold not yet swept: next buyer wins, late payment is refunded', async () => {
  const env = await resilient();
  const s = seat(env.config, 6);
  const { body: first } = await env.booking.hold({ userId: 'u1', seatId: s });
  // Simulate the TTL running out: Redis forgets, Postgres row is past its expiry.
  await env.pool.query(`UPDATE bookings SET hold_expires_at = $2 WHERE id = $1`, [first.booking_id, new Date(Date.now() - 1000)]);
  await env.redis.del(keys.hold(env.config.eventId, s), keys.userHold(env.config.eventId, 'u1'));

  const second = await env.booking.hold({ userId: 'u2', seatId: s });
  assert.equal(second.status, 201);
  assert.equal(await status(env.pool, first.booking_id), 'expired');

  assert.equal((await env.booking.processPaymentEvent(paid(first))).result, 'late_payment_refund');
  assert.equal(await status(env.pool, first.booking_id), 'refund_required');
  assert.equal((await env.booking.processPaymentEvent(paid(second.body))).result, 'confirmed');
  assert.equal((await audit(env.pool)).resilient.oversold, 0);
});

test('a payment that lands after expiry but before anyone else still confirms', async () => {
  const env = await resilient();
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: seat(env.config, 8) });
  await env.pool.query(`UPDATE bookings SET hold_expires_at = $2 WHERE id = $1`, [b.booking_id, new Date(Date.now() - 1000)]);
  assert.equal((await env.booking.processPaymentEvent(paid(b))).result, 'confirmed');
});

test('if Redis loses every lock, Postgres still refuses a second booking', async () => {
  const env = await resilient();
  const s = seat(env.config, 9);
  const { body: b } = await env.booking.hold({ userId: 'u1', seatId: s });
  await env.booking.processPaymentEvent(paid(b));
  await env.redis.flushall(); // Redis restarts empty
  await env.booking.reconcileAvailability();
  assert.equal(await inHint(env, s), false, 'reconcile keeps the sold seat out of the hint');

  const r = await env.booking.hold({ userId: 'u2', seatId: s });
  assert.deepEqual([r.status, r.body.error], [409, 'seat_taken']);
  assert.equal(await inHint(env, s), false);
  assert.equal((await env.booking.hold({ userId: 'u2', seatId: seat(env.config, 10) })).status, 201, 'u2 is not stuck with a hold');
});

test('booking lookups are scoped to their owner', async () => {
  const env = await resilient();
  const { body: b } = await env.booking.hold({ userId: 'u', seatId: seat(env.config, 11) });
  assert.equal((await env.booking.getBooking({ bookingId: b.booking_id, userId: 'u' })).body.status, 'pending');
  assert.equal((await env.booking.getBooking({ bookingId: b.booking_id, userId: 'eve' })).status, 404);
});

test('resetting one build leaves the other build\'s results alone', async () => {
  const { resetSale } = await import('../src/reset.js');
  const env = await resilient();
  const naive = new NaiveBooking(env);
  await naive.hold({ userId: 'n', seatId: seat(env.config, 1) });
  await env.booking.hold({ userId: 'r', seatId: seat(env.config, 1) });
  await env.redis.set(keys.seq(env.config.eventId), 99);

  await resetSale(env, 'resilient');
  const count = async (t) => (await env.pool.query(`SELECT count(*)::int AS n FROM ${t}`)).rows[0].n;
  assert.equal(await count('bookings'), 0);
  assert.equal(await count('naive_bookings'), 1);
  assert.equal(await env.redis.get(keys.seq(env.config.eventId)), null, 'waiting room emptied');
  assert.equal(Number(await env.redis.scard(keys.avail(env.config.eventId))), env.config.seatCount);

  await resetSale(env, 'naive');
  assert.equal(await count('naive_bookings'), 0);
  await assert.rejects(resetSale(env, 'everything'), /scope/);
});
