import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sign, verify, webhookSignature, verifyWebhook } from '../src/tokens.js';
import { LoadShedder } from '../src/shedder.js';
import { loadConfig } from '../src/config.js';
import { parsePaymentEvent } from '../src/paymentQueue.js';

const S = 'unit-secret-0123456789abcdef';

test('tokens round-trip, reject tampering and expiry', () => {
  const t = sign(S, { u: 'alice', exp: 2000 });
  assert.deepEqual(verify(S, t, { now: 1000 }), { u: 'alice', exp: 2000 });
  assert.equal(verify(S, t, { now: 2000 }), null, 'expired');
  assert.equal(verify('another-secret-0123456789', t, { now: 1000 }), null, 'wrong key');
  const [body, mac] = t.split('.');
  const forged = Buffer.from(JSON.stringify({ u: 'mallory', exp: 2000 })).toString('base64url');
  assert.equal(verify(S, `${forged}.${mac}`, { now: 1000 }), null, 'payload swapped');
  assert.equal(verify(S, `${body}.`, { now: 1000 }), null);
  assert.equal(verify(S, 'garbage', { now: 1000 }), null);
  assert.equal(verify(S, undefined), null);
});

test('webhook signatures', () => {
  const raw = Buffer.from('{"a":1}');
  assert.ok(verifyWebhook(S, raw, webhookSignature(S, raw)));
  assert.ok(!verifyWebhook(S, Buffer.from('{"a":2}'), webhookSignature(S, raw)));
  assert.ok(!verifyWebhook(S, raw, undefined));
});

test('payment events are validated strictly', () => {
  const ok = { id: 'evt_1', booking_id: '3ED2BEE2-65BB-4BC8-8A86-D8DBB4BBC171', outcome: 'succeeded', amount_cents: 4500 };
  assert.equal(parsePaymentEvent(JSON.stringify(ok)).booking_id, ok.booking_id.toLowerCase());
  for (const bad of [
    { ...ok, outcome: 'maybe' },
    { ...ok, amount_cents: 1.5 },
    { ...ok, booking_id: 'nope' },
    { ...ok, id: 'has spaces' },
  ]) assert.equal(parsePaymentEvent(JSON.stringify(bad)), null);
  assert.equal(parsePaymentEvent('{not json'), null);
  assert.equal(parsePaymentEvent('null'), null);
});

test('load shedder turns away low priority first', () => {
  let lag = 0;
  const s = new LoadShedder({ maxInflight: 10, lagShedMs: 100, lagSource: () => lag });
  const held = [];
  for (let i = 0; i < 6; i++) held.push(s.tryAcquire('normal'));
  assert.ok(held.every(Boolean));
  assert.equal(s.tryAcquire('normal'), null, 'normal capped at 60%');
  const high = s.tryAcquire('high');
  const high2 = s.tryAcquire('high');
  assert.ok(high && high2);
  assert.equal(s.tryAcquire('high'), null, 'high capped at 85%');
  assert.ok(s.tryAcquire('critical'), 'critical may use the whole budget');
  held[0]();
  held[0](); // releasing twice must not free two slots
  assert.equal(s.inflight, 8);

  const fresh = new LoadShedder({ maxInflight: 100, lagShedMs: 100, lagSource: () => lag });
  lag = 150;
  assert.equal(fresh.tryAcquire('normal'), null, 'lagging loop sheds browsing');
  assert.ok(fresh.tryAcquire('high'));
  lag = 250;
  assert.equal(fresh.tryAcquire('high'), null);
  assert.ok(fresh.tryAcquire('critical'));
});

test('config validates and picks per-mode defaults', () => {
  const base = { TOKEN_SECRET: S, WEBHOOK_SECRET: S };
  assert.equal(loadConfig({ ...base }).pgPoolMax, 20);
  assert.equal(loadConfig({ ...base, MODE: 'naive' }).pgAcquireTimeoutMs, 0);
  assert.throws(() => loadConfig({ ...base, MODE: 'fast' }), /MODE/);
  assert.throws(() => loadConfig({ ...base, SEAT_COUNT: 'lots' }), /SEAT_COUNT/);
  assert.throws(() => loadConfig({ WEBHOOK_SECRET: S, TOKEN_SECRET: 'short' }), /TOKEN_SECRET/);
});
