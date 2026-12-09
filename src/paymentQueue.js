import { keys } from './redisStore.js';

// Payment webhooks are acknowledged as soon as they are durably queued, so a
// slow database never makes the provider time out and retry harder. Redis
// Streams with a consumer group give at-least-once delivery; the worker's
// idempotent processing turns that into exactly-once effects.

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const EVENT_ID_RE = /^[A-Za-z0-9_.:-]{1,128}$/;

export function parsePaymentEvent(raw) {
  let e;
  try {
    e = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!e || typeof e !== 'object') return null;
  if (typeof e.id !== 'string' || !EVENT_ID_RE.test(e.id)) return null;
  if (typeof e.booking_id !== 'string' || !UUID_RE.test(e.booking_id)) return null;
  if (e.outcome !== 'succeeded' && e.outcome !== 'failed') return null;
  if (!Number.isInteger(e.amount_cents) || e.amount_cents < 0) return null;
  return { id: e.id, booking_id: e.booking_id.toLowerCase(), outcome: e.outcome, amount_cents: e.amount_cents };
}

export class RedisStreamQueue {
  constructor(redis, { stream = keys.paymentStream, group = 'confirmers', consumer = 'worker' } = {}) {
    this.redis = redis;
    this.stream = stream;
    this.group = group;
    this.consumer = consumer;
  }

  async publish(evt) {
    await this.redis.xadd(this.stream, 'MAXLEN', '~', 1_000_000, '*', 'event', JSON.stringify(evt));
  }

  async ensureGroup() {
    try {
      await this.redis.xgroup('CREATE', this.stream, this.group, '0', 'MKSTREAM');
    } catch (err) {
      if (!String(err.message).includes('BUSYGROUP')) throw err;
    }
  }

  #decode(entries) {
    return (entries ?? []).filter(Boolean).map(([id, fields]) => {
      const i = fields.indexOf('event');
      return { id, event: i >= 0 ? parsePaymentEvent(fields[i + 1]) : null };
    });
  }

  async read({ count = 100, blockMs = 2000 } = {}) {
    try {
      const res = await this.redis.xreadgroup(
        'GROUP', this.group, this.consumer, 'COUNT', count, 'BLOCK', blockMs, 'STREAMS', this.stream, '>',
      );
      return res ? this.#decode(res[0][1]) : [];
    } catch (err) {
      if (String(err.message).includes('NOGROUP')) {
        await this.ensureGroup(); // the stream was reset under us
        return [];
      }
      throw err;
    }
  }

  // Messages another worker took but never acknowledged (it crashed).
  async claimStale({ minIdleMs = 30_000, count = 100 } = {}) {
    const [, entries] = await this.redis.xautoclaim(this.stream, this.group, this.consumer, minIdleMs, '0-0', 'COUNT', count);
    return this.#decode(entries);
  }

  async ack(ids) {
    if (ids.length) await this.redis.xack(this.stream, this.group, ...ids);
  }

  async pendingCount() {
    try {
      const [n] = await this.redis.xpending(this.stream, this.group);
      return Number(n);
    } catch {
      return 0;
    }
  }
}

// In-process stand-in used by tests.
export class MemoryQueue {
  constructor() {
    this.items = [];
  }
  async publish(evt) {
    this.items.push(evt);
  }
  drain() {
    return this.items.splice(0);
  }
}
