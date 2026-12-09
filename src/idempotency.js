import { keys } from './redisStore.js';

// Client-side retries (a phone dropping off the network mid-request) must not
// create a second hold. The first request with a key claims it; later ones
// replay the stored response, or get 409 while the first is still running.

const IN_FLIGHT_MS = 30_000;
const KEEP_S = 600;
const KEY_RE = /^[A-Za-z0-9_-]{8,128}$/;

export const validIdempotencyKey = (k) => typeof k === 'string' && KEY_RE.test(k);

export async function withIdempotency(redis, { userId, key, fingerprint }, run) {
  const k = keys.idem(userId, key);
  const claimed = await redis.set(k, JSON.stringify({ state: 'running', fingerprint }), 'PX', IN_FLIGHT_MS, 'NX');
  if (!claimed) {
    const prior = JSON.parse((await redis.get(k)) ?? 'null');
    if (!prior) return { status: 409, body: { error: 'request_in_progress' } };
    if (prior.fingerprint !== fingerprint) return { status: 422, body: { error: 'idempotency_key_reused' } };
    if (prior.state === 'running') return { status: 409, body: { error: 'request_in_progress' } };
    return { status: prior.status, body: prior.body, replayed: true };
  }
  let result;
  try {
    result = await run();
  } catch (err) {
    await redis.del(k).catch(() => {});
    throw err;
  }
  if (result.status >= 500) {
    await redis.del(k).catch(() => {}); // let the client retry a server failure
  } else {
    await redis
      .set(k, JSON.stringify({ state: 'done', fingerprint, status: result.status, body: result.body }), 'EX', KEEP_S)
      .catch(() => {});
  }
  return result;
}
