import { createHmac, timingSafeEqual } from 'node:crypto';

// Compact signed tokens (payload.signature, both base64url). Stateless, so any
// instance can check a queue ticket or access pass without a Redis round trip.

const b64 = (buf) => Buffer.from(buf).toString('base64url');
const mac = (secret, data) => createHmac('sha256', secret).update(data).digest();

export function sign(secret, payload) {
  const body = b64(JSON.stringify(payload));
  return `${body}.${b64(mac(secret, body))}`;
}

export function verify(secret, token, { now = Date.now() } = {}) {
  if (typeof token !== 'string' || token.length > 2048) return null;
  const dot = token.indexOf('.');
  if (dot <= 0) return null;
  const body = token.slice(0, dot);
  const given = Buffer.from(token.slice(dot + 1), 'base64url');
  const expected = mac(secret, body);
  if (given.length !== expected.length || !timingSafeEqual(given, expected)) return null;
  let payload;
  try {
    payload = JSON.parse(Buffer.from(body, 'base64url').toString('utf8'));
  } catch {
    return null;
  }
  if (payload === null || typeof payload !== 'object') return null;
  if (typeof payload.exp === 'number' && payload.exp <= now) return null;
  return payload;
}

export function safeEqual(a, b) {
  const x = Buffer.from(String(a));
  const y = Buffer.from(String(b));
  return x.length === y.length && timingSafeEqual(x, y);
}

// Payment-provider webhooks: header "x-signature: sha256=<hex hmac of raw body>".
export function webhookSignature(secret, rawBody) {
  return `sha256=${createHmac('sha256', secret).update(rawBody).digest('hex')}`;
}

export function verifyWebhook(secret, rawBody, header) {
  return typeof header === 'string' && safeEqual(webhookSignature(secret, rawBody), header);
}
