import { parsePaymentEvent } from './paymentQueue.js';
import { validIdempotencyKey, withIdempotency } from './idempotency.js';
import { verifyWebhook } from './tokens.js';

const BODY_LIMIT = 16 * 1024;
const USER_RE = /^[A-Za-z0-9_-]{1,64}$/;

class HttpError extends Error {
  constructor(status, code) {
    super(code);
    this.status = status;
    this.code = code;
  }
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > BODY_LIMIT) {
        // Stop buffering but drain the socket, so the 413 reaches the client.
        req.removeAllListeners('data');
        req.resume();
        reject(new HttpError(413, 'body_too_large'));
      } else chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function parseJson(buf) {
  try {
    return JSON.parse(buf.toString('utf8') || '{}');
  } catch {
    throw new HttpError(400, 'invalid_json');
  }
}

function send(res, status, body, headers = {}) {
  if (res.headersSent) return;
  const payload = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store', ...headers });
  res.end(payload);
}

// deps: { config, metrics, service, pool, redis?, queue?, shedder?, waitingRoom? }
export function createApp(deps) {
  const { config, metrics, service, pool, redis, queue, shedder, waitingRoom } = deps;
  const resilient = config.mode === 'resilient';
  const e = String(config.eventId);

  // Who is calling? Resilient: only someone the waiting room let in, proven by
  // a signed access token. Naive: whatever the client says.
  function shopper(req) {
    if (resilient) {
      const auth = req.headers.authorization ?? '';
      const pass = auth.startsWith('Bearer ') ? waitingRoom.verifyAccess(auth.slice(7)) : null;
      if (!pass) throw new HttpError(401, 'waiting_room_pass_required');
      return pass.u;
    }
    const u = req.headers['x-user-id'];
    if (typeof u !== 'string' || !USER_RE.test(u)) throw new HttpError(400, 'x-user-id_required');
    return u;
  }

  const routes = [
    {
      name: 'availability', method: 'GET', priority: 'normal',
      path: new RegExp(`^/api/events/${e}/availability$`),
      run: () => service.availability(),
    },
    {
      name: 'queue_join', method: 'POST', priority: 'normal', resilientOnly: true,
      path: new RegExp(`^/api/events/${e}/queue$`),
      run: async ({ req }) => {
        const u = req.headers['x-user-id'];
        if (typeof u !== 'string' || !USER_RE.test(u)) throw new HttpError(400, 'x-user-id_required');
        return { status: 200, body: await waitingRoom.join(u) };
      },
    },
    {
      name: 'queue_status', method: 'GET', priority: 'normal', resilientOnly: true,
      path: new RegExp(`^/api/events/${e}/queue/status$`),
      run: async ({ req }) => {
        const r = await waitingRoom.status(req.headers['x-queue-ticket']);
        return { status: r.state === 'invalid' ? 401 : 200, body: r };
      },
    },
    {
      name: 'hold', method: 'POST', priority: 'high',
      path: new RegExp(`^/api/events/${e}/holds$`),
      run: async ({ req, body }) => {
        const userId = shopper(req);
        const { seat_id: seatId } = parseJson(body);
        if (!Number.isInteger(seatId)) throw new HttpError(400, 'seat_id_must_be_integer');
        const key = req.headers['idempotency-key'];
        if (!resilient || key === undefined) return service.hold({ userId, seatId });
        if (!validIdempotencyKey(key)) throw new HttpError(400, 'invalid_idempotency_key');
        return withIdempotency(redis, { userId, key, fingerprint: `hold:${seatId}` }, () => service.hold({ userId, seatId }));
      },
    },
    {
      name: 'booking', method: 'GET', priority: 'normal',
      path: /^\/api\/bookings\/([0-9a-fA-F-]{36})$/,
      run: async ({ req, match }) => service.getBooking({ bookingId: match[1].toLowerCase(), userId: shopper(req) }),
    },
    {
      name: 'payment_webhook', method: 'POST', priority: 'critical',
      path: /^\/api\/webhooks\/payments$/,
      run: async ({ req, body }) => {
        if (!verifyWebhook(config.webhookSecret, body, req.headers['x-signature'])) {
          metrics.webhooks.inc({ result: 'bad_signature' });
          throw new HttpError(401, 'bad_signature');
        }
        const evt = parsePaymentEvent(body.toString('utf8'));
        if (!evt) {
          metrics.webhooks.inc({ result: 'invalid' });
          throw new HttpError(400, 'invalid_payment_event');
        }
        if (!resilient) {
          metrics.webhooks.inc({ result: 'applied_inline' });
          return service.applyPayment(evt);
        }
        await queue.publish(evt); // if Redis is down this throws -> 503 -> the provider retries later
        metrics.webhooks.inc({ result: 'queued' });
        return { status: 202, body: { queued: true } };
      },
    },
  ];

  async function ready() {
    await pool.query('SELECT 1');
    if (redis) await redis.ping();
  }

  return async function handle(req, res) {
    const url = new URL(req.url, 'http://local');
    const path = url.pathname;

    if (path === '/healthz') return send(res, 200, { ok: true });
    if (path === '/readyz') {
      try {
        await ready();
        return send(res, 200, { ok: true });
      } catch {
        return send(res, 503, { ok: false });
      }
    }
    if (path === '/metrics') {
      metrics.poolWaiting.set(pool.waitingCount ?? 0);
      metrics.poolTotal.set(pool.totalCount ?? 0);
      if (shedder) metrics.eventLoopLag.set(shedder.currentLagMs() / 1000);
      res.writeHead(200, { 'content-type': metrics.registry.contentType });
      return res.end(await metrics.registry.metrics());
    }

    let route;
    let match;
    for (const r of routes) {
      if (r.resilientOnly && !resilient) continue;
      match = r.path.exec(path);
      if (match) {
        route = r;
        break;
      }
    }
    if (!route) return send(res, 404, { error: 'not_found' });
    if (req.method !== route.method) return send(res, 405, { error: 'method_not_allowed' });

    const started = process.hrtime.bigint();
    let status = 500;
    let release = null;
    if (shedder) {
      release = shedder.tryAcquire(route.priority);
      if (!release) {
        metrics.shed.inc({ priority: route.priority });
        send(res, 503, { error: 'busy_try_again' }, { 'retry-after': String(1 + Math.floor(Math.random() * 3)) });
        // Recorded as "shed", not 503, so dashboards can tell a deliberate
        // refusal from a failure.
        metrics.httpRequests.inc({ route: route.name, status: 'shed' });
        return;
      }
    }
    metrics.inflight.inc();
    try {
      const body = req.method === 'POST' ? await readBody(req) : Buffer.alloc(0);
      const out = await route.run({ req, body, match });
      status = out.status;
      send(res, status, out.body, out.replayed ? { 'idempotent-replayed': 'true' } : {});
    } catch (err) {
      if (err instanceof HttpError) {
        status = err.status;
        send(res, status, { error: err.code }, status === 413 ? { connection: 'close' } : {});
      } else if (resilient) {
        // Fail fast and tell the client when to come back, rather than hang.
        status = 503;
        console.error(JSON.stringify({ msg: 'request failed', route: route.name, err: err.message }));
        send(res, 503, { error: 'temporarily_unavailable' }, { 'retry-after': '2' });
      } else {
        status = 500;
        send(res, 500, { error: err.message });
      }
    } finally {
      release?.();
      metrics.inflight.dec();
      metrics.httpRequests.inc({ route: route.name, status });
      metrics.httpDuration.observe({ route: route.name }, Number(process.hrtime.bigint() - started) / 1e9);
    }
  };
}
