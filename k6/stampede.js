// Ten thousand people arrive within ~30 seconds for 5,000 seats.
//
//   docker compose run --rm k6 run -e TARGET=naive     --tag testid=naive     /scripts/stampede.js
//   docker compose run --rm k6 run -e TARGET=resilient --tag testid=resilient /scripts/stampede.js
//
// Each virtual user is one shopper doing one journey:
//   (resilient only) join the waiting room and poll until admitted
//   browse availability -> pick a seat -> hold it (retrying on conflicts)
//   "pay" by playing the payment provider: a signed webhook, delivered twice,
//   because real providers redeliver.

import http from 'k6/http';
import crypto from 'k6/crypto';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'resilient';
const BASE = __ENV.BASE_URL || `http://${TARGET}:8080`;
const VUS = Number(__ENV.VUS || 10000);
const ARRIVAL_S = Number(__ENV.ARRIVAL_SECONDS || 30);
const MAX_WAIT_S = Number(__ENV.MAX_QUEUE_WAIT_SECONDS || 480);
const SECRET = __ENV.WEBHOOK_SECRET;
const EVENT = 1;
if (!SECRET) throw new Error('WEBHOOK_SECRET is required');

export const options = {
  scenarios: {
    stampede: { executor: 'per-vu-iterations', vus: VUS, iterations: 1, maxDuration: '12m', gracefulStop: '30s' },
  },
  thresholds: {
    // A real failure: connection error, timeout, or 5xx other than a
    // deliberate "busy, retry in N seconds" 503.
    failed_requests: ['rate<0.01'],
    journey_completed: ['rate>0.99'],
    'http_req_duration{endpoint:hold}': ['p(95)<1000'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

const failedRequests = new Rate('failed_requests');
const journeyCompleted = new Rate('journey_completed');
const seatsWon = new Counter('seats_won');
const soldOut = new Counter('sold_out');
const shed = new Counter('shed_responses');
const queueWait = new Trend('queue_wait', true);
const timeToSeat = new Trend('time_to_seat', true);

function req(method, path, body, headers, endpoint) {
  const params = { headers: { 'Content-Type': 'application/json', ...headers }, tags: { endpoint }, timeout: '30s' };
  const res = http.request(method, `${BASE}${path}`, body === null ? null : JSON.stringify(body), params);
  const busy = res.status === 503;
  if (busy) shed.add(1);
  failedRequests.add(res.status === 0 || (res.status >= 500 && !busy));
  return res;
}

const json = (res) => {
  try {
    return res.json();
  } catch {
    return null;
  }
};
const backoff = (res, fallback = 1) => sleep(Number(res.headers['Retry-After']) || fallback);

// Returns an access token, or null if the sale sold out or we gave up.
function waitInLine(user) {
  const start = Date.now();
  let ticket = null;
  while (!ticket) {
    const res = req('POST', `/api/events/${EVENT}/queue`, {}, { 'X-User-Id': user }, 'queue_join');
    const b = json(res);
    if (res.status === 200 && b.state === 'sold_out') return null;
    if (res.status === 200) {
      ticket = b.ticket;
      sleep(b.poll_after_ms / 1000);
    } else if (Date.now() - start > MAX_WAIT_S * 1000) return null;
    else backoff(res, 2);
  }
  while (Date.now() - start < MAX_WAIT_S * 1000) {
    const res = req('GET', `/api/events/${EVENT}/queue/status`, null, { 'X-Queue-Ticket': ticket }, 'queue_status');
    const b = json(res);
    if (res.status !== 200 || !b) {
      backoff(res, 2);
      continue;
    }
    if (b.state === 'admitted') {
      queueWait.add(Date.now() - start);
      return b.access_token;
    }
    if (b.state === 'sold_out') return null;
    sleep(b.poll_after_ms / 1000);
  }
  return null;
}

function pay(booking) {
  sleep(1 + Math.random() * 2); // typing in card details
  const evt = JSON.stringify({
    id: `evt_${booking.booking_id}`,
    booking_id: booking.booking_id,
    outcome: Math.random() < 0.95 ? 'succeeded' : 'failed',
    amount_cents: booking.price_cents,
  });
  const headers = { 'X-Signature': `sha256=${crypto.hmac('sha256', SECRET, evt, 'hex')}` };
  for (let delivery = 0; delivery < 2; delivery++) {
    for (let attempt = 0; attempt < 5; attempt++) {
      const res = http.post(`${BASE}/api/webhooks/payments`, evt, {
        headers: { 'Content-Type': 'application/json', ...headers },
        tags: { endpoint: 'webhook' },
        timeout: '30s',
      });
      failedRequests.add(res.status === 0 || (res.status >= 500 && res.status !== 503));
      if (res.status < 500 && res.status !== 0) break;
      sleep(1 + attempt); // providers retry with backoff
    }
  }
}

// Returns true if the journey ended with a clear answer (seat or sold out).
function buy(user, auth, arrived) {
  for (let attempt = 0; attempt < 8; attempt++) {
    const browse = req('GET', `/api/events/${EVENT}/availability`, null, auth, 'availability');
    if (browse.status === 503) {
      backoff(browse);
      continue;
    }
    const avail = json(browse);
    if (browse.status !== 200 || !avail) return false;
    if (avail.available === 0 || avail.seats.length === 0) {
      soldOut.add(1);
      return true;
    }
    const seatId = avail.seats[Math.floor(Math.random() * avail.seats.length)];
    const headers = { ...auth, 'Idempotency-Key': `${user}-${attempt}-${seatId}` };
    let hold;
    for (let retry = 0; retry < 4; retry++) {
      hold = req('POST', `/api/events/${EVENT}/holds`, { seat_id: seatId }, headers, 'hold');
      if (hold.status !== 503) break;
      backoff(hold); // same key: a retry can never produce a second hold
    }
    if (hold.status === 201) {
      seatsWon.add(1);
      timeToSeat.add(Date.now() - arrived);
      pay(json(hold));
      return true;
    }
    if (hold.status !== 409) return false;
    sleep(0.2 + Math.random() * 0.5); // someone beat us to it; look again
  }
  return false;
}

export default function () {
  const user = `u${__VU}`;
  sleep(Math.random() * ARRIVAL_S);
  const arrived = Date.now();
  let auth;
  if (TARGET === 'resilient') {
    const pass = waitInLine(user);
    if (!pass) {
      soldOut.add(1);
      journeyCompleted.add(true);
      return;
    }
    auth = { Authorization: `Bearer ${pass}` };
  } else {
    auth = { 'X-User-Id': user };
  }
  journeyCompleted.add(buy(user, auth, arrived));
}

export function handleSummary(data) {
  const m = data.metrics;
  const v = (name, key = 'count') => (m[name] ? m[name].values[key] : 0);
  const pct = (x) => `${(100 * x).toFixed(2)}%`;
  const ms = (name, key) => (m[name] ? `${Math.round(m[name].values[key])} ms` : 'n/a');
  const lines = [
    `\n=== ${TARGET.toUpperCase()} — ${VUS} shoppers ===`,
    `journeys completed     ${pct(v('journey_completed', 'rate'))}`,
    `seats won              ${v('seats_won')}`,
    `told "sold out"        ${v('sold_out')}`,
    `failed requests        ${pct(v('failed_requests', 'rate'))}  (errors/timeouts, excluding deliberate 503s)`,
    `shed (503 + retry)     ${v('shed_responses')}`,
    `hold latency p95       ${ms('http_req_duration{endpoint:hold}', 'p(95)')}`,
    `queue wait p95         ${ms('queue_wait', 'p(95)')}`,
    '',
    'Oversold seats and duplicate charges are counted from Postgres: see the Grafana dashboard.',
    '',
  ];
  return {
    stdout: lines.join('\n'),
    [`/results/${TARGET}-summary.json`]: JSON.stringify(data, null, 2),
  };
}
