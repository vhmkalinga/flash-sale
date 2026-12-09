import client from 'prom-client';

// One registry per process. Every series carries `mode` (naive | resilient) and
// `service` so Grafana can put the two builds side by side.

export function createMetrics({ mode, service }) {
  const registry = new client.Registry();
  registry.setDefaultLabels({ mode, service });
  client.collectDefaultMetrics({ register: registry, prefix: 'flashsale_' });

  const m = (Kind, name, help, labelNames = [], extra = {}) =>
    new Kind({ name: `flashsale_${name}`, help, labelNames, registers: [registry], ...extra });

  return {
    registry,
    httpRequests: m(client.Counter, 'http_requests_total', 'HTTP requests by route and status', ['route', 'status']),
    httpDuration: m(client.Histogram, 'http_request_duration_seconds', 'HTTP latency by route', ['route'], {
      buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30],
    }),
    inflight: m(client.Gauge, 'http_inflight_requests', 'Requests being handled now'),
    shed: m(client.Counter, 'requests_shed_total', 'Requests refused by load shedding', ['priority']),
    eventLoopLag: m(client.Gauge, 'event_loop_lag_p99_seconds', 'p99 event-loop delay over the last second'),
    holds: m(client.Counter, 'holds_total', 'Seat hold attempts by result', ['result']),
    queueJoins: m(client.Counter, 'waiting_room_joins_total', 'Tickets issued by the waiting room'),
    admitted: m(client.Counter, 'waiting_room_admitted_total', 'Tickets admitted to shop'),
    webhooks: m(client.Counter, 'payment_webhooks_total', 'Payment webhooks received by result', ['result']),
    poolWaiting: m(client.Gauge, 'db_pool_waiting', 'Requests waiting for a Postgres connection'),
    poolTotal: m(client.Gauge, 'db_pool_connections', 'Open Postgres connections in the pool'),

    // Worker-side series.
    paymentsProcessed: m(client.Counter, 'payment_events_processed_total', 'Payment events applied, by result', ['result']),
    holdsExpired: m(client.Counter, 'holds_expired_total', 'Pending bookings expired by the sweeper'),
    oversold: m(client.Gauge, 'oversold_seats', 'Seats with more than one confirmed booking', ['path']),
    duplicateCharges: m(client.Gauge, 'duplicate_charges', 'Payments applied more than once', ['path']),
    seatsSold: m(client.Gauge, 'seats_sold', 'Confirmed bookings', ['path']),
    seatsPending: m(client.Gauge, 'seats_pending', 'Bookings awaiting payment', ['path']),
    refundsDue: m(client.Gauge, 'refunds_due', 'Paid bookings that lost their seat and need a refund'),
    queueDepth: m(client.Gauge, 'waiting_room_depth', 'Tickets waiting to be admitted'),
    activeShoppers: m(client.Gauge, 'waiting_room_active', 'Admitted shoppers with a live session'),
    availHint: m(client.Gauge, 'availability_hint_size', 'Seats in the Redis browse hint'),
    streamPending: m(client.Gauge, 'payment_stream_pending', 'Payment events delivered but not yet acknowledged'),
  };
}
