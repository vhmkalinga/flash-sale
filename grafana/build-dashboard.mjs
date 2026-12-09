// Regenerates grafana/dashboards/flash-sale.json:  node grafana/build-dashboard.mjs
import { writeFileSync } from 'node:fs';
const ds = { type: 'prometheus', uid: 'prometheus' };
let id = 1;
const COLORS = { naive: 'red', resilient: 'green' };
const modeOverrides = Object.entries(COLORS).map(([name, color]) => ({
  matcher: { id: 'byName', options: name },
  properties: [{ id: 'color', value: { mode: 'fixed', fixedColor: color } }],
}));
const target = (expr, legendFormat, refId = 'A') => ({ datasource: ds, expr, legendFormat, refId, range: true, instant: false });

function ts(title, gridPos, targets, { unit = 'short', description, stack = false, min = 0 } = {}) {
  return {
    id: id++, type: 'timeseries', title, description, datasource: ds, gridPos,
    targets: targets.map((t, i) => ({ ...target(...t), refId: String.fromCharCode(65 + i) })),
    fieldConfig: {
      defaults: {
        unit, min,
        custom: { lineWidth: 2, fillOpacity: stack ? 30 : 8, showPoints: 'never', spanNulls: false, stacking: { mode: stack ? 'normal' : 'none' } },
        color: { mode: 'palette-classic' },
      },
      overrides: modeOverrides,
    },
    options: { legend: { displayMode: 'list', placement: 'bottom' }, tooltip: { mode: 'multi', sort: 'desc' } },
  };
}

function stat(title, gridPos, targets, { description, badIfAbove = 0, unit = 'none', neutral = false } = {}) {
  return {
    id: id++, type: 'stat', title, description, datasource: ds, gridPos,
    targets: targets.map((t, i) => ({ ...target(...t), refId: String.fromCharCode(65 + i), instant: true, range: false })),
    fieldConfig: {
      defaults: {
        unit,
        color: { mode: neutral ? 'fixed' : 'thresholds', fixedColor: 'blue' },
        thresholds: { mode: 'absolute', steps: [{ color: 'green', value: null }, { color: 'red', value: badIfAbove + 0.5 }] },
      },
      overrides: [],
    },
    options: { reduceOptions: { calcs: ['lastNotNull'], fields: '', values: false }, colorMode: 'background', graphMode: 'none', textMode: 'value_and_name', justifyMode: 'center' },
  };
}

const row = (title, y) => ({ id: id++, type: 'row', title, collapsed: false, gridPos: { h: 1, w: 24, x: 0, y }, panels: [] });

const panels = [
  row('Did anyone get hurt?  (counted from Postgres by the worker)', 0),
  stat('Oversold seats', { h: 5, w: 6, x: 0, y: 1 }, [['flashsale_oversold_seats', '{{path}}']], {
    description: 'Seats with more than one confirmed booking. Anything above zero is a customer at the door with a ticket for a seat someone else is sitting in.',
  }),
  stat('Duplicate charges', { h: 5, w: 6, x: 6, y: 1 }, [['flashsale_duplicate_charges', '{{path}}']], {
    description: 'Payment-provider events applied more than once (webhook redelivery).',
  }),
  stat('Seats sold', { h: 5, w: 6, x: 12, y: 1 }, [['flashsale_seats_sold', '{{path}}']], { neutral: true }),
  stat('Refunds due (resilient)', { h: 5, w: 6, x: 18, y: 1 }, [['flashsale_refunds_due', 'refunds']], {
    neutral: true,
    description: 'Payments that arrived after the hold lapsed and the seat went to someone else, or a second payment for a paid booking. Flagged, not silently kept.',
  }),

  row('Did it stay up?', 6),
  ts('Successful responses / s', { h: 8, w: 8, x: 0, y: 7 }, [['sum by (mode) (rate(flashsale_http_requests_total{status=~"2..", service="api"}[30s]))', '{{mode}}']], { unit: 'reqps' }),
  ts('Server errors / s (5xx, excluding deliberate shedding)', { h: 8, w: 8, x: 8, y: 7 }, [
    ['sum by (mode) (rate(flashsale_http_requests_total{status=~"5..", service="api"}[30s]))', '{{mode}}'],
  ], { unit: 'reqps' }),
  ts('API process up', { h: 8, w: 8, x: 16, y: 7 }, [['up{job=~"naive|resilient"}', '{{job}}']], {
    unit: 'bool_yes_no',
    description: 'Gaps or zeros mean Prometheus could not even scrape the process: crashed, OOM-killed or too busy to answer.',
  }),
  ts('Hold latency p95', { h: 8, w: 8, x: 0, y: 15 }, [['histogram_quantile(0.95, sum by (le, mode) (rate(flashsale_http_request_duration_seconds_bucket{route="hold"}[30s])))', '{{mode}}']], { unit: 's' }),
  ts('Browse (availability) latency p95', { h: 8, w: 8, x: 8, y: 15 }, [['histogram_quantile(0.95, sum by (le, mode) (rate(flashsale_http_request_duration_seconds_bucket{route="availability"}[30s])))', '{{mode}}']], { unit: 's' }),
  ts('Event-loop lag p99', { h: 8, w: 8, x: 16, y: 15 }, [['max by (mode) (flashsale_nodejs_eventloop_lag_p99_seconds{service="api"})', '{{mode}}']], {
    unit: 's', description: 'How late Node runs scheduled work. Seconds of lag means every request, including health checks, waits.',
  }),
  ts('Requests waiting for a Postgres connection', { h: 8, w: 8, x: 0, y: 23 }, [['max by (mode) (flashsale_db_pool_waiting{service="api"})', '{{mode}}']], {
    description: 'Naive: unbounded pool queue with no timeout. Resilient: small pool, 1 s acquire timeout, then a fast 503.',
  }),
  ts('Load shed by priority (resilient)', { h: 8, w: 8, x: 8, y: 23 }, [['sum by (priority) (rate(flashsale_requests_shed_total[30s]))', '{{priority}}']], {
    unit: 'reqps', stack: true, description: 'Deliberate 503 + Retry-After. Browsing goes first; payment webhooks last.',
  }),
  ts('Resident memory', { h: 8, w: 8, x: 16, y: 23 }, [['max by (mode) (flashsale_process_resident_memory_bytes{service="api"})', '{{mode}}']], { unit: 'bytes' }),

  row('Waiting room, holds and payments (resilient)', 31),
  ts('Waiting room', { h: 8, w: 8, x: 0, y: 32 }, [
    ['flashsale_waiting_room_depth', 'in line'],
    ['flashsale_waiting_room_active', 'shopping now'],
    ['flashsale_availability_hint_size', 'seats left'],
  ]),
  ts('Admissions / s', { h: 8, w: 8, x: 8, y: 32 }, [['sum(rate(flashsale_waiting_room_admitted_total[30s]))', 'admitted']], { unit: 'reqps' }),
  ts('Hold attempts by result', { h: 8, w: 8, x: 16, y: 32 }, [['sum by (result) (rate(flashsale_holds_total[30s]))', '{{result}}']], { unit: 'reqps', stack: true }),
  ts('Payment events applied by result', { h: 8, w: 12, x: 0, y: 40 }, [['sum by (result) (rate(flashsale_payment_events_processed_total[30s]))', '{{result}}']], {
    unit: 'reqps', stack: true, description: '"duplicate" is a redelivered webhook recognised and skipped.',
  }),
  ts('Payment queue backlog', { h: 8, w: 12, x: 12, y: 40 }, [['flashsale_payment_stream_pending', 'unacknowledged']]),

  row('Load generator (k6)', 48),
  ts('Virtual users', { h: 8, w: 12, x: 0, y: 49 }, [['sum by (testid) (k6_vus)', '{{testid}}']]),
  ts('k6 requests / s by status', { h: 8, w: 12, x: 12, y: 49 }, [['sum by (testid, status) (rate(k6_http_reqs_total[30s]))', '{{testid}} {{status}}']], { unit: 'reqps' }),
];

const dash = {
  uid: 'flash-sale', title: 'Flash sale: naive vs resilient', tags: ['flash-sale'], timezone: 'browser',
  schemaVersion: 41, version: 1, refresh: '5s', time: { from: 'now-15m', to: 'now' },
  annotations: { list: [] }, templating: { list: [] }, panels,
};
writeFileSync(new URL('./dashboards/flash-sale.json', import.meta.url), JSON.stringify(dash, null, 2) + '\n');
console.log(panels.length, 'panels');
