# Flash sale: a seat-booking system that survives a stampede

5,000 seats. 10,000 people arriving within 30 seconds. This repo has two builds
of the same booking API behind the same database:

- **naive**: what most teams ship first. Check-then-insert, synchronous webhooks,
  every page view hits Postgres.
- **resilient**: a waiting room, seat locks that expire, idempotent payments,
  and load shedding.

One k6 script runs the stampede against each build, and a Grafana dashboard
shows them side by side.

```
                 ┌──────────────── resilient API (Node) ────────────────┐
 10k shoppers ─► │ waiting room ─► access pass ─► hold seat ─► 201      │
   (k6)          │  (Redis INCR)   (HMAC token)   (Redis Lua lock      │
                 │                                 + Postgres row)      │
 payment  ─────► │ webhook ─► verify HMAC ─► Redis Stream ─► 202        │
 provider        └───────────────────────────────────┬──────────────────┘
                                                     ▼
                   worker: apply payments once · expire holds · rebuild
                           browse hint · audit both builds ─► Prometheus ─► Grafana
```

## The hard parts, and how each one is handled

### 1. No double-booking

Two layers. Either one alone would be enough for correctness; together they are
also fast.

| Layer | What it does | Why |
|---|---|---|
| **Redis lock** (`fsAcquireHold` Lua script) | `SET hold:{seat} <booking> NX PX 120000`, plus a one-hold-per-shopper key, plus removing the seat from the browse set: all in one atomic script. | Contention is resolved in memory in microseconds. 49 of 50 people racing for a seat are turned away before they touch Postgres. |
| **Postgres partial unique index** | `UNIQUE (seat_id) WHERE status IN ('pending','confirmed')` | The source of truth. If Redis restarts empty or fails over and forgets every lock, Postgres still refuses a second live booking. There's a test for exactly that. |

**Locks expire.** A hold lives for `HOLD_TTL_MS` (2 minutes). The Redis key
expires on its own. A sweeper in the worker marks lapsed `pending` rows
`expired` and puts the seat back on sale. Releasing a lock is owner-checked:
the script only deletes the key if it still holds *your* booking id, so a slow
request can't free a seat someone else has since taken.

**Edge cases the tests cover:**
- Hold lapsed but not yet swept, and a new buyer arrives: the new buyer's
  transaction retires the stale row first, then inserts.
- A payment lands after the hold lapsed: if nobody else took the seat it
  still confirms (the row was still `pending`, so the unique index guaranteed
  exclusivity). If someone did take it, the booking becomes `refund_required`,
  so the charge is flagged rather than silently kept.
- Wrong amount: recorded, and the booking is not confirmed.

### 2. Idempotent payment callbacks

Payment providers deliver webhooks *at least once*, and the k6 script delivers
every one twice on purpose.

1. The API verifies the HMAC signature, validates the event, `XADD`s it to a
   Redis Stream, and returns **202** at once. A slow database never makes the
   provider time out and retry harder.
2. The worker reads with a consumer group (at-least-once). In one transaction
   it inserts into `payment_events` keyed by the provider's event id. A
   redelivery hits that primary key, inserts nothing, and is skipped. Then
   `SELECT … FOR UPDATE` on the booking and apply the transition.
3. A message is acknowledged only after its transaction commits. If a worker
   dies mid-batch, `XAUTOCLAIM` hands its messages to another worker after 30 s.

Redis side effects (pinning the seat as sold, releasing a failed hold) happen
after commit. If they're lost, the periodic reconciler rebuilds Redis from
Postgres.

Clients get the same protection for their own retries: `POST /holds` takes an
`Idempotency-Key`. A retry replays the stored response. Reusing a key with a
different seat gets **422**. A retry while the first request is still running
gets **409**.

### 3. Virtual waiting room

- `POST /queue` is one `INCR`. It returns a signed ticket (`{user, n}`, HMAC),
  so positions can't be forged.
- `GET /queue/status` is two `GET`s, with no database. It tells the client
  when to poll again: rarely at the back of the line, often near the front,
  with ±20% jitter so 10,000 clients don't poll in lockstep.
- An admitter runs every 500 ms on whichever API instance wins a short Redis
  lock. It raises the "admitted up to" mark by `ADMIT_PER_SECOND`, capped by
  free slots (`MAX_ACTIVE_SHOPPERS` minus live sessions). Admission speeds up
  as people check out and leave.
- Admitted shoppers get a signed access pass. `POST /holds` refuses anyone
  without one, so nobody can skip the line by calling the API directly.
- Once the seats are gone, both endpoints say `sold_out` straight away. Nobody
  waits ten minutes to learn that.

### 4. Graceful degradation

- **Priority load shedding** (per process). Browsing may use 60% of the
  in-flight budget, holds 85%, and payment webhooks 100%. Event-loop lag is a
  second signal: if Node is already running late, browsing is shed first, then
  holds. Shed requests get **503 + `Retry-After`**, and k6 respects it.
- **Fail fast, not slow.** A 20-connection pool with a 1 s acquire timeout and
  a 2 s `statement_timeout`. Redis with no offline queue and a 1 s command
  timeout. When a dependency is down, the API answers 503 in about a second
  instead of hanging, and gives the seat lock back.
- **Browsing never touches Postgres.** Availability is a random sample from a
  Redis set. It's a *hint*: if it's stale, the hold fails with 409 and the
  client picks again. Correctness never depends on it.
- **Redis is configured to never evict**: `maxmemory-policy noeviction`.
  Dropping a lock under memory pressure would be a silent correctness bug.

### What the naive build gets wrong (on purpose)

- **Check-then-insert race.** `SELECT … WHERE seat_id = $1` then `INSERT`. Under
  concurrency both see "free". It double-books, and the unit test reproduces it
  in-process.
- **Webhooks applied inline, once per delivery.** Every redelivery records
  another charge.
- **Pool of 200 against Postgres's `max_connections=100`, with no acquire
  timeout.** Requests queue forever, then fail with `too many clients`.
- **Every page view is two queries against Postgres.** No waiting room, no
  shedding.

Each of these is a plausible first draft. That's the point.

## Run it

Requires Docker with about 4 GB of RAM free.

```bash
./scripts/demo.sh
```

That builds and starts everything, runs 10,000 shoppers against the naive build,
restarts it, runs them against the resilient build, and prints the scoreboard.
Open **http://localhost:3001** while it runs. The dashboard is the home page.

For a smaller machine:

```bash
VUS=2000 ./scripts/demo.sh
```

To run the steps by hand:

```bash
docker compose up -d --build --wait postgres redis worker resilient naive prometheus grafana
```

```bash
docker compose run --rm worker node src/reset.js resilient
```

```bash
docker compose run --rm k6 run -e TARGET=resilient --tag testid=resilient /scripts/stampede.js
```

```bash
docker compose run --rm worker node src/scoreboard.js
```

| URL | What |
|---|---|
| http://localhost:3001 | Grafana dashboard (anonymous access, localhost only) |
| http://localhost:9090 | Prometheus |
| http://localhost:8080 | resilient API |
| http://localhost:8081 | naive API |

### What to expect

The shape below is what the design predicts. It has not been measured yet, so record your own numbers after the first run.

| | naive | resilient |
|---|---|---|
| Oversold seats | > 0 | 0 |
| Duplicate charges | ≈ one per sale | 0 (redeliveries show as `duplicate` in "Payment events applied") |
| Server errors | climbing: pool exhaustion, `too many clients`, timeouts | ~0; overload shows up as *shed* 503s that clients retry |
| Hold latency p95 | seconds, then timeouts | tens of ms |
| Process | event-loop lag in seconds; may be OOM-killed and restart | flat |

The exact numbers depend on your machine. Both APIs get the same limit: 1 CPU
and 512 MB each.

## API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/api/events/1/queue` | header `X-User-Id`; returns `{ticket, position, poll_after_ms}` or `{state: "sold_out"}` (resilient only) |
| `GET` | `/api/events/1/queue/status` | header `X-Queue-Ticket`; returns `waiting`, `admitted` (with `access_token`) or `sold_out` |
| `GET` | `/api/events/1/availability` | `{available, seats: [20 random free seat ids]}` |
| `POST` | `/api/events/1/holds` | `{"seat_id": 1000042}`; resilient needs `Authorization: Bearer <access_token>` (naive takes `X-User-Id`); optional `Idempotency-Key` |
| `GET` | `/api/bookings/:id` | the caller's own booking only |
| `POST` | `/api/webhooks/payments` | `X-Signature: sha256=<hex HMAC of body>`; body `{id, booking_id, outcome: succeeded\|failed, amount_cents}` |
| `GET` | `/healthz`, `/readyz`, `/metrics` | |

## Configuration

| Variable | Default (resilient / naive) | |
|---|---|---|
| `MODE` | `resilient` | `resilient` or `naive` |
| `SEAT_COUNT` | 5000 | seats in event 1 |
| `HOLD_TTL_MS` | 120000 | how long a hold lasts unpaid |
| `ADMIT_PER_SECOND` | 250 | waiting-room release rate |
| `MAX_ACTIVE_SHOPPERS` | 1500 | cap on admitted, still-shopping sessions |
| `MAX_INFLIGHT` | 400 | per-process request budget for shedding |
| `LAG_SHED_MS` | 120 | event-loop p99 lag that starts shedding |
| `PG_POOL_MAX` | 20 / 200 | |
| `PG_ACQUIRE_TIMEOUT_MS` | 1000 / 0 (forever) | |
| `TOKEN_SECRET`, `WEBHOOK_SECRET` | required, ≥ 16 chars | `compose.yaml` has throwaway demo values |

## Tests

```bash
pnpm install
```

```bash
pnpm test
```

23 tests, with no Docker needed. They run the **real SQL** against
[pg-mem](https://github.com/oguimbal/pg-mem), an in-memory Postgres, and the
**real Lua scripts** against ioredis-mock. They cover: 50 concurrent shoppers
for one seat produce one winner; the naive build double-books the same race;
webhook redelivery; late, failed and mismatched payments; hold expiry; Redis
losing every lock; the waiting room's rate and capacity caps; forged tickets
and passes; shedding by priority; 503 rather than 500 when Postgres is down;
and input validation.

Two pg-mem gaps shaped the SQL slightly. Both forms are standard Postgres:
- `ON CONFLICT DO NOTHING` has no conflict target, because the primary key is
  the only unique constraint on that table.
- The audit uses a filtered subquery instead of `HAVING`.

## Layout

```
src/
  server.js        API entry point (MODE=naive|resilient)
  worker.js        payment consumer, hold sweeper, hint reconciler, auditor
  app.js           HTTP routing, auth, shedding, metrics
  resilient.js     hold / pay / expire logic for the resilient build
  naive.js         the same API, written the naive way
  waitingRoom.js   tickets, admission, access passes
  redisStore.js    Redis keys and the Lua scripts
  paymentQueue.js  webhook validation, Redis Streams queue
  idempotency.js   Idempotency-Key handling
  shedder.js       priority load shedding
  schema.sql       tables, including the partial unique index
  reset.js         reset one build's sale between runs
  scoreboard.js    oversold / duplicate-charge counts from Postgres
k6/stampede.js     the 10,000-shopper load test
grafana/           provisioned datasource + dashboard (build-dashboard.mjs regenerates it)
prometheus/        scrape config (k6 pushes via remote write)
```

## Limits and next steps

- One API instance per build, so the comparison is about design rather than
  replica count. The resilient build keeps no per-instance state: tokens are
  HMAC-signed, locks and the queue live in Redis, and the admitter elects
  itself per tick. Scaling out means adding replicas behind a load balancer.
- Redis is a single node. In production use a replicated setup. A failover
  that loses recent writes is survivable here, because Postgres has the final
  say on seats and the reconciler rebuilds the hint, but it would reset the
  waiting-room line.
- Refunds are flagged (`refund_required`, `double_payment_refund`), not
  issued. A real system would hand them to the payment provider.
- Identity is a header (`X-User-Id`), standing in for a real login session.
- "Sold out" means the browse set is empty, which includes seats that are only *held*. If holds lapse, seats come back, but people already told `sold_out` are not called back.
