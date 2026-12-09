CREATE TABLE IF NOT EXISTS events (
  id          integer PRIMARY KEY,
  name        text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS seats (
  id           integer PRIMARY KEY,
  event_id     integer NOT NULL REFERENCES events(id),
  label        text NOT NULL,
  price_cents  integer NOT NULL
);
CREATE INDEX IF NOT EXISTS seats_by_event ON seats (event_id);

-- Resilient path. The partial unique index is the last line of defence against
-- double-booking: whatever Redis says, Postgres will not hold two live bookings
-- (pending or confirmed) for one seat.
CREATE TABLE IF NOT EXISTS bookings (
  id               uuid PRIMARY KEY,
  event_id         integer NOT NULL,
  seat_id          integer NOT NULL REFERENCES seats(id),
  user_id          text NOT NULL,
  status           text NOT NULL CHECK (status IN ('pending', 'confirmed', 'expired', 'failed', 'refund_required')),
  price_cents      integer NOT NULL,
  hold_expires_at  timestamptz NOT NULL,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS bookings_one_live_per_seat ON bookings (seat_id) WHERE status IN ('pending', 'confirmed');
CREATE INDEX IF NOT EXISTS bookings_pending_by_expiry ON bookings (hold_expires_at) WHERE status = 'pending';

-- One row per provider event id: a redelivered webhook hits the primary key
-- and is recognised as a duplicate inside the same transaction.
CREATE TABLE IF NOT EXISTS payment_events (
  provider_event_id  text PRIMARY KEY,
  booking_id         uuid NOT NULL,
  outcome            text NOT NULL,
  amount_cents       integer NOT NULL,
  result             text NOT NULL,
  received_at        timestamptz NOT NULL DEFAULT now()
);

-- Naive path: the same shape a first draft would ship, indexed for speed but
-- with no constraint that stops a race or a redelivered webhook.
CREATE TABLE IF NOT EXISTS naive_bookings (
  id           uuid PRIMARY KEY,
  event_id     integer NOT NULL,
  seat_id      integer NOT NULL,
  user_id      text NOT NULL,
  status       text NOT NULL,
  price_cents  integer NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS naive_bookings_by_seat ON naive_bookings (seat_id);

CREATE TABLE IF NOT EXISTS naive_payments (
  id                 bigserial PRIMARY KEY,
  provider_event_id  text NOT NULL,
  booking_id         uuid NOT NULL,
  amount_cents       integer NOT NULL,
  received_at        timestamptz NOT NULL DEFAULT now()
);
