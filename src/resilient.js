import { randomUUID } from 'node:crypto';
import { Holds } from './redisStore.js';
import { isUniqueViolation, seatIdsForEvent } from './db.js';

// The booking path that survives a stampede.
//
// Hold a seat:   Redis lock (fast, absorbs contention) -> Postgres row (truth).
// Pay:           webhook -> queue -> worker applies it once per provider event id.
// Expire:        Redis TTL frees the lock; a sweeper frees the row and the hint.
//
// Redis can lose a key (restart, failover) and nothing breaks: Postgres's
// partial unique index still refuses a second live booking for the seat.

async function inTx(pool, fn) {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const out = await fn(client);
    await client.query('COMMIT');
    return out;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

export class ResilientBooking {
  constructor({ pool, redis, config, metrics, waitingRoom }) {
    this.pool = pool;
    this.config = config;
    this.metrics = metrics;
    this.waitingRoom = waitingRoom;
    this.holds = new Holds(redis, config.eventId);
    this.e = config.eventId;
  }

  seatInEvent(seatId) {
    const base = this.e * 1_000_000;
    return Number.isInteger(seatId) && seatId > base && seatId <= base + this.config.seatCount;
  }

  // Browsing never touches Postgres: a random sample from the Redis hint.
  async availability() {
    return { status: 200, body: await this.holds.sample(20) };
  }

  async hold({ userId, seatId }) {
    if (!this.seatInEvent(seatId)) return { status: 404, body: { error: 'seat_not_found' } };
    const bookingId = randomUUID();
    const ttlMs = this.config.holdTtlMs;
    const claim = await this.holds.acquire({ seatId, userId, bookingId, ttlMs });
    if (claim !== 'acquired') {
      this.metrics?.holds.inc({ result: claim });
      return { status: 409, body: { error: claim } };
    }

    const now = new Date();
    const expiresAt = new Date(now.getTime() + ttlMs);
    try {
      const row = await inTx(this.pool, async (c) => {
        // A lapsed hold from someone else may still be 'pending' if the sweeper
        // has not reached it; retire it so the unique index lets us in.
        await c.query(
          `UPDATE bookings SET status = 'expired', updated_at = $2
            WHERE seat_id = $1 AND status = 'pending' AND hold_expires_at < $2`,
          [seatId, now],
        );
        const { rows } = await c.query(
          `INSERT INTO bookings (id, event_id, seat_id, user_id, status, price_cents, hold_expires_at)
           SELECT $1::uuid, event_id, id, $3::text, 'pending', price_cents, $4::timestamptz FROM seats WHERE id = $2 AND event_id = $5
           RETURNING price_cents`,
          [bookingId, seatId, userId, expiresAt, this.e],
        );
        return rows[0];
      });
      if (!row) {
        await this.holds.release({ seatId, userId, bookingId, returnToPool: false });
        return { status: 404, body: { error: 'seat_not_found' } };
      }
      this.metrics?.holds.inc({ result: 'acquired' });
      return {
        status: 201,
        body: {
          booking_id: bookingId,
          seat_id: seatId,
          status: 'pending',
          price_cents: Number(row.price_cents),
          hold_expires_at: expiresAt.toISOString(),
        },
      };
    } catch (err) {
      if (isUniqueViolation(err)) {
        // Redis had no lock but Postgres has a live booking: Redis lost state.
        // Drop our claim and keep the seat out of the browse hint.
        await this.holds.release({ seatId, userId, bookingId, returnToPool: false }).catch(() => {});
        this.metrics?.holds.inc({ result: 'db_conflict' });
        return { status: 409, body: { error: 'seat_taken' } };
      }
      await this.holds.release({ seatId, userId, bookingId }).catch(() => {});
      this.metrics?.holds.inc({ result: 'error' });
      throw err;
    }
  }

  async getBooking({ bookingId, userId }) {
    const { rows } = await this.pool.query(
      `SELECT id, seat_id, status, price_cents, hold_expires_at FROM bookings WHERE id = $1 AND user_id = $2`,
      [bookingId, userId],
    );
    if (!rows[0]) return { status: 404, body: { error: 'booking_not_found' } };
    const b = rows[0];
    return {
      status: 200,
      body: {
        booking_id: b.id,
        seat_id: Number(b.seat_id),
        status: b.status,
        price_cents: Number(b.price_cents),
        hold_expires_at: new Date(b.hold_expires_at).toISOString(),
      },
    };
  }

  // Applies one payment-provider event. Safe to call any number of times with
  // the same event: the payment_events primary key makes the second call a no-op.
  async processPaymentEvent(evt) {
    const outcome = await inTx(this.pool, async (c) => {
      const ins = await c.query(
        `INSERT INTO payment_events (provider_event_id, booking_id, outcome, amount_cents, result)
         VALUES ($1, $2, $3, $4, 'processing') ON CONFLICT DO NOTHING
         RETURNING provider_event_id`,
        [evt.id, evt.booking_id, evt.outcome, evt.amount_cents],
      );
      if (ins.rowCount === 0) return { result: 'duplicate' };

      const { rows } = await c.query(
        `SELECT id, seat_id, user_id, status, price_cents FROM bookings WHERE id = $1 FOR UPDATE`,
        [evt.booking_id],
      );
      const b = rows[0];
      let result;
      let next = null;
      if (!b) result = 'unknown_booking';
      else if (evt.outcome === 'failed') {
        if (b.status === 'pending') [result, next] = ['payment_failed', 'failed'];
        else result = 'failure_ignored';
      } else if (Number(b.price_cents) !== evt.amount_cents) {
        result = 'amount_mismatch'; // leave the hold to expire; finance reviews the event
      } else if (b.status === 'pending') {
        // Still pending means nobody else could take the seat (the unique
        // index), even if the hold time ran out a moment ago.
        [result, next] = ['confirmed', 'confirmed'];
      } else if (b.status === 'confirmed') {
        result = 'double_payment_refund'; // a second, different payment for a paid booking
      } else {
        [result, next] = ['late_payment_refund', 'refund_required'];
      }
      if (next) await c.query(`UPDATE bookings SET status = $2, updated_at = now() WHERE id = $1`, [b.id, next]);
      await c.query(`UPDATE payment_events SET result = $2 WHERE provider_event_id = $1`, [evt.id, result]);
      return { result, booking: b && { id: b.id, seatId: Number(b.seat_id), userId: b.user_id } };
    });

    // Redis follow-up after commit. If this fails the sweeper and reconciler
    // repair it; the database already has the right answer.
    const b = outcome.booking;
    if (outcome.result === 'confirmed') {
      await this.holds.markSold({ seatId: b.seatId, userId: b.userId, bookingId: b.id });
      await this.waitingRoom?.leave(b.userId);
    } else if (outcome.result === 'payment_failed') {
      await this.holds.release({ seatId: b.seatId, userId: b.userId, bookingId: b.id });
    }
    this.metrics?.paymentsProcessed.inc({ result: outcome.result });
    return outcome;
  }

  async expireStaleHolds({ now = new Date(), graceMs = 5000, batch = 500 } = {}) {
    const cutoff = new Date(now.getTime() - graceMs);
    const { rows } = await this.pool.query(
      `UPDATE bookings SET status = 'expired', updated_at = $2
        WHERE id IN (SELECT id FROM bookings WHERE status = 'pending' AND hold_expires_at < $1
                     ORDER BY hold_expires_at LIMIT ${Number(batch)})
          AND status = 'pending'
        RETURNING id, seat_id, user_id`,
      [cutoff, now],
    );
    for (const r of rows) {
      await this.holds.release({ seatId: Number(r.seat_id), userId: r.user_id, bookingId: r.id });
      await this.waitingRoom?.leave(r.user_id);
    }
    if (rows.length) this.metrics?.holdsExpired.inc(rows.length);
    return rows.length;
  }

  async reconcileAvailability() {
    this.allSeats ??= await seatIdsForEvent(this.pool, this.e);
    const { rows } = await this.pool.query(
      `SELECT seat_id FROM bookings WHERE event_id = $1 AND status IN ('pending', 'confirmed')`,
      [this.e],
    );
    return this.holds.reconcile(this.allSeats, rows.map((r) => Number(r.seat_id)));
  }
}
