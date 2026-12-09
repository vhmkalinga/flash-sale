import { randomUUID } from 'node:crypto';

// The version most teams ship first. Each line looks reasonable; under a
// stampede it double-books (check-then-insert race), double-charges
// (webhooks are not idempotent), and melts (every browse hits Postgres,
// with a pool that waits forever for a connection).

export class NaiveBooking {
  constructor({ pool, config }) {
    this.pool = pool;
    this.config = config;
    this.e = config.eventId;
  }

  async availability() {
    const free = `FROM seats s
      LEFT JOIN naive_bookings b ON b.seat_id = s.id AND b.status IN ('pending', 'confirmed')
      WHERE s.event_id = $1 AND b.id IS NULL`;
    const [sample, count] = await Promise.all([
      this.pool.query(`SELECT s.id ${free} ORDER BY random() LIMIT 20`, [this.e]),
      this.pool.query(`SELECT count(*)::int AS n ${free}`, [this.e]),
    ]);
    return { status: 200, body: { available: Number(count.rows[0].n), seats: sample.rows.map((r) => Number(r.id)) } };
  }

  async hold({ userId, seatId }) {
    const seat = await this.pool.query(`SELECT price_cents FROM seats WHERE id = $1 AND event_id = $2`, [seatId, this.e]);
    if (!seat.rows[0]) return { status: 404, body: { error: 'seat_not_found' } };
    // The race: two requests both see "free" here, then both insert below.
    const taken = await this.pool.query(
      `SELECT 1 FROM naive_bookings WHERE seat_id = $1 AND status IN ('pending', 'confirmed') LIMIT 1`,
      [seatId],
    );
    if (taken.rows.length) return { status: 409, body: { error: 'seat_taken' } };
    const id = randomUUID();
    const price = Number(seat.rows[0].price_cents);
    await this.pool.query(
      `INSERT INTO naive_bookings (id, event_id, seat_id, user_id, status, price_cents) VALUES ($1, $2, $3, $4, 'pending', $5)`,
      [id, this.e, seatId, userId, price],
    );
    return { status: 201, body: { booking_id: id, seat_id: seatId, status: 'pending', price_cents: price } };
  }

  async getBooking({ bookingId, userId }) {
    const { rows } = await this.pool.query(
      `SELECT id, seat_id, status, price_cents FROM naive_bookings WHERE id = $1 AND user_id = $2`,
      [bookingId, userId],
    );
    if (!rows[0]) return { status: 404, body: { error: 'booking_not_found' } };
    const b = rows[0];
    return { status: 200, body: { booking_id: b.id, seat_id: Number(b.seat_id), status: b.status, price_cents: Number(b.price_cents) } };
  }

  // Applied inline, once per delivery. A provider that retries (they all do)
  // records the charge again.
  async applyPayment(evt) {
    await this.pool.query(
      `INSERT INTO naive_payments (provider_event_id, booking_id, amount_cents) VALUES ($1, $2, $3)`,
      [evt.id, evt.booking_id, evt.amount_cents],
    );
    const status = evt.outcome === 'succeeded' ? 'confirmed' : 'failed';
    await this.pool.query(`UPDATE naive_bookings SET status = $2 WHERE id = $1`, [evt.booking_id, status]);
    return { status: 200, body: { ok: true } };
  }
}
