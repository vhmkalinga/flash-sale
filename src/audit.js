// The scoreboard for the demo: counted straight from Postgres, so neither
// build can flatter itself.

const OVERSOLD = (table) => `SELECT count(*)::int AS n FROM (
  SELECT seat_id, count(*) AS c FROM ${table} WHERE status = 'confirmed' GROUP BY seat_id) x WHERE x.c > 1`;

// Extra applications of a provider event beyond the first.
const DUPLICATES = (table) => `SELECT coalesce(sum(c - 1), 0)::int AS n FROM (
  SELECT provider_event_id, count(*) AS c FROM ${table} GROUP BY provider_event_id) x WHERE x.c > 1`;

export async function audit(pool) {
  const one = async (sql) => Number((await pool.query(sql)).rows[0].n);
  const count = (table, status) => one(`SELECT count(*)::int AS n FROM ${table} WHERE status = '${status}'`);
  const [
    oversoldNaive, oversoldResilient, dupNaive, dupResilient,
    soldNaive, soldResilient, pendingNaive, pendingResilient, refundRequired, doublePaid,
  ] = await Promise.all([
    one(OVERSOLD('naive_bookings')),
    one(OVERSOLD('bookings')),
    one(DUPLICATES('naive_payments')),
    one(DUPLICATES('payment_events')),
    count('naive_bookings', 'confirmed'),
    count('bookings', 'confirmed'),
    count('naive_bookings', 'pending'),
    count('bookings', 'pending'),
    count('bookings', 'refund_required'),
    one(`SELECT count(*)::int AS n FROM payment_events WHERE result = 'double_payment_refund'`),
  ]);
  return {
    naive: { oversold: oversoldNaive, duplicateCharges: dupNaive, sold: soldNaive, pending: pendingNaive },
    resilient: { oversold: oversoldResilient, duplicateCharges: dupResilient, sold: soldResilient, pending: pendingResilient },
    refundsDue: refundRequired + doublePaid,
  };
}
