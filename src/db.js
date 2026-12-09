import { readFile } from 'node:fs/promises';
import pg from 'pg';

const MIGRATION_LOCK = 7_210_001; // arbitrary advisory-lock key shared by every process

export function createPool(config, { max } = {}) {
  const pool = new pg.Pool({
    connectionString: config.databaseUrl,
    max: max ?? config.pgPoolMax,
    // 0 means "wait forever", which is exactly how the naive build gets stuck.
    connectionTimeoutMillis: config.pgAcquireTimeoutMs,
    statement_timeout: config.pgStatementTimeoutMs || undefined,
    idleTimeoutMillis: 30_000,
  });
  // An idle client erroring (e.g. Postgres restart) must not crash the process.
  pool.on('error', (err) => console.error(JSON.stringify({ msg: 'pg idle client error', err: err.message })));
  return pool;
}

export async function migrate(pool, { advisoryLock = true } = {}) {
  const sql = await readFile(new URL('./schema.sql', import.meta.url), 'utf8');
  const client = await pool.connect();
  try {
    // Several containers boot at once; only one runs DDL at a time.
    if (advisoryLock) await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK]);
    await client.query(sql);
  } finally {
    if (advisoryLock) await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK]).catch(() => {});
    client.release();
  }
}

export async function seed(pool, { eventId, seatCount, priceCents }) {
  await pool.query(`INSERT INTO events (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, [
    eventId,
    `Flash sale #${eventId}`,
  ]);
  // Seat ids are globally unique: event N owns ids N*1_000_000 + 1 .. + seatCount.
  const rows = [];
  for (let i = 1; i <= seatCount; i++) {
    rows.push(eventId * 1_000_000 + i, `R${Math.floor((i - 1) / 50) + 1}-${((i - 1) % 50) + 1}`);
  }
  for (let start = 0; start < rows.length; start += 2000) {
    const chunk = rows.slice(start, start + 2000);
    const values = [];
    for (let j = 0; j < chunk.length; j += 2) values.push(`($${j + 1}, ${eventId}, $${j + 2}, ${priceCents})`);
    await pool.query(
      `INSERT INTO seats (id, event_id, label, price_cents) VALUES ${values.join(',')} ON CONFLICT (id) DO NOTHING`,
      chunk,
    );
  }
}

export async function seatIdsForEvent(pool, eventId) {
  const { rows } = await pool.query('SELECT id FROM seats WHERE event_id = $1 ORDER BY id', [eventId]);
  return rows.map((r) => Number(r.id));
}

export const isUniqueViolation = (err) => err?.code === '23505';
