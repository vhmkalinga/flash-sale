// Prints the correctness scoreboard straight from Postgres.
//   docker compose run --rm worker node src/scoreboard.js

import { loadConfig } from './config.js';
import { createPool } from './db.js';
import { audit } from './audit.js';

const config = loadConfig({ ...process.env, MODE: 'resilient' });
const pool = createPool(config, { max: 2 });
const a = await audit(pool);
await pool.end();

const row = (label, n, r) => `${label.padEnd(20)}${String(n).padStart(10)}${String(r).padStart(12)}`;
console.log(
  [
    '',
    row('', 'naive', 'resilient'),
    row('seats sold', a.naive.sold, a.resilient.sold),
    row('oversold seats', a.naive.oversold, a.resilient.oversold),
    row('duplicate charges', a.naive.duplicateCharges, a.resilient.duplicateCharges),
    row('awaiting payment', a.naive.pending, a.resilient.pending),
    row('refunds flagged', '-', a.refundsDue),
    '',
  ].join('\n'),
);
