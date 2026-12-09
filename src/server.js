import http from 'node:http';
import Redis from 'ioredis';
import { loadConfig } from './config.js';
import { createPool } from './db.js';
import { createMetrics } from './metrics.js';
import { createApp } from './app.js';
import { NaiveBooking } from './naive.js';
import { ResilientBooking } from './resilient.js';
import { WaitingRoom } from './waitingRoom.js';
import { LoadShedder } from './shedder.js';
import { RedisStreamQueue } from './paymentQueue.js';

const config = loadConfig();
const metrics = createMetrics({ mode: config.mode, service: 'api' });
const pool = createPool(config);
let deps;

if (config.mode === 'resilient') {
  // Fail fast if Redis is gone instead of buffering commands without bound.
  const redis = new Redis(config.redisUrl, { maxRetriesPerRequest: 1, enableOfflineQueue: false, commandTimeout: 1000 });
  redis.on('error', (err) => console.error(JSON.stringify({ msg: 'redis error', err: err.message })));
  const waitingRoom = new WaitingRoom({ redis, config, metrics });
  waitingRoom.start();
  deps = {
    config, metrics, pool, redis, waitingRoom,
    service: new ResilientBooking({ pool, redis, config, metrics, waitingRoom }),
    queue: new RedisStreamQueue(redis),
    shedder: new LoadShedder({ maxInflight: config.maxInflight, lagShedMs: config.lagShedMs }),
  };
} else {
  deps = { config, metrics, pool, service: new NaiveBooking({ pool, config }) };
}

const server = http.createServer(createApp(deps));
if (config.mode === 'resilient') {
  server.requestTimeout = 15_000;
  server.headersTimeout = 10_000;
  server.keepAliveTimeout = 5_000;
}
server.listen(config.port, () => console.log(JSON.stringify({ msg: 'listening', mode: config.mode, port: config.port })));

function shutdown() {
  server.close();
  deps.waitingRoom?.stop();
  deps.shedder?.close();
  Promise.allSettled([pool.end(), deps.redis?.quit()]).then(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
