// Every multi-step Redis change runs as one Lua script, so it is atomic even
// with many app instances. Keys share a {eventId} hash tag so one event's keys
// live on one slot if this ever moves to Redis Cluster.

export const keys = {
  avail: (e) => `fs:{${e}}:avail`, // set of seat ids believed free: a hint for browsing, never trusted for correctness
  hold: (e, seat) => `fs:{${e}}:hold:${seat}`, // booking id while held (TTL), "sold:<booking>" once paid (no TTL)
  userHold: (e, user) => `fs:{${e}}:userhold:${user}`, // one live hold per shopper
  seq: (e) => `fs:{${e}}:q:seq`, // last ticket number handed out
  admitted: (e) => `fs:{${e}}:q:admitted`, // tickets <= this may enter
  active: (e) => `fs:{${e}}:q:active`, // zset user -> session expiry (ms)
  admitLock: (e) => `fs:{${e}}:q:lock`,
  idem: (user, key) => `fs:idem:${user}:${key}`,
  paymentStream: 'fs:payments',
};

const SCRIPTS = {
  // KEYS: hold, userHold, avail   ARGV: bookingId, ttlMs, seatId
  // Returns 1 acquired, 0 seat already held/sold, -1 shopper already holds a seat.
  fsAcquireHold: {
    numberOfKeys: 3,
    lua: `
if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
if not redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then return 0 end
redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2])
redis.call('SREM', KEYS[3], ARGV[3])
return 1`,
  },
  // KEYS: hold, userHold, avail   ARGV: bookingId, seatId, returnToPool ('1' | '0')
  // Drops this booking's hold. The seat goes back in the browse hint only if
  // this booking owned it or nobody does any more (the TTL already lapsed);
  // a seat someone else now holds is never touched.
  fsReleaseHold: {
    numberOfKeys: 3,
    lua: `
local cur = redis.call('GET', KEYS[1])
local freed = 0
if cur == ARGV[1] then redis.call('DEL', KEYS[1]) end
if cur == ARGV[1] or not cur then
  if ARGV[3] == '1' then redis.call('SADD', KEYS[3], ARGV[2]); freed = 1
  else redis.call('SREM', KEYS[3], ARGV[2]) end
end
if redis.call('GET', KEYS[2]) == ARGV[1] then redis.call('DEL', KEYS[2]) end
return freed`,
  },
  // KEYS: hold, userHold, avail   ARGV: bookingId, seatId
  // Called once Postgres says the seat is sold: pin it without a TTL.
  fsMarkSold: {
    numberOfKeys: 3,
    lua: `
redis.call('SET', KEYS[1], 'sold:' .. ARGV[1])
redis.call('SREM', KEYS[3], ARGV[2])
if redis.call('GET', KEYS[2]) == ARGV[1] then redis.call('DEL', KEYS[2]) end
return 1`,
  },
  // KEYS: seq, admitted, active   ARGV: nowMs, allowance, maxActive
  // Lets in up to \`allowance\` more tickets, but never more than the free
  // shopping slots, and never past the last ticket issued.
  fsAdmit: {
    numberOfKeys: 3,
    lua: `
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', ARGV[1])
local active = redis.call('ZCARD', KEYS[3])
local seq = tonumber(redis.call('GET', KEYS[1]) or '0')
local admitted = tonumber(redis.call('GET', KEYS[2]) or '0')
local n = math.min(tonumber(ARGV[2]), tonumber(ARGV[3]) - active, seq - admitted)
if n > 0 then redis.call('INCRBY', KEYS[2], n) else n = 0 end
return {n, seq - admitted - n, active}`,
  },
};

export function defineScripts(redis) {
  for (const [name, def] of Object.entries(SCRIPTS)) {
    if (typeof redis[name] !== 'function') redis.defineCommand(name, def);
  }
  return redis;
}

export class Holds {
  constructor(redis, eventId) {
    this.redis = defineScripts(redis);
    this.eventId = eventId;
  }

  #k(seatId, userId) {
    const e = this.eventId;
    return [keys.hold(e, seatId), keys.userHold(e, userId), keys.avail(e)];
  }

  async acquire({ seatId, userId, bookingId, ttlMs }) {
    const r = Number(await this.redis.fsAcquireHold(...this.#k(seatId, userId), bookingId, ttlMs, seatId));
    return r === 1 ? 'acquired' : r === -1 ? 'user_has_hold' : 'seat_taken';
  }

  // returnToPool=false is for "Postgres says someone else has this seat":
  // drop our claim without advertising the seat as free.
  async release({ seatId, userId, bookingId, returnToPool = true }) {
    const flag = returnToPool ? '1' : '0';
    return Number(await this.redis.fsReleaseHold(...this.#k(seatId, userId), bookingId, seatId, flag)) === 1;
  }

  async markSold({ seatId, userId, bookingId }) {
    await this.redis.fsMarkSold(...this.#k(seatId, userId), bookingId, seatId);
  }

  async sample(n) {
    const e = this.eventId;
    const [ids, count] = await Promise.all([
      this.redis.srandmember(keys.avail(e), n),
      this.redis.scard(keys.avail(e)),
    ]);
    return { available: Number(count), seats: ids.map(Number) };
  }

  // Rebuilds the browse hint from the source of truth: Postgres for sold and
  // pending seats, Redis for live hold keys. Safe to run at any time.
  async reconcile(allSeatIds, liveSeatIds) {
    const e = this.eventId;
    const live = new Set(liveSeatIds.map(Number));
    const candidates = allSeatIds.filter((id) => !live.has(id));
    const free = [];
    for (let i = 0; i < candidates.length; i += 500) {
      const batch = candidates.slice(i, i + 500);
      const held = await this.redis.pipeline(batch.map((id) => ['exists', keys.hold(e, id)])).exec();
      batch.forEach((id, j) => {
        if (Number(held[j][1]) === 0) free.push(id);
      });
    }
    // A hold taken between the EXISTS check and SADD leaves a stale hint; the
    // next hold attempt on it gets 409 and the client simply picks again.
    const freeSet = new Set(free);
    const taken = allSeatIds.filter((id) => !freeSet.has(id));
    const p = this.redis.pipeline();
    if (free.length) p.sadd(keys.avail(e), ...free);
    for (let i = 0; i < taken.length; i += 1000) p.srem(keys.avail(e), ...taken.slice(i, i + 1000));
    await p.exec();
    return { free: free.length, taken: taken.length };
  }
}
