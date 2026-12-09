import { keys, defineScripts } from './redisStore.js';
import { sign, verify } from './tokens.js';

// A ticket-number waiting room. Joining is one INCR; checking your place is two
// GETs. A single leader (per tick, via a short Redis lock) raises the
// "admitted up to" mark at a fixed rate, capped by how many shoppers are
// already inside, so the booking path sees a steady flow instead of a cliff.

export class WaitingRoom {
  constructor({ redis, config, metrics }) {
    this.redis = defineScripts(redis);
    this.config = config;
    this.metrics = metrics;
    this.e = config.eventId;
  }

  async isSoldOut() {
    return Number(await this.redis.scard(keys.avail(this.e))) === 0;
  }

  async join(userId) {
    if (await this.isSoldOut()) return { state: 'sold_out' };
    const n = Number(await this.redis.incr(keys.seq(this.e)));
    this.metrics?.queueJoins.inc();
    const ticket = sign(this.config.tokenSecret, { t: 'ticket', e: this.e, u: userId, n });
    const admitted = Number((await this.redis.get(keys.admitted(this.e))) ?? 0);
    return { state: 'waiting', ticket, position: Math.max(1, n - admitted), poll_after_ms: this.pollAfter(n - admitted) };
  }

  async status(ticketToken, { now = Date.now() } = {}) {
    const t = verify(this.config.tokenSecret, ticketToken, { now });
    if (!t || t.t !== 'ticket' || t.e !== this.e) return { state: 'invalid' };
    const admitted = Number((await this.redis.get(keys.admitted(this.e))) ?? 0);
    if (t.n > admitted) {
      if (await this.isSoldOut()) return { state: 'sold_out' };
      const ahead = t.n - admitted;
      return { state: 'waiting', position: ahead, poll_after_ms: this.pollAfter(ahead) };
    }
    // NX: polling again does not extend a shopper's session.
    await this.redis.zadd(keys.active(this.e), 'NX', now + this.config.activeSessionTtlMs, t.u);
    const access = sign(this.config.tokenSecret, {
      t: 'access',
      e: this.e,
      u: t.u,
      exp: now + this.config.accessTokenTtlMs,
    });
    return { state: 'admitted', access_token: access };
  }

  verifyAccess(token, { now = Date.now() } = {}) {
    const a = verify(this.config.tokenSecret, token, { now });
    return a && a.t === 'access' && a.e === this.e ? a : null;
  }

  async leave(userId) {
    await this.redis.zrem(keys.active(this.e), userId);
  }

  // Far back in the line, poll rarely; near the front, poll often. Jitter
  // keeps ten thousand clients from polling in lockstep.
  pollAfter(ahead) {
    const perSecond = this.config.admitPerSecond;
    const eta = (ahead / perSecond) * 1000;
    const base = Math.min(10_000, Math.max(1000, eta / 3));
    return Math.round(base * (0.8 + Math.random() * 0.4));
  }

  async tick({ now = Date.now() } = {}) {
    const { admitTickMs, admitPerSecond, maxActiveShoppers } = this.config;
    const won = await this.redis.set(keys.admitLock(this.e), '1', 'PX', Math.max(10, admitTickMs - 50), 'NX');
    if (!won) return null;
    if (await this.isSoldOut()) return { admitted: 0, waiting: null, active: null };
    const allowance = Math.max(1, Math.round((admitPerSecond * admitTickMs) / 1000));
    const [n, waiting, active] = (
      await this.redis.fsAdmit(keys.seq(this.e), keys.admitted(this.e), keys.active(this.e), now, allowance, maxActiveShoppers)
    ).map(Number);
    if (n > 0) this.metrics?.admitted.inc(n);
    return { admitted: n, waiting, active };
  }

  start() {
    this.timer = setInterval(() => {
      this.tick().catch((err) => console.error(JSON.stringify({ msg: 'admit tick failed', err: err.message })));
    }, this.config.admitTickMs);
    this.timer.unref();
  }

  stop() {
    clearInterval(this.timer);
  }
}
