import { monitorEventLoopDelay } from 'node:perf_hooks';

// Admission control for one process. Each priority may use only part of the
// in-flight budget, so when the box is saturated cheap browsing traffic is
// turned away first and payment webhooks last. Event-loop lag is the second
// signal: if the loop is already late, more work only makes every request slower.

const SHARE = { critical: 1, high: 0.85, normal: 0.6 };

export class LoadShedder {
  constructor({ maxInflight, lagShedMs, sampleMs = 1000, lagSource } = {}) {
    this.maxInflight = maxInflight;
    this.lagShedMs = lagShedMs;
    this.inflight = 0;
    this.lagMs = 0;
    this.lagSource = lagSource; // tests inject a function; production uses the histogram
    if (!lagSource) {
      this.histogram = monitorEventLoopDelay({ resolution: 10 });
      this.histogram.enable();
      this.timer = setInterval(() => {
        this.lagMs = this.histogram.percentile(99) / 1e6;
        this.histogram.reset();
      }, sampleMs);
      this.timer.unref();
    }
  }

  currentLagMs() {
    return this.lagSource ? this.lagSource() : this.lagMs;
  }

  // Returns a release function, or null when the request should be shed.
  tryAcquire(priority) {
    const share = SHARE[priority] ?? SHARE.normal;
    if (this.inflight >= Math.floor(this.maxInflight * share)) return null;
    const lag = this.currentLagMs();
    if (priority === 'normal' && lag > this.lagShedMs) return null;
    if (priority === 'high' && lag > this.lagShedMs * 2) return null;
    this.inflight++;
    let released = false;
    return () => {
      if (!released) {
        released = true;
        this.inflight--;
      }
    };
  }

  close() {
    if (this.timer) clearInterval(this.timer);
    this.histogram?.disable();
  }
}
