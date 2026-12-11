export class FakeClock {
  constructor(start = 0) {
    this.t = start;
  }

  now() {
    return this.t;
  }

  advance(ms) {
    this.t += ms;
    return this.t;
  }
}

export class RealClock {
  now() {
    return globalThis.performance.now();
  }
}
