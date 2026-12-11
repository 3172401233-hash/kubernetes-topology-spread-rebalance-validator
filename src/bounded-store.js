export class BoundedStore {
  constructor(capacity, name = 'store') {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new Error(`BoundedStore capacity must be a positive integer, got ${capacity}`);
    }
    this.capacity = capacity;
    this.name = name;
    this.map = new Map();
    this.evictions = 0;
    this.rejections = 0;
  }

  get size() {
    return this.map.size;
  }

  has(key) {
    return this.map.has(key);
  }

  get(key) {
    return this.map.get(key);
  }

  set(key, value) {
    if (!this.map.has(key) && this.map.size >= this.capacity) {
      const oldestKey = this.map.keys().next().value;
      this.map.delete(oldestKey);
      this.evictions += 1;
    }
    this.map.set(key, value);
    return this;
  }

  delete(key) {
    return this.map.delete(key);
  }

  keys() {
    return this.map.keys();
  }

  values() {
    return this.map.values();
  }

  entries() {
    return this.map.entries();
  }

  clear() {
    this.map.clear();
  }
}
