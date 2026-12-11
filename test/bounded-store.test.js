import test from 'node:test';
import assert from 'node:assert/strict';
import { BoundedStore } from '../src/bounded-store.js';

test('BoundedStore enforces a hard capacity and evicts oldest entries FIFO', () => {
  const store = new BoundedStore(3, 'test');
  store.set('a', 1).set('b', 2).set('c', 3);
  assert.equal(store.size, 3);
  store.set('d', 4);
  assert.equal(store.size, 3);
  assert.equal(store.has('a'), false);
  assert.equal(store.get('d'), 4);
  assert.equal(store.evictions, 1);
});

test('BoundedStore rejects non-positive capacities', () => {
  assert.throws(() => new BoundedStore(0), /positive integer/);
});

test('updating an existing key does not grow the store', () => {
  const store = new BoundedStore(2);
  store.set('a', 1);
  store.set('a', 2);
  assert.equal(store.size, 1);
  assert.equal(store.get('a'), 2);
});
