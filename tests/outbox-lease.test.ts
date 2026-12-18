import test from 'node:test';
import assert from 'node:assert/strict';
import {
  acquireLease,
  assertLeaseHeld,
  LeaseLostError,
  releaseLease,
  renewLease,
} from '../src/lib/pg-lease';
import {
  fencedOutboxStore,
  RECOVERY_LEASE_NAME,
  recoverInFlight,
  startOutboxWorker,
  withRecoveryLease,
} from '../src/services/stellar/outbox';
import { fakeLeaseDb, memoryStore } from './helpers/memory-outbox';

test('acquireLease on an empty table returns token 1n; a second holder gets null while live', async () => {
  const db = fakeLeaseDb(1_000_000);
  const first = await acquireLease('outbox:recover', 'pod-a', 30_000, db);
  assert.ok(first);
  assert.equal(first.token, 1n);

  const second = await acquireLease('outbox:recover', 'pod-b', 30_000, db);
  assert.equal(second, null);
});

test('after expiry, takeover returns token 2n', async () => {
  const db = fakeLeaseDb(1_000_000);
  const first = await acquireLease('outbox:recover', 'pod-a', 10_000, db);
  assert.equal(first?.token, 1n);

  db.nowMs += 15_000;
  const second = await acquireLease('outbox:recover', 'pod-b', 10_000, db);
  assert.ok(second);
  assert.equal(second.token, 2n);
  assert.equal(second.holder, 'pod-b');
});

test('renewLease with a stale token returns false and does not extend the successor', async () => {
  const db = fakeLeaseDb(1_000_000);
  const first = await acquireLease('outbox:recover', 'pod-a', 10_000, db);
  assert.ok(first);

  db.nowMs += 15_000;
  const second = await acquireLease('outbox:recover', 'pod-b', 10_000, db);
  assert.ok(second);
  const successorExpiry = db.leases.get('outbox:recover')!.expiresAtMs;

  const renewed = await renewLease(first, db);
  assert.equal(renewed, false);
  assert.equal(db.leases.get('outbox:recover')!.expiresAtMs, successorExpiry);
});

test('releaseLease with a stale token does not release the successor lease', async () => {
  const db = fakeLeaseDb(1_000_000);
  const first = await acquireLease('outbox:recover', 'pod-a', 10_000, db);
  assert.ok(first);

  db.nowMs += 15_000;
  const second = await acquireLease('outbox:recover', 'pod-b', 10_000, db);
  assert.ok(second);

  const released = await releaseLease(first, db);
  assert.equal(released, false);
  await assertLeaseHeld(db, second);
});

test('fenced transition with a stale token throws LeaseLostError and leaves row unchanged', async () => {
  const db = fakeLeaseDb(1_000_000);
  const store = memoryStore();
  const row = store.seed({ kind: 'trade.buy', status: 'SUBMITTED', hash: 'aa'.repeat(32) });

  const first = await acquireLease('outbox:recover', 'pod-a', 10_000, db);
  assert.ok(first);

  db.nowMs += 15_000;
  const second = await acquireLease('outbox:recover', 'pod-b', 10_000, db);
  assert.ok(second);

  const fenced = fencedOutboxStore(store, first, async (_tx, lease) => assertLeaseHeld(db, lease));
  await assert.rejects(
    () => fenced.transition(row.id, ['SUBMITTED'], 'SUCCESS', { landedHash: row.hash }),
    (err: unknown) => err instanceof LeaseLostError && err.code === 'OUTBOX_LEASE_LOST',
  );
  assert.equal(store.rows.get(row.id)!.status, 'SUBMITTED');
  assert.equal(store.history.length, 0);
});

test('two concurrent withRecoveryLease calls: exactly one runs and the other skips', async () => {
  const db = fakeLeaseDb(1_000_000);
  const store = memoryStore();
  store.seed({ kind: 'trade.buy', status: 'BUILT', updatedAt: new Date(0) });

  let runs = 0;
  let releaseGate!: () => void;
  const gate = new Promise<void>((r) => { releaseGate = r; });

  const p1 = withRecoveryLease(async (lease) => {
    runs++;
    await gate;
    await recoverInFlight({
      store,
      lease,
      leaseAssert: async (_tx, l) => assertLeaseHeld(db, l),
      now: () => 1_800_000_100,
    });
  }, { db, ttlMs: 30_000, holder: 'worker-1' });

  // Give p1 a tick to acquire the lease and enter the gate.
  await new Promise((r) => setImmediate(r));

  const p2 = withRecoveryLease(async () => {
    runs++;
  }, { db, ttlMs: 30_000, holder: 'worker-2' });

  assert.equal(await p2, false);
  releaseGate();
  assert.equal(await p1, true);
  assert.equal(runs, 1);
});

test('Postgres error during acquire skips the pass and touches no rows', async () => {
  const db = fakeLeaseDb(1_000_000);
  db.failNext = new Error('connection refused');
  let ran = false;
  const ok = await withRecoveryLease(async () => {
    ran = true;
  }, { db, ttlMs: 30_000, holder: 'worker-err' });
  assert.equal(ok, false);
  assert.equal(ran, false);
});

test('stop function awaits release so a new worker acquires immediately without waiting TTL', async () => {
  const db = fakeLeaseDb(1_000_000);
  const store = memoryStore();
  const stop = startOutboxWorker({
    store,
    leaseDb: db,
    leaseTtlMs: 60_000,
    leaseAssert: async (_tx, l) => assertLeaseHeld(db, l),
  });

  await new Promise((r) => setTimeout(r, 30));
  await stop();

  const next = await acquireLease(RECOVERY_LEASE_NAME, 'worker-next', 60_000, db);
  assert.ok(next, 'next worker acquired immediately after stop()');
});
