import test from 'node:test';
import assert from 'node:assert/strict';
import { Keypair } from '@stellar/stellar-sdk';
import { setupTestEnv } from './helpers/env';
import { FakeRedis, fakeRpc } from './helpers/fake-redis';

setupTestEnv();

function outboxDb(rows: Array<{ source: string; status: string; sequence: string | null; maxTime: bigint | null }>) {
  return {
    chainTransaction: {
      async findMany(args: { where: { source: string; status: { in: string[] } } }) {
        return rows
          .filter(
            (r) =>
              r.source === args.where.source &&
              args.where.status.in.includes(r.status) &&
              r.sequence !== null,
          )
          .map((r) => ({ sequence: r.sequence, maxTime: r.maxTime }));
      },
    },
  } as any;
}

test('withSourceAccount resync raise adopts higher RPC sequence locally (#406)', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(10n);
  const agent = Keypair.random().publicKey();

  await withSourceAccount(
    agent,
    async (ctx) => {
      assert.equal(ctx.account.sequenceNumber(), '10');
      net.state.seq = 15n;
      await ctx.resync('bad-sequence');
      assert.equal(ctx.account.sequenceNumber(), '15');
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );

  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '15');
});

test('A/B race: A loses lock, B advances to N+1, A cannot roll back Redis (#406)', async () => {
  const { withSourceAccount, SequenceLockLost } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(100n);
  const agent = Keypair.random().publicKey();

  let staleCtx: any;
  const hold = withSourceAccount(
    agent,
    async (ctx) => {
      staleCtx = ctx;
      // Simulate A's lock expiring and being taken over by B.
      const lockKey = [...redis.store.keys()].find((k) => k.startsWith('lock:src:'))!;
      await redis.del(lockKey);
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );
  await hold;

  // B acquires and advances to 101.
  await withSourceAccount(
    agent,
    async (ctx) => {
      await ctx.advanceSequence();
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );

  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '101');

  // A's stale resync fails with SequenceLockLost and leaves Redis at 101.
  await assert.rejects(() => staleCtx.resync('bad-sequence'), SequenceLockLost);
  assert.equal(await redis.get(seqKey), '101');
});

test('send timeout reserves allocated+1 so next write builds at allocated+2 (#406)', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(50n);
  const agent = Keypair.random().publicKey();

  await withSourceAccount(
    agent,
    async (ctx) => {
      assert.equal(ctx.account.sequenceNumber(), '50');
      await ctx.reserveAllocated();
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );

  await withSourceAccount(
    agent,
    async (ctx) => {
      assert.equal(ctx.account.sequenceNumber(), '51');
      await ctx.advanceSequence();
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );

  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '52');
});

test('BAD_SEQUENCE with pending envelope in future throws SEQUENCE_DIVERGED, lowers after maxTime (#406)', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(100n, 1000);
  const agent = Keypair.random().publicKey();

  // Advance cache to 102 while RPC still reports 100.
  await withSourceAccount(
    agent,
    async (ctx) => {
      await ctx.advanceSequence(); // 101
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );
  await withSourceAccount(
    agent,
    async (ctx) => {
      await ctx.advanceSequence(); // 102
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb([]) } },
  );

  const pending = [{ source: agent, status: 'PENDING', sequence: '101', maxTime: 1050n }];

  // While ledger closeTime (1000) <= maxTime (1050), lowering is blocked.
  await assert.rejects(
    withSourceAccount(
      agent,
      async (ctx) => {
        await ctx.resync('bad-sequence');
      },
      { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb(pending) } },
    ),
    (err: any) => err.code === 'SEQUENCE_DIVERGED',
  );

  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '102');

  // Once ledger closeTime passes maxTime, resync lowers the cache to RPC (100).
  net.state.closeTime = 1051;
  await withSourceAccount(
    agent,
    async (ctx) => {
      await ctx.resync('bad-sequence');
      assert.equal(ctx.account.sequenceNumber(), '100');
    },
    { deps: { rpc: net.rpc, redis: redis as any, db: outboxDb(pending) } },
  );
  assert.equal(await redis.get(seqKey), '100');
});

test('proveNoPendingAbove handles 2^63 sequences accurately (#406)', async () => {
  const { proveNoPendingAbove } = await import('../src/services/stellar/sequence');
  const agent = Keypair.random().publicKey();
  const base = 1n << 63n;
  const db = outboxDb([
    { source: agent, status: 'PENDING', sequence: (base + 1n).toString(), maxTime: 2000n },
  ]);
  assert.equal(await proveNoPendingAbove(agent, base, 1500, db), false);
  assert.equal(await proveNoPendingAbove(agent, base + 1n, 1500, db), true);
  assert.equal(await proveNoPendingAbove(agent, base, 2001, db), true);
});
