import test from 'node:test';
import assert from 'node:assert/strict';
import { Account, Keypair } from '@stellar/stellar-sdk';
import { setupTestEnv } from './helpers/env';
import { FakeRedis, fakeRpc } from './helpers/fake-redis';

setupTestEnv();

interface FakeNet {
  state: { seq: bigint };
  rpc: { getAccount(account: string): Promise<import('@stellar/stellar-sdk').Account> };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Models the network rule: only current + 1 is accepted; an accepted tx advances the account. */
async function submit(ctx: { account: Account; advanceSequence(): Promise<void> }, net: FakeNet): Promise<'OK' | 'BAD_SEQ'> {
  const txSeq = BigInt(ctx.account.sequenceNumber()) + 1n;
  if (txSeq !== net.state.seq + 1n) return 'BAD_SEQ';
  net.state.seq = txSeq;
  await ctx.advanceSequence();
  return 'OK';
}

test('twenty concurrent writes from four workers land gap-free and never bad-sequence', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(100n);
  const agent = Keypair.random().publicKey();

  const worker = async () => {
    for (let i = 0; i < 5; i++) {
      await withSourceAccount(
        agent,
        async (ctx) => {
          await sleep(Math.floor(Math.random() * 3));
          assert.equal(await submit(ctx, net), 'OK');
        },
        { deps: { rpc: net.rpc, redis: redis as any } },
      );
    }
  };

  await Promise.all([worker(), worker(), worker(), worker()]);
  assert.equal(net.state.seq, 120n, 'sequence advanced exactly 20 times');
});

test('a stale holder with an older fence cannot move the cached sequence backwards', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(10n);
  const agent = Keypair.random().publicKey();

  let staleCtx: any;
  // First holder gets fence 1 and holds the lock briefly.
  const hold = withSourceAccount(agent, async (ctx) => {
    staleCtx = ctx;
    await sleep(30);
  }, { deps: { rpc: net.rpc, redis: redis as any } });
  await sleep(1);
  // Second holder queues behind it, so it gets the higher fence.
  const second = withSourceAccount(agent, async (ctx) => {
    ctx.account.sequenceNumber = () => '20';
    await ctx.advanceSequence();
  }, { deps: { rpc: net.rpc, redis: redis as any } });
  await hold;
  await second;

  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '21');

  // The stale, older-fence holder must not regress the cache.
  staleCtx.account.sequenceNumber = () => '11';
  await staleCtx.advanceSequence();
  assert.equal(await redis.get(seqKey), '21');
});

test('re-entrant withSourceAccount for the same account throws SequenceReentrancy', async () => {
  const { withSourceAccount, SequenceReentrancy } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(5n);
  const agent = Keypair.random().publicKey();
  await assert.rejects(
    withSourceAccount(agent, async () => {
      await withSourceAccount(agent, async () => undefined, { deps: { rpc: net.rpc, redis: redis as any } });
    }, { deps: { rpc: net.rpc, redis: redis as any } }),
    SequenceReentrancy,
  );
});

test('a waited-out acquisition fails with a retryable SEQUENCE_LOCK_TIMEOUT', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(5n);
  const agent = Keypair.random().publicKey();

  let release!: () => void;
  const held = new Promise<void>((r) => { release = r; });
  const first = withSourceAccount(agent, async () => { await held; }, { deps: { rpc: net.rpc, redis: redis as any } });
  await sleep(1);

  await assert.rejects(
    withSourceAccount(agent, async () => undefined, { waitMs: 0, deps: { rpc: net.rpc, redis: redis as any } }),
    (err: any) => err.code === 'SEQUENCE_LOCK_TIMEOUT',
  );
  release();
  await first;
});

test('Redis being unavailable makes the lock fail closed', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  redis.failAll = true;
  const net = fakeRpc(5n);
  const agent = Keypair.random().publicKey();
  await assert.rejects(
    withSourceAccount(agent, async () => undefined, { deps: { rpc: net.rpc, redis: redis as any } }),
    (err: any) => err.code === 'SEQUENCE_LOCK_UNAVAILABLE',
  );
});

test('a lost lock cannot submit: assertHeld throws SequenceLockLost', async () => {
  const { withSourceAccount, SequenceLockLost } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(5n);
  const agent = Keypair.random().publicKey();
  await withSourceAccount(agent, async (ctx) => {
    redis.failRenew = true;
    await ctx.renew();
    assert.throws(() => ctx.assertHeld(), SequenceLockLost);
  }, { deps: { rpc: net.rpc, redis: redis as any } });
});

test('syncSequence reads the account sequence from RPC into Redis', async () => {
  const { syncSequence } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(42n);
  const agent = Keypair.random().publicKey();
  assert.equal(await syncSequence(agent, { rpc: net.rpc, redis: redis as any }), 42n);
  assert.equal(await redis.get([...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!), '42');
});

test('withSourceAccount caps renewals at maxHoldMs, aborts ctx.signal and refuses ctx.renew() past cap (#409)', async () => {
  const { withSourceAccount, SequenceLockLost } = await import('../src/services/stellar/sequence');
  const { FakeRedis, fakeRpc } = await import('./helpers/fake-redis');
  const redis = new FakeRedis();
  let clock = 1_000;
  let renewCalls = 0;
  const origEval = redis.eval.bind(redis);
  redis.eval = async (script: string, numKeys: number, ...rest: string[]) => {
    if (script.includes('PEXPIRE')) renewCalls++;
    return origEval(script, numKeys, ...rest);
  };

  await withSourceAccount(
    'GACCOUNT_CAP',
    async (ctx) => {
      assert.equal(ctx.signal.aborted, false);
      clock += 150;
      await ctx.renew();
      assert.equal(ctx.signal.aborted, true, 'ctx.signal aborted when cap reached');
      assert.throws(() => ctx.assertHeld(), SequenceLockLost);
      assert.equal(renewCalls, 0, 'ctx.renew() past cap does not extend the key');
    },
    {
      maxHoldMs: 100,
      deps: { redis: redis as never, rpc: fakeRpc(10n) as never, now: () => clock },
    },
  );
});

test('opts.signal abort propagates to ctx.signal immediately (#409)', async () => {
  const { withSourceAccount } = await import('../src/services/stellar/sequence');
  const { FakeRedis, fakeRpc } = await import('./helpers/fake-redis');
  const redis = new FakeRedis();
  const parent = new AbortController();

  await withSourceAccount(
    'GACCOUNT_ABORT',
    async (ctx) => {
      assert.equal(ctx.signal.aborted, false);
      parent.abort(new Error('cycle cancelled'));
      assert.equal(ctx.signal.aborted, true);
    },
    {
      signal: parent.signal,
      deps: { redis: redis as never, rpc: fakeRpc(5n) as never },
    },
  );
});

test('initSequenceIfAbsent does not overwrite an existing cached value (#406)', async () => {
  const { initSequenceIfAbsent } = await import('../src/services/stellar/sequence');
  const redis = new FakeRedis();
  const net = fakeRpc(42n);
  const agent = Keypair.random().publicKey();
  assert.equal(await initSequenceIfAbsent(agent, { rpc: net.rpc, redis: redis as any }), 42n);
  net.state.seq = 10n;
  assert.equal(await initSequenceIfAbsent(agent, { rpc: net.rpc, redis: redis as any }), 42n);
  const seqKey = [...redis.store.keys()].find((k) => k.startsWith('seq:') && !k.endsWith(':fence'))!;
  assert.equal(await redis.get(seqKey), '42');
});

test('resyncSequence raise, lower, NOT_OWNER, STALE_FENCE, and 2^63 string comparison (#406)', async () => {
  const { resyncSequence } = await import('../src/lib/redis');
  const redis = new FakeRedis();
  const k = { seq: 'seq:test:G1', fence: 'seq:test:G1:fence', lock: 'lock:src:test:G1' };

  await redis.set(k.lock, 'tok-a');
  await redis.set(k.seq, '100');
  await redis.set(k.fence, '5');

  // raise with higher RPC value writes it
  assert.equal(
    await resyncSequence(k, { token: 'tok-a', fence: 5, rpcSeq: 105n, mode: 'raise' }, redis as any),
    'WRITTEN',
  );
  assert.equal(await redis.get(k.seq), '105');

  // raise with lower RPC value keeps cache (including 105 vs 99 length difference)
  assert.equal(
    await resyncSequence(k, { token: 'tok-a', fence: 5, rpcSeq: 99n, mode: 'raise' }, redis as any),
    'KEPT_HIGHER',
  );
  assert.equal(await redis.get(k.seq), '105');

  // 2^63 boundary comparison (9223372036854775808 > 9223372036854775807)
  const bigLow = (1n << 63n) - 1n;
  const bigHigh = 1n << 63n;
  await redis.set(k.seq, bigHigh.toString());
  assert.equal(
    await resyncSequence(k, { token: 'tok-a', fence: 5, rpcSeq: bigLow, mode: 'raise' }, redis as any),
    'KEPT_HIGHER',
  );
  assert.equal(await redis.get(k.seq), bigHigh.toString());

  // STALE_FENCE when stored writer fence is newer
  await redis.set(k.fence, '7');
  assert.equal(
    await resyncSequence(k, { token: 'tok-a', fence: 6, rpcSeq: 200n, mode: 'raise' }, redis as any),
    'STALE_FENCE',
  );

  // NOT_OWNER when lock token was replaced
  await redis.set(k.lock, 'tok-b');
  assert.equal(
    await resyncSequence(k, { token: 'tok-a', fence: 8, rpcSeq: 200n, mode: 'raise' }, redis as any),
    'NOT_OWNER',
  );
  assert.equal(await redis.get(k.seq), bigHigh.toString());
});
