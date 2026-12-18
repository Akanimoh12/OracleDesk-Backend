/**
 * Per-source-account serialisation for live writes (#36).
 *
 * Two builds that read the same RPC account sequence produce two transactions
 * with the same sequence number and only one can land. `withSourceAccount`
 * takes a fair, fenced, per-account lock in Redis, allocates the next sequence
 * number from a cached counter and gives the caller an `Account` carrying it.
 * The cached counter is only advanced when the network accepted a submission.
 *
 * The binding clients build through `rpc.Server.getAccount` themselves, so the
 * allocated sequence cannot be handed to them directly; `rebuildWithSequence`
 * (used by chain.service) rewrites the already-simulated transaction with the
 * allocated number without touching src/generated. See docs/architecture.md.
 */
import crypto from 'crypto';
import { AsyncLocalStorage } from 'async_hooks';
import { Account, rpc, TransactionBuilder } from '@stellar/stellar-sdk';
import { config } from '../../config';
import {
  acquireLock,
  advanceSequence as advanceSequenceInRedis,
  getRedis,
  releaseLock,
  renewLock,
  resyncSequence,
} from '../../lib/redis';
import { prisma } from '../../lib/prisma';
import { logger } from '../../lib/logger';
import { ChainError } from './errors';
import { rpcServer } from './clients';
import { withTimeout } from '../../lib/resilience';
import { raiseOpsAlert } from '../ops-alerts/engine';

/** Thrown inside the critical section when this holder lost its lock (#36). */
export class SequenceLockLost extends Error {
  constructor(account: string) {
    super(`Lost the source-account lock for ${account} before submitting`);
    this.name = 'SequenceLockLost';
  }
}

/** Thrown when withSourceAccount is called recursively for the same account (#36). */
export class SequenceReentrancy extends Error {
  constructor(account: string) {
    super(`withSourceAccount(${account}) was called while already holding this account's lock`);
    this.name = 'SequenceReentrancy';
  }
}

export interface SequenceContext {
  account: Account;
  fence: number;
  /** Aborted when `opts.signal` aborts or `maxHoldMs` is reached (#409). */
  signal: AbortSignal;
  renew(): Promise<void>;
  /** Throws SequenceLockLost if the lock expired or was taken over. */
  assertHeld(): void;
  /** Advance the cached sequence on an accepted submission. */
  advanceSequence(): Promise<void>;
  /** Reserve the allocated sequence (e.g. after send timeout or unknown outcome). */
  reserveAllocated(): Promise<void>;
  /** Re-read the sequence from RPC after a bad-sequence rejection. */
  resync(reason?: 'bad-sequence'): Promise<void>;
}

export interface SequenceDeps {
  rpc: Pick<rpc.Server, 'getAccount' | 'getLatestLedger'>;
  redis?: ReturnType<typeof getRedis>;
  db?: Pick<typeof prisma, 'chainTransaction'>;
  now?: () => number;
  sleep?: (ms: number) => Promise<void>;
  random?: () => number;
}

const heldAccounts = new AsyncLocalStorage<Set<string>>();

/** Short, stable network key so cached sequence keys are comparable across hosts. */
export function networkKey(): string {
  return crypto.createHash('sha256').update(config.STELLAR_NETWORK_PASSPHRASE).digest('hex').slice(0, 12);
}

function keys(account: string) {
  const net = networkKey();
  return {
    lock: `lock:src:${net}:${account}`,
    seq: `seq:${net}:${account}`,
    fence: `seq:${net}:${account}:fence`,
  };
}

function deps(override: Partial<SequenceDeps> = {}): Required<SequenceDeps> {
  const base: Required<SequenceDeps> = {
    rpc: override.rpc ?? testDeps?.rpc ?? rpcServer,
    redis: override.redis ?? testDeps?.redis ?? getRedis(),
    db: override.db ?? testDeps?.db ?? prisma,
    now: override.now ?? testDeps?.now ?? Date.now,
    sleep: override.sleep ?? testDeps?.sleep ?? ((ms: number) => new Promise((r) => setTimeout(r, ms))),
    random: override.random ?? testDeps?.random ?? Math.random,
  };
  return base;
}

/**
 * Test seam: install fake RPC/Redis so the live write path can be exercised
 * without a running Redis or Stellar RPC. Call with null to restore.
 */
let testDeps: Partial<SequenceDeps> | null = null;
export function setSequenceDepsForTest(next: Partial<SequenceDeps> | null): void {
  testDeps = next;
}

/** Reads the raw account sequence from RPC without modifying Redis (#406). */
export async function readRpcSequence(account: string, override: Partial<SequenceDeps> = {}): Promise<bigint> {
  const d = deps(override);
  const remote = await withTimeout('rpc-read', () => d.rpc.getAccount(account));
  return BigInt(remote.sequenceNumber());
}

/**
 * Initialises the cached sequence in Redis using SET NX when absent (#406).
 * Never overwrites an existing cached value.
 */
export async function initSequenceIfAbsent(account: string, override: Partial<SequenceDeps> = {}): Promise<bigint> {
  const d = deps(override);
  const seqKey = keys(account).seq;
  const existing = await d.redis.get(seqKey);
  if (existing !== null) return BigInt(existing);
  const seq = await readRpcSequence(account, d);
  const set = await d.redis.set(seqKey, seq.toString(), 'NX');
  if (set === 'OK') {
    logger.info({ account, sequence: seq.toString() }, 'sequence: initialised from RPC');
    return seq;
  }
  const raced = await d.redis.get(seqKey);
  return raced !== null ? BigInt(raced) : seq;
}

/** @deprecated Use `initSequenceIfAbsent` instead. */
export const syncSequence = initSequenceIfAbsent;

/**
 * Proves that no in-flight outbox envelope for `account` above `rpcSeq` can
 * still land on chain (its `maxTime` is strictly behind `ledgerCloseSecs`).
 * Rows without `maxTime` block lowering (#406).
 */
export async function proveNoPendingAbove(
  account: string,
  rpcSeq: bigint,
  ledgerCloseSecs: number,
  db: Pick<typeof prisma, 'chainTransaction'> = prisma,
): Promise<boolean> {
  const rows = await db.chainTransaction.findMany({
    where: {
      source: account,
      status: { in: ['SIGNED', 'SUBMITTED', 'PENDING'] },
      sequence: { not: null },
    },
    select: { sequence: true, maxTime: true },
  });
  return rows.every((r) => {
    if (BigInt(r.sequence!) <= rpcSeq) return true;
    return r.maxTime !== null && Number(r.maxTime) < ledgerCloseSecs;
  });
}

/**
 * Fair per-account critical section. In dry-run callers never reach this; the
 * lock covers one attempt from sequence allocation until the transaction has
 * left the point at which its sequence could be reused. It is not held across
 * any backoff sleep.
 */
export async function withSourceAccount<T>(
  account: string,
  fn: (ctx: SequenceContext) => Promise<T>,
  opts: { waitMs?: number; maxHoldMs?: number; signal?: AbortSignal; deps?: Partial<SequenceDeps> } = {},
): Promise<T> {
  const d = deps(opts.deps);
  const { lock, seq: seqKey, fence: fenceKey } = keys(account);

  const alreadyHeld = heldAccounts.getStore();
  if (alreadyHeld?.has(account)) throw new SequenceReentrancy(account);

  let handle;
  try {
    handle = await acquireLock(lock, config.SEQ_LOCK_TTL_MS, opts.waitMs ?? config.SEQ_LOCK_WAIT_MS, {
      redis: d.redis,
      now: d.now,
      sleep: d.sleep,
      random: d.random,
    });
  } catch (err) {
    // Fail closed: never fall back to an unlocked submission.
    throw new ChainError(
      `could not take the source-account lock for ${account}`,
      null,
      { account, cause: err instanceof Error ? err.message : String(err) },
      'SEQUENCE_LOCK_UNAVAILABLE',
    );
  }
  if (!handle) {
    throw new ChainError(`timed out waiting for the source-account lock for ${account}`, null, {
      account,
      waitMs: opts.waitMs ?? config.SEQ_LOCK_WAIT_MS,
      retriable: true,
    }, 'SEQUENCE_LOCK_TIMEOUT');
  }

  const startedAt = d.now();
  const maxHoldMs = opts.maxHoldMs ?? config.SEQ_LOCK_MAX_HOLD_MS;
  let lost = false;
  const holdController = new AbortController();
  const onParentAbort = () => holdController.abort(opts.signal?.reason);
  if (opts.signal?.aborted) {
    holdController.abort(opts.signal.reason);
  } else {
    opts.signal?.addEventListener('abort', onParentAbort, { once: true });
  }
  const heartbeat = setInterval(() => {
    const heldMs = d.now() - startedAt;
    if (heldMs >= maxHoldMs) {
      lost = true;
      clearInterval(heartbeat);
      logger.warn({ account, heldMs, maxHoldMs, phase: 'heartbeat' }, 'sequence: lock hold cap reached');
      holdController.abort(new SequenceLockLost(account));
      return;
    }
    void renewLock(lock, handle!.token, config.SEQ_LOCK_TTL_MS, d.redis)
      .then((ok) => {
        if (!ok) lost = true;
      })
      .catch(() => {
        lost = true;
      });
  }, config.SEQ_LOCK_HEARTBEAT_MS);
  heartbeat.unref?.();

  const next = new Set(alreadyHeld ?? []);
  next.add(account);

  const advance = async (value: bigint) => {
    await advanceSequenceInRedis(seqKey, fenceKey, lock, value, handle!.fence, handle!.token, d.redis);
  };

  // Read (or initialise) the cached sequence and hand the build an Account
  // carrying it; the SDK increments by one when it builds the transaction.
  let allocated = await currentSequence(account, seqKey, d);
  const accountObj = new Account(account, allocated.toString());

  const ctx: SequenceContext = {
    account: accountObj,
    fence: handle.fence,
    signal: holdController.signal,
    renew: async () => {
      const heldMs = d.now() - startedAt;
      if (heldMs >= maxHoldMs || lost) {
        lost = true;
        if (!holdController.signal.aborted) {
          logger.warn({ account, heldMs, maxHoldMs, phase: 'renew' }, 'sequence: lock hold cap reached');
          holdController.abort(new SequenceLockLost(account));
        }
        return;
      }
      const ok = await renewLock(lock, handle!.token, config.SEQ_LOCK_TTL_MS, d.redis);
      if (!ok) lost = true;
    },
    assertHeld: () => {
      if (lost) throw new SequenceLockLost(account);
    },
    advanceSequence: () => advance(allocated + 1n),
    reserveAllocated: () => advance(allocated + 1n),
    resync: async (_reason: 'bad-sequence' = 'bad-sequence') => {
      const rpcSeq = await readRpcSequence(account, d);
      const k = { seq: seqKey, fence: fenceKey, lock };
      let r = await resyncSequence(
        k,
        { token: handle!.token, fence: handle!.fence, rpcSeq, mode: 'raise' },
        d.redis,
      );
      if (r === 'KEPT_HIGHER' && rpcSeq < allocated) {
        const ledger = await withTimeout('rpc-read', () => d.rpc.getLatestLedger());
        const closeTime = Number((ledger as { closeTime?: number | string | null }).closeTime ?? 0);
        if (await proveNoPendingAbove(account, rpcSeq, closeTime, d.db)) {
          r = await resyncSequence(
            k,
            { token: handle!.token, fence: handle!.fence, rpcSeq, mode: 'lower' },
            d.redis,
          );
        } else {
          await raiseOpsAlert({
            subjectType: 'sequence_diverged',
            subjectKey: account,
            severity: 'CRITICAL',
            summary: `Sequence cache ahead of network for ${account} with pending envelopes`,
            detail: { account, rpcSeq: rpcSeq.toString(), allocated: allocated.toString() },
          });
          throw new ChainError(
            'cached sequence is ahead of the network with envelopes still able to land',
            null,
            { account, rpcSeq: rpcSeq.toString(), allocated: allocated.toString() },
            'SEQUENCE_DIVERGED',
          );
        }
      }
      if (r === 'NOT_OWNER' || r === 'STALE_FENCE') throw new SequenceLockLost(account);
      if (r === 'WRITTEN') {
        allocated = rpcSeq;
        accountObj.sequenceNumber = () => rpcSeq.toString();
      }
    },
  };

  try {
    return await heldAccounts.run(next, () => fn(ctx));
  } finally {
    opts.signal?.removeEventListener('abort', onParentAbort);
    clearInterval(heartbeat);
    const heldMs = d.now() - startedAt;
    if (heldMs > 10_000) logger.warn({ account, heldMs }, 'sequence: source-account lock held for a long time');
    await releaseLock(lock, handle.token, d.redis).catch((err) =>
      logger.error({ err, account }, 'sequence: failed to release source-account lock'),
    );
  }
}

async function currentSequence(account: string, seqKey: string, d: Required<SequenceDeps>): Promise<bigint> {
  const cached = await d.redis.get(seqKey);
  if (cached !== null) return BigInt(cached);
  return initSequenceIfAbsent(account, d);
}

/**
 * Rewrites an already-simulated transaction so it is built with the allocated
 * sequence number. `TransactionBuilder.cloneFrom` rebuilds the source account
 * from the existing sequence, so the source is replaced with one carrying
 * `allocated - 1` (the builder increments on build). Soroban data is not cloned
 * by `cloneFrom`, so it is re-applied.
 */
export function rebuildWithSequence(
  built: unknown,
  allocatedAccount: Account,
  networkPassphrase: string,
): unknown {
  const tx = built as { source?: string; toEnvelope?: () => any };
  if (!tx || typeof tx.toEnvelope !== 'function' || typeof tx.source !== 'string') {
    throw new ChainError('cannot supply the allocated sequence: assembled transaction has no built transaction', null, {}, 'SEQUENCE_SEAM_UNAVAILABLE');
  }
  const cloneFrom = (TransactionBuilder as unknown as { cloneFrom?: (t: unknown) => any }).cloneFrom;
  if (typeof cloneFrom !== 'function') {
    throw new ChainError(
      'cannot supply the allocated sequence: TransactionBuilder.cloneFrom is unavailable in this SDK',
      null,
      {},
      'SEQUENCE_SEAM_UNAVAILABLE',
    );
  }
  const sourceSeq = BigInt(allocatedAccount.sequenceNumber());
  const builder = cloneFrom(tx);
  (builder as { source: Account }).source = new Account(tx.source, (sourceSeq - 1n).toString());
  const sorobanData = sorobanDataOf(tx);
  if (sorobanData) builder.setSorobanData(sorobanData);
  builder.setNetworkPassphrase(networkPassphrase);
  return builder.build();
}

function sorobanDataOf(tx: unknown): unknown | undefined {
  try {
    const envelope = (tx as { toEnvelope: () => any }).toEnvelope();
    if (envelope.switch().name !== 'envelopeTypeTx') return undefined;
    const ext = envelope.v1().tx().ext();
    if (ext.switch().name === 'sorobanData') return ext.sorobanData();
  } catch {
    return undefined;
  }
  return undefined;
}
