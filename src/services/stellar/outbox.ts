/**
 * Transactional outbox for chain writes (#35), carrying the fee-bump recovery
 * that landed first (#38).
 *
 * A live write is not atomic with anything the backend does around it: the
 * process can die between signing and sending, or after the network accepted
 * the envelope. Every live write therefore persists a chain_transactions row
 * and moves it through an explicit state machine with compare-and-set
 * transitions:
 *
 *   BUILT ──→ SIGNED ──→ SUBMITTED ──→ PENDING ──→ SUCCESS | FAILED | EXPIRED
 *                 │            │            │
 *                 └────────────┴────────────┴──→ SUCCESS | FAILED | EXPIRED
 *
 * The signed envelope and hash are stored before sendTransaction, so recovery
 * can always resolve the outcome by hash (or resubmit the identical envelope,
 * which is safe: same hash, same sequence, at most one can land). PENDING
 * means the caller's inline wait expired and the recovery worker owns the row.
 *
 * Completion handlers registered per kind update domain rows idempotently from
 * the on-chain result. The inline path runs the SUCCESS handler before the
 * write resolves; FAILED/EXPIRED outcomes thrown back to a live caller are
 * marked handled (the caller's error path is the handler), so worker-driven
 * handlers only fire for rows no caller is waiting on.
 *
 * Fee spend settlement (#503):
 *   outcome            | landed | fee charged | spend
 *   -------------------|--------|-------------|--------
 *   SUCCESS            | yes    | feeCharged  | settle
 *   FAILED (in ledger) | yes    | feeCharged  | settle
 *   send ERROR         | no     | 0           | release
 *   EXPIRED            | no     | 0           | release
 */
import os from 'node:os';
import { Keypair, Transaction, TransactionBuilder, rpc } from '@stellar/stellar-sdk';
import type { Prisma } from '@prisma/client';
import { config } from '../../config';
import { getChainCache } from '../../lib/chain-cache';
import { logger } from '../../lib/logger';
import {
  acquireLease,
  assertLeaseHeld,
  dbNow,
  LeaseLostError,
  releaseLease,
  renewLease,
  type LeaseDb,
  type PgLease,
} from '../../lib/pg-lease';
import { prisma } from '../../lib/prisma';
import { readClients, rpcServer } from './clients';
import { contractErrorName } from './errors';
import { FeeBumpCapExceeded, buildFeeBump, innerInclusionPerOp, planBump } from './fee-bump';
import {
  envelopeForLandedHash,
  estimateFromRow,
  feeReceiptFrom,
  inferOpClass,
  recordFeeReceipt,
} from './fee-receipt';
import { FeeSpendBudgetExceeded, releaseSpend, reserveSpend, settleLanded } from './fee-spend';
import type { OperationClass } from './fees';
import { decideExpiry, type ExpiryDecision } from './timebounds';

export type OutboxStatus = 'BUILT' | 'SIGNED' | 'SUBMITTED' | 'PENDING' | 'SUCCESS' | 'FAILED' | 'EXPIRED';

export const TERMINAL_STATUSES: readonly OutboxStatus[] = ['SUCCESS', 'FAILED', 'EXPIRED'];
const IN_FLIGHT: readonly OutboxStatus[] = ['BUILT', 'SIGNED', 'SUBMITTED', 'PENDING'];

/** How long a BUILT/SIGNED row may sit before recovery treats it as crashed. */
export const SIGNED_GRACE_MS = 30_000;

export interface ChainTransactionRow {
  id: string;
  kind: string;
  opClass?: string | null;
  refId: string | null;
  contract: string | null;
  method: string | null;
  args: unknown;
  simulated: unknown;
  source: string | null;
  sequence: string | null;
  hash: string | null;
  envelopeXdr: string | null;
  status: string;
  submitLedger: number | null;
  minTime: bigint | null;
  maxTime: bigint | null;
  ledger: number | null;
  resultXdr: string | null;
  returnValue: unknown;
  innerFee: string | null;
  resourceFee: string | null;
  feeBumpHashes: string[];
  feeBumpEnvelopes: unknown;
  landedHash: string | null;
  bumpAttempts: number;
  attempts: number;
  error: string | null;
  handledAt: Date | null;
  leaseHolder?: string | null;
  leaseExpiresAt?: Date | null;
  updatedAt?: Date;
}

export async function releaseBumpReservations(row: ChainTransactionRow): Promise<void> {
  for (const envelope of Array.isArray(row.feeBumpEnvelopes) ? row.feeBumpEnvelopes as Array<{ reservationId?: string }> : []) {
    if (envelope.reservationId) await releaseSpend(envelope.reservationId).catch((err) => logger.warn({ err, reservationId: envelope.reservationId }, 'outbox: could not release bump reservation'));
  }
}

export interface OutboxStore {
  create(data: Partial<ChainTransactionRow> & { kind: string }): Promise<ChainTransactionRow>;
  /** Compare-and-set transition; null when the row was already moved. */
  transition(
    id: string,
    from: OutboxStatus[],
    to: OutboxStatus,
    patch?: Partial<ChainTransactionRow>,
  ): Promise<ChainTransactionRow | null>;
  /** Non-terminal rows, oldest first; BUILT/SIGNED only when older than the grace. */
  findInFlight(now: Date, signedGraceMs: number): Promise<ChainTransactionRow[]>;
  /** Terminal rows whose completion handler has not run (crash between transition and handler). */
  findUnhandled(): Promise<ChainTransactionRow[]>;
  findByAnyHash(hashes: string[]): Promise<ChainTransactionRow | null>;
  findById(id: string): Promise<ChainTransactionRow | null>;
  /** Rows written for one domain record, newest first. */
  findByRef(kind: string, refId: string): Promise<ChainTransactionRow[]>;
  markHandled(id: string): Promise<void>;
  /** Fee-bump bookkeeping (#38): CAS on bumpAttempts. */
  recordBump(row: ChainTransactionRow, outerHash: string, envelope: unknown): Promise<boolean>;
  recordError(id: string, error: string): Promise<void>;
}

// Prisma's client is generated from the schema; the cast keeps this module
// compilable before `prisma generate` has run for the new columns.
const outbox = (client: typeof prisma | Prisma.TransactionClient = prisma) => (client as unknown as {
  chainTransaction: {
    create(args: unknown): Promise<ChainTransactionRow>;
    upsert(args: unknown): Promise<ChainTransactionRow>;
    update(args: unknown): Promise<ChainTransactionRow>;
    updateMany(args: unknown): Promise<{ count: number }>;
    findMany(args: unknown): Promise<ChainTransactionRow[]>;
    findFirst(args: unknown): Promise<ChainTransactionRow | null>;
    findUnique(args: unknown): Promise<ChainTransactionRow | null>;
  };
}).chainTransaction;

const PRISMA_STORES = new WeakSet<OutboxStore>();
const FENCED_STORES = new WeakSet<OutboxStore>();

export function prismaOutboxStore(client: typeof prisma | Prisma.TransactionClient = prisma): OutboxStore {
  const db = outbox(client);
  const store: OutboxStore = {
    async create(data) {
      return db.create({ data });
    },
    async transition(id, from, to, patch = {}) {
      const moved = await db.updateMany({
        where: { id, status: { in: from } },
        data: { status: to, ...patch },
      });
      if (moved.count === 0) return null;
      return db.findUnique({ where: { id } });
    },
    async findInFlight(now, signedGraceMs) {
      const grace = new Date(now.getTime() - signedGraceMs);
      return db.findMany({
        where: {
          OR: [
            { status: { in: ['SUBMITTED', 'PENDING'] } },
            { status: { in: ['BUILT', 'SIGNED'] }, updatedAt: { lt: grace } },
          ],
        },
        orderBy: { createdAt: 'asc' },
        take: 50,
      });
    },
    async findUnhandled() {
      return db.findMany({
        where: { status: { in: [...TERMINAL_STATUSES] }, handledAt: null },
        orderBy: { createdAt: 'asc' },
        take: 50,
      });
    },
    async findByAnyHash(hashes) {
      if (hashes.length === 0) return null;
      return db.findFirst({
        where: { OR: [{ hash: { in: hashes } }, { landedHash: { in: hashes } }, { feeBumpHashes: { hasSome: hashes } }] },
      });
    },
    async findById(id) {
      return db.findUnique({ where: { id } });
    },
    async findByRef(kind, refId) {
      return db.findMany({ where: { kind, refId }, orderBy: { createdAt: 'desc' }, take: 5 });
    },
    async markHandled(id) {
      await db.updateMany({ where: { id, handledAt: null }, data: { handledAt: new Date() } });
    },
    async recordBump(row, outerHash, envelope) {
      const moved = await db.updateMany({
        where: { id: row.id, bumpAttempts: row.bumpAttempts, status: { in: ['SUBMITTED', 'PENDING'] } },
        data: {
          bumpAttempts: row.bumpAttempts + 1,
          feeBumpHashes: { push: outerHash },
          feeBumpEnvelopes: { push: envelope },
        },
      });
      return moved.count > 0;
    },
    async recordError(id, error) {
      await db.updateMany({ where: { id }, data: { error } });
    },
  };
  PRISMA_STORES.add(store);
  return store;
}

/**
 * Wraps an OutboxStore so every state-changing write checks the Postgres
 * recovery lease inside the same transaction (`FOR SHARE`) before mutating.
 */
export function fencedOutboxStore(
  base: OutboxStore,
  lease: PgLease,
  assertFn: (tx: Prisma.TransactionClient, lease: PgLease) => Promise<void> = assertLeaseHeld,
): OutboxStore {
  const isPrisma = PRISMA_STORES.has(base);
  const runWrite = async <T>(
    prismaOp: (txStore: OutboxStore) => Promise<T>,
    baseOp: () => Promise<T>,
  ): Promise<T> => {
    if (isPrisma) {
      return prisma.$transaction(async (tx) => {
        await assertFn(tx, lease);
        return prismaOp(prismaOutboxStore(tx));
      });
    }
    await assertFn(prisma as unknown as Prisma.TransactionClient, lease);
    return baseOp();
  };
  const fenced: OutboxStore = {
    create: (data) => runWrite((s) => s.create(data), () => base.create(data)),
    transition: (id, from, to, patch) =>
      runWrite((s) => s.transition(id, from, to, patch), () => base.transition(id, from, to, patch)),
    findInFlight: (now, signedGraceMs) => base.findInFlight(now, signedGraceMs),
    findUnhandled: () => base.findUnhandled(),
    findByAnyHash: (hashes) => base.findByAnyHash(hashes),
    findById: (id) => base.findById(id),
    findByRef: (kind, refId) => base.findByRef(kind, refId),
    markHandled: (id) => runWrite((s) => s.markHandled(id), () => base.markHandled(id)),
    recordBump: (row, outerHash, envelope) =>
      runWrite((s) => s.recordBump(row, outerHash, envelope), () => base.recordBump(row, outerHash, envelope)),
    recordError: (id, error) => runWrite((s) => s.recordError(id, error), () => base.recordError(id, error)),
  };
  if (isPrisma) PRISMA_STORES.add(fenced);
  FENCED_STORES.add(fenced);
  return fenced;
}

// ─── Completion handlers ─────────────────────────────────────────────────────

export interface CompletionOutcome {
  status: 'SUCCESS' | 'FAILED' | 'EXPIRED';
  /** Native return value for SUCCESS (e.g. the on-chain market id or shares). */
  value?: unknown;
  txHash?: string | null;
  ledger?: number | null;
  error?: string | null;
  /** Full GetTransactionResponse when available, so handlers can read events without re-fetching. */
  confirmedTx?: unknown;
  ledger?: number | null;
}

export interface CompletionContext {
  /** Postgres transaction client; handlers must use this instead of global prisma. */
  tx: Prisma.TransactionClient;
  /** Runs only after the completion transaction commits (notifications, cache invalidation). */
  afterCommit(fn: () => Promise<void> | void): void;
}

export type CompletionHandler = (
  row: ChainTransactionRow,
  outcome: CompletionOutcome,
  ctx: CompletionContext,
) => Promise<void>;

const handlers = new Map<string, CompletionHandler>();

/** Kinds that must have a handler; resolving one without is an error, never a skip. */
export const DOMAIN_KINDS: ReadonlySet<string> = new Set([
  'market.create',
  'trade.buy',
  'trade.sell',
  'trace.publish',
  'resolver.price_spec',
  'resolver.resolve_price',
  'resolver.signer_spec',
  'resolver.attest',
  'resolver.finalize_signers',
]);

/** Registers the idempotent completion handler for one kind (at module load). */
export function registerHandler(kind: string, handler: CompletionHandler): void {
  handlers.set(kind, handler);
}

export interface CompleteOutboxOptions {
  /** Optional terminal transition to apply inside the same transaction as the handler. */
  transition?: {
    from?: OutboxStatus[];
    to: 'SUCCESS' | 'FAILED' | 'EXPIRED';
    patch?: Partial<ChainTransactionRow>;
  };
  /** Optional landed hash to record on the domain row inside the transaction. */
  landedHash?: string | null;
  /** Non-DB side effects to run after the transaction commits. */
  afterCommit?: () => Promise<void> | void;
  /** Custom OutboxStore (for unit tests with in-memory stores). */
  store?: OutboxStore;
  /** 'caller': the live caller reports or rebuilds, so the kind handler is skipped. */
  domain?: 'handler' | 'caller';
  /** Fenced recovery lease (#389): checked inside the write transaction when present. */
  lease?: PgLease;
  /** Test hook to override lease assertion for in-memory stores. */
  assertLease?: (tx: Prisma.TransactionClient, lease: PgLease) => Promise<void>;
}

async function runPostCommitHooks(hooks: Array<() => Promise<void> | void>): Promise<void> {
  for (const fn of hooks) {
    try {
      await fn();
    } catch (err) {
      logger.warn({ err: err instanceof Error ? err.message : err }, 'outbox: afterCommit hook failed');
    }
  }
}

/**
 * Runs a terminal transition (optional), landed-hash bookkeeping, the
 * registered completion handler, and `handledAt` in ONE Postgres transaction
 * starting with `SELECT ... FOR UPDATE` on `chain_transactions` (#290).
 * Non-DB side effects registered via `afterCommit` run only after commit.
 */
export async function completeOutboxRow(
  rowOrId: ChainTransactionRow | string,
  outcome: CompletionOutcome,
  opts: CompleteOutboxOptions = {},
): Promise<ChainTransactionRow | null> {
  const rowId = typeof rowOrId === 'string' ? rowOrId : rowOrId.id;
  const hooks: Array<() => Promise<void> | void> = [];
  if (opts.afterCommit) hooks.push(opts.afterCommit);

  // Nothing to run for the domain, so one conditional update closes the row.
  if (opts.domain === 'caller' && opts.transition) {
    const { from = [...IN_FLIGHT], to, patch } = opts.transition;
    const baseStore = opts.store ?? prismaOutboxStore();
    const targetStore = opts.lease && !FENCED_STORES.has(baseStore)
      ? fencedOutboxStore(baseStore, opts.lease, opts.assertLease)
      : baseStore;
    const closed = await targetStore.transition(rowId, from, to, {
      ...patch,
      handledAt: new Date(),
    });
    if (closed) await runPostCommitHooks(hooks);
    return closed;
  }

  // In-memory OutboxStore path for unit tests that don't use Postgres.
  if (opts.store && !PRISMA_STORES.has(opts.store)) {
    if (opts.lease) {
      await (opts.assertLease ?? assertLeaseHeld)(prisma as unknown as Prisma.TransactionClient, opts.lease);
    }
    let row = typeof rowOrId === 'string' ? await opts.store.findById(rowId) : rowOrId;
    if (!row) return null;
    if (opts.transition) {
      const from = opts.transition.from ?? [...IN_FLIGHT];
      const moved = await opts.store.transition(row.id, from, opts.transition.to, opts.transition.patch);
      if (!moved) return null;
      row = moved;
    }
    if (!row.handledAt) {
      await trackHandlerRun(row.kind, async () => {
        const handler = handlers.get(row.kind);
        if (!handler && DOMAIN_KINDS.has(row.kind)) {
          throw new Error(`no completion handler registered for ${row.kind}`);
        }
        const noopCtx: CompletionContext = {
          tx: prisma as unknown as Prisma.TransactionClient,
          afterCommit: (fn) => { hooks.push(fn); },
        };
        if (handler) await handler(row!, outcome, noopCtx);
        await opts.store!.markHandled(row!.id);
      });
    }
    await runPostCommitHooks(hooks);
    return row;
  }

  const kindHint = typeof rowOrId === 'string' ? 'unknown' : rowOrId.kind;
  const committed = await trackHandlerRun(kindHint, async () => {
    return prisma.$transaction(async (tx) => {
      if (opts.lease) {
        await (opts.assertLease ?? assertLeaseHeld)(tx, opts.lease);
      }
      const rows = await tx.$queryRaw<ChainTransactionRow[]>`
        SELECT * FROM "chain_transactions" WHERE "id" = ${rowId} FOR UPDATE`;
      let locked = rows[0] ?? null;
      if (!locked) return null;
      if (locked.handledAt) return locked;

      let effectiveOutcome = outcome;
      if (opts.transition) {
        const from = opts.transition.from ?? [...IN_FLIGHT];
        if (from.includes(locked.status as OutboxStatus)) {
          locked = await (tx as unknown as { chainTransaction: { update(a: unknown): Promise<ChainTransactionRow> } })
            .chainTransaction.update({
              where: { id: locked.id },
              data: { status: opts.transition.to, ...(opts.transition.patch ?? {}) },
            });
        } else if (TERMINAL_STATUSES.includes(locked.status as OutboxStatus)) {
          // Another path already transitioned the row to terminal but crashed
          // before marking handled; finish the handler with stored outcome.
          effectiveOutcome = completionOutcomeFor(locked);
        } else {
          return null;
        }
      }

      if (opts.landedHash) {
        await applyLandedHash(locked, opts.landedHash, tx);
      }

      const handler = handlers.get(locked.kind);
      if (!handler && DOMAIN_KINDS.has(locked.kind)) {
        throw new Error(`no completion handler registered for ${locked.kind}`);
      }
      if (handler) {
        await handler(locked, effectiveOutcome, {
          tx,
          afterCommit: (fn) => { hooks.push(fn); },
        });
      }

      locked = await (tx as unknown as { chainTransaction: { update(a: unknown): Promise<ChainTransactionRow> } })
        .chainTransaction.update({
          where: { id: locked.id },
          data: { handledAt: new Date() },
        });

      return locked;
    });
  });

  if (committed) {
    await runPostCommitHooks(hooks);
  }
  return committed;
}

/**
 * Runs the kind's handler and marks the row handled atomically in one
 * Postgres transaction with `SELECT ... FOR UPDATE` (#290).
 */
export async function runCompletionHandler(
  row: ChainTransactionRow,
  outcome: CompletionOutcome,
  store?: OutboxStore,
  lease?: PgLease,
  assertLease?: (tx: Prisma.TransactionClient, lease: PgLease) => Promise<void>,
): Promise<void> {
  if (row.handledAt) return;
  await completeOutboxRow(row, outcome, {
    ...(store ? { store } : {}),
    ...(lease ? { lease } : {}),
    ...(assertLease ? { assertLease } : {}),
  });
}

// ─── Handler failure streaks (#220) ──────────────────────────────────────────

export interface HandlerStreak {
  /** Consecutive failed runs for this kind since the last success. */
  count: number;
  /** Error class only (name/code): messages can carry XDR. */
  lastErrorClass: string | null;
  /** When the current streak started (ISO), null when count is 0. */
  since: string | null;
}

const handlerStreaks = new Map<string, HandlerStreak>();

function errorClass(err: unknown): string {
  if (err instanceof Error) {
    const code = (err as { code?: unknown }).code;
    if (typeof code === 'string' && /^[A-Z0-9_]{1,64}$/.test(code)) return code;
    if (/^no completion handler registered/.test(err.message)) return 'missing_handler';
    return err.name || 'Error';
  }
  return typeof err;
}

/**
 * Runs one completion-handler attempt and records it in the per-kind streak:
 * reset on success, incremented on throw (the error is rethrown unchanged).
 * Wraps every runCompletionHandler call site at once, so recovery, bump and
 * inline paths all feed the same streak. Per instance, not cluster-wide.
 */
async function trackHandlerRun(kind: string, fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
  } catch (err) {
    const prev = handlerStreaks.get(kind);
    handlerStreaks.set(kind, {
      count: (prev?.count ?? 0) + 1,
      lastErrorClass: errorClass(err),
      since: prev && prev.count > 0 ? prev.since : new Date().toISOString(),
    });
    throw err;
  }
  if (handlerStreaks.get(kind)?.count) handlerStreaks.set(kind, { count: 0, lastErrorClass: null, since: null });
}

/** Per-kind completion-handler failure streaks on this instance (#220). */
export function handlerHealth(): { scope: 'instance'; kinds: Record<string, HandlerStreak> } {
  return { scope: 'instance', kinds: Object.fromEntries([...handlerStreaks].map(([k, v]) => [k, { ...v }])) };
}

/** Visible for tests: forget handler streaks. */
export function clearHandlerStreaksForTest(): void {
  handlerStreaks.clear();
}

/**
 * The outcome a terminal row's handler receives when it is re-run from the
 * stored row (no RPC): the same reconstruction as recoverInFlight's unhandled
 * sweep. Used by the admin console's rerun-handler (#221).
 */
export function completionOutcomeFor(row: ChainTransactionRow): CompletionOutcome {
  return {
    status: row.status as 'SUCCESS' | 'FAILED' | 'EXPIRED',
    value: row.status === 'SUCCESS' ? row.returnValue : undefined,
    txHash: row.landedHash ?? row.hash,
    error: row.error,
  };
}

/** Visible for tests: forget registered handlers. */
export function clearHandlersForTest(): void {
  handlers.clear();
}

// ─── #38 compatibility layer ─────────────────────────────────────────────────

/** Persists a signed inner envelope before it is sent. Idempotent on the hash. */
export async function recordTransaction(input: {
  kind: string;
  refId?: string | null;
  hash: string;
  envelopeXdr: string;
  maxTime?: bigint | null;
  innerFee?: bigint | null;
  resourceFee?: bigint | null;
}): Promise<void> {
  await outbox().upsert({
    where: { hash: input.hash },
    update: {},
    create: {
      kind: input.kind,
      refId: input.refId ?? null,
      hash: input.hash,
      envelopeXdr: input.envelopeXdr,
      maxTime: input.maxTime ?? null,
      innerFee: input.innerFee?.toString() ?? null,
      resourceFee: input.resourceFee?.toString() ?? null,
      status: 'SIGNED',
    },
  });
}

export async function markSubmitted(hash: string, submitLedger: number): Promise<void> {
  await outbox().updateMany({ where: { hash, status: { in: ['SIGNED'] } }, data: { status: 'SUBMITTED', submitLedger } });
}

export async function findRowByAnyHash(hashes: string[]): Promise<ChainTransactionRow | null> {
  return prismaOutboxStore().findByAnyHash(hashes);
}

/** The inner (identity) hash for any outer/inner hash, or null if unknown. */
export async function innerHashForTx(txHash: string): Promise<string | null> {
  const row = await findRowByAnyHash([txHash]);
  return row ? row.hash : null;
}

/**
 * After a bump lands, the domain row must store the hash that actually appears
 * on chain (outer) plus the inner hash for reference (#38).
 */
async function applyLandedHash(
  row: ChainTransactionRow,
  landedHash: string,
  tx: Prisma.TransactionClient | typeof prisma = prisma,
): Promise<void> {
  const db = tx as unknown as {
    trade: { updateMany(args: unknown): Promise<unknown> };
    market: { updateMany(args: unknown): Promise<unknown> };
    reasoningTrace: { updateMany(args: unknown): Promise<unknown> };
  };
  if ((row.kind === 'trade' || row.kind === 'trade.buy') && row.refId) {
    await db.trade.updateMany({ where: { id: row.refId }, data: { txHash: landedHash, innerTxHash: row.hash } });
  } else if ((row.kind === 'market' || row.kind === 'market.create') && row.refId) {
    await db.market.updateMany({ where: { id: row.refId }, data: { creationTxHash: landedHash, creationInnerTxHash: row.hash } });
  } else if ((row.kind === 'trace' || row.kind === 'trace.publish') && row.refId) {
    await db.reasoningTrace.updateMany({ where: { id: row.refId }, data: { publishTxHash: landedHash, publishInnerTxHash: row.hash } });
  }
}

export interface BumpGate {
  status: string;
  submitLedger: number | null;
  maxTime: bigint | null;
  bumpAttempts: number;
}

/**
 * Whether a row may be fee-bumped now: pending past the threshold, under the
 * attempt cap, and not within one ledger of its inner maxTime (a bump cannot
 * extend timebounds).
 */
export function shouldBump(row: BumpGate, latestLedger: number, nowSecs: number, opts: { afterLedgers: number; maxAttempts: number }): boolean {
  if (row.status !== 'PENDING' && row.status !== 'SUBMITTED') return false;
  if (row.submitLedger == null) return false;
  if (row.bumpAttempts >= opts.maxAttempts) return false;
  if (latestLedger - row.submitLedger < opts.afterLedgers) return false;
  if (row.maxTime != null && BigInt(nowSecs) >= row.maxTime - 5n) return false;
  return true;
}

// ─── Recovery ────────────────────────────────────────────────────────────────

export type RecoveryRpc = Pick<rpc.Server, 'getLatestLedger' | 'getTransaction' | 'sendTransaction'>;

export interface RecoverDeps {
  server?: RecoveryRpc;
  store?: OutboxStore;
  now?: () => number;
  ledgerOverride?: number;
  feePayer?: Keypair;
  signedGraceMs?: number;
  /** Fenced Postgres recovery lease (#389) held by the current pass. */
  lease?: PgLease;
  /** Aborted when the recovery lease is lost mid-pass (#389). */
  signal?: AbortSignal;
  /** Test hook for overriding lease checks on in-memory stores. */
  leaseAssert?: (tx: Prisma.TransactionClient, lease: PgLease) => Promise<void>;
  /** Database handle for acquiring/renewing/releasing the Postgres lease. */
  leaseDb?: LeaseDb;
  /** Override recovery lease TTL (ms) for tests. */
  leaseTtlMs?: number;
}

export interface RecoveryStats {
  resolved: number;
  resubmitted: number;
  expired: number;
  handled: number;
  bumped: number;
}

function feePayerKeypair(deps: RecoverDeps): Keypair {
  if (deps.feePayer) return deps.feePayer;
  return Keypair.fromSecret(config.FEE_PAYER_SECRET);
}

type BindingContract = 'marketCore' | 'treasury' | 'resolver' | 'reasoningRegistry';

/** JSON-safe view, mirrored from chain.service to avoid an import cycle. */
function printableValue(value: unknown): unknown {
  if (typeof value === 'bigint') return value.toString();
  if (Buffer.isBuffer(value)) return value.toString('hex');
  if (Array.isArray(value)) return value.map(printableValue);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, printableValue(v)]));
  }
  return value;
}

/**
 * Native return value of a landed transaction, decoded with the binding's
 * spec (`funcResToNative`), unwrapping contract `Result`s. Null when the row
 * does not name a known contract/method or the value cannot be decoded.
 */
export function parseReturnValue(row: Pick<ChainTransactionRow, 'contract' | 'method'>, returnValue: unknown): unknown {
  if (!row.contract || !row.method || returnValue == null) return null;
  const clients: Record<string, () => { spec: { funcResToNative(method: string, val: unknown): unknown } }> = readClients;
  const client = clients[row.contract as BindingContract];
  if (!client) return null;
  try {
    const native = client().spec.funcResToNative(row.method, returnValue);
    if (native && typeof native === 'object' && 'isOk' in native && typeof (native as { isOk: unknown }).isOk === 'function') {
      const result = native as { isOk(): boolean; unwrap(): unknown };
      return result.isOk() ? result.unwrap() : null;
    }
    return native;
  } catch (err) {
    logger.warn({ err: err instanceof Error ? err.message : err, method: row.method }, 'outbox: return value did not decode');
    return null;
  }
}

// ─── Ledger-time expiry (#221) ───────────────────────────────────────────────

/** Seconds past maxTime (by ledger close time) before NOT_FOUND may count as expired. */
export const OUTBOX_EXPIRY_SKEW_SECONDS = 60;

/** The ledger/retention fields every getTransaction response carries. */
export interface RetentionFields {
  latestLedger?: number | string | null;
  latestLedgerCloseTime?: number | string | null;
  oldestLedger?: number | string | null;
  oldestLedgerCloseTime?: number | string | null;
}

export interface LedgerExpiry {
  decision: ExpiryDecision;
  /** Operator-facing explanation; stored as the row error when UNKNOWN. */
  reason: string;
  latestLedgerCloseTime: number | null;
  oldestLedger: number | null;
  maxTime: string | null;
  submitLedger: number | null;
}

function num(value: unknown): number | null {
  if (value == null || value === '') return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

/**
 * Whether a row whose every hash is NOT_FOUND can no longer land, decided by
 * {@link decideExpiry} from ledger close time and RPC retention instead of the
 * host clock: EXPIRED only when the latest ledger closed past maxTime + skew
 * AND the submission ledger is still inside the RPC retention window (else a
 * landing could have been pruned from RPC history, so the answer is UNKNOWN).
 * Rows without maxTime (written before #42) or without submitLedger can never
 * be proven expired. Shared by the recovery worker and the admin abandon.
 */
export function ledgerExpiry(
  row: Pick<ChainTransactionRow, 'maxTime' | 'submitLedger'>,
  resp: RetentionFields,
  skewSeconds = OUTBOX_EXPIRY_SKEW_SECONDS,
): LedgerExpiry {
  const latestLedgerCloseTime = num(resp.latestLedgerCloseTime);
  const oldestLedger = num(resp.oldestLedger);
  const base = {
    latestLedgerCloseTime,
    oldestLedger,
    maxTime: row.maxTime != null ? row.maxTime.toString() : null,
    submitLedger: row.submitLedger,
  };
  if (row.maxTime == null) {
    return { ...base, decision: 'UNKNOWN', reason: 'expiry unprovable: row has no maxTime (written before timebounds, #42)' };
  }
  if (latestLedgerCloseTime == null) {
    return { ...base, decision: 'PENDING', reason: 'RPC did not report the latest ledger close time' };
  }
  const decision = decideExpiry({
    status: 'NOT_FOUND',
    latestLedgerCloseTime,
    maxTime: Number(row.maxTime),
    skewSeconds,
    submittedLedger: row.submitLedger,
    oldestLedger,
    oldestLedgerCloseTime: num(resp.oldestLedgerCloseTime),
  });
  let reason: string;
  switch (decision) {
    case 'EXPIRED':
      reason = `ledger close time ${latestLedgerCloseTime} is past maxTime ${row.maxTime} + ${skewSeconds}s and submit ledger ${row.submitLedger} is inside RPC retention (oldest ${oldestLedger})`;
      break;
    case 'PENDING':
      reason = `ledger close time ${latestLedgerCloseTime} is not past maxTime ${row.maxTime} + ${skewSeconds}s`;
      break;
    default:
      reason = row.submitLedger == null
        ? 'expiry unprovable: submitLedger is unknown, so RPC retention cannot cover the submission'
        : `expiry unprovable: submit ledger ${row.submitLedger} is older than the RPC retention floor ${oldestLedger ?? 'unknown'}`;
  }
  return { ...base, decision, reason };
}

export const feeMetrics = {
  failedFeeChargedStroops: 0n,
};

export function resetFeeMetricsForTest(): void {
  feeMetrics.failedFeeChargedStroops = 0n;
}

export interface LandedOutcome {
  status: 'SUCCESS' | 'FAILED';
  hash: string;
  resp: rpc.Api.GetSuccessfulTransactionResponse | rpc.Api.GetFailedTransactionResponse;
}

/**
 * Decodes the actual `feeCharged` from `TransactionResult` (falling back to the
 * declared estimate when `resultXdr` or the landed envelope is unavailable),
 * records the `chain_fees` receipt, and settles the landed fee reservation
 * for both `SUCCESS` and on-chain `FAILED` transactions (#503).
 */
export async function settleLandedFees(
  row: ChainTransactionRow,
  landed: LandedOutcome,
  opts: { store?: OutboxStore; prisma?: typeof prisma } = {},
): Promise<{ charged: bigint; source: 'RECEIPT' | 'ESTIMATE' }> {
  const envelope = envelopeForLandedHash(row, landed.hash);
  const opClass = inferOpClass(row);
  const estimate = estimateFromRow(row);
  let charged: bigint;
  let source: 'RECEIPT' | 'ESTIMATE' = 'RECEIPT';
  try {
    if (!envelope) throw new Error('landed envelope unknown');
    charged = feeReceiptFrom(landed.resp, envelope, landed.hash).feeCharged;
  } catch (err) {
    source = 'ESTIMATE';
    charged = estimate.totalFee;
    logger.warn({ err, outboxId: row.id, hash: landed.hash }, 'outbox: fee charged unavailable; settling at estimate');
  }

  await recordFeeReceipt(row, opClass, estimate, landed.resp, {
    landedHash: landed.hash,
    envelopeXdr: envelope,
    prisma: opts.prisma,
  });

  await settleLanded(row, landed.hash, charged).catch((err) =>
    logger.warn({ err, outboxId: row.id }, 'outbox: could not settle fee reservation'),
  );

  if (landed.status === 'FAILED') {
    feeMetrics.failedFeeChargedStroops += charged;
    logger.info(
      { outboxId: row.id, hash: landed.hash, failedFeeChargedStroops: charged.toString() },
      'outbox: settled failed landed transaction fee',
    );
  }
  return { charged, source };
}

/** Resolves one row against chain state. Exposed for the indexer hook. */
export async function recoverRow(
  row: ChainTransactionRow,
  deps: RecoverDeps = {},
  stats: RecoveryStats = { resolved: 0, resubmitted: 0, expired: 0, handled: 0, bumped: 0 },
): Promise<RecoveryStats> {
  const server = deps.server ?? rpcServer;
  const store = deps.store ?? prismaOutboxStore();
  const nowSecs = deps.now ? deps.now() : Math.floor(Date.now() / 1000);

  // Crash between create and sign: nothing was signed, nothing can land.
  if (row.status === 'BUILT') {
    const moved = await completeOutboxRow(
      row,
      { status: 'FAILED', error: 'abandoned before signing' },
      { transition: { from: ['BUILT'], to: 'FAILED', patch: { error: 'abandoned before signing' } }, store: deps.store, lease: deps.lease, assertLease: deps.leaseAssert },
    );
    if (moved) {
      await releaseSpend(moved.id).catch((err) => logger.warn({ err, outboxId: moved.id }, 'outbox: could not release abandoned fee reservation'));
      stats.resolved++;
      stats.handled++;
    }
    return stats;
  }

  if (!row.hash) return stats;

  const hashes = [row.hash, ...(row.feeBumpHashes ?? [])];
  let landed: { hash: string; status: 'SUCCESS' | 'FAILED'; resp: rpc.Api.GetTransactionResponse } | null = null;
  let lastResp: RetentionFields = {};
  for (const hash of hashes) {
    const resp = await server.getTransaction(hash);
    lastResp = resp as RetentionFields;
    if (resp.status === 'SUCCESS' || resp.status === 'FAILED') {
      landed = { hash, status: resp.status, resp };
      break;
    }
  }

  if (landed) {
    const anyResp = landed.resp as { ledger?: number; returnValue?: unknown };
    if (landed.status === 'SUCCESS') {
      const value = parseReturnValue(row, anyResp.returnValue);
      const moved = await completeOutboxRow(
        row,
        { status: 'SUCCESS', value, txHash: landed.hash },
        {
          transition: {
            from: [...IN_FLIGHT],
            to: 'SUCCESS',
            patch: {
              landedHash: landed.hash,
              ledger: anyResp.ledger ?? null,
              returnValue: printableValue(value) ?? undefined,
            },
          },
          landedHash: landed.hash,
          store: deps.store,
          lease: deps.lease,
          assertLease: deps.leaseAssert,
        },
      );
      if (moved) {
        await settleLandedFees(
          moved,
          { status: 'SUCCESS', hash: landed.hash, resp: landed.resp as rpc.Api.GetSuccessfulTransactionResponse },
          { store: deps.store },
        );
        stats.resolved++;
        stats.handled++;
      }
    } else {
      const error = contractErrorName((row.contract ?? 'treasury') as BindingContract, landed.resp) ?? 'transaction failed on-chain';
      const moved = await completeOutboxRow(
        row,
        { status: 'FAILED', error, txHash: landed.hash },
        {
          transition: { from: [...IN_FLIGHT], to: 'FAILED', patch: { landedHash: landed.hash, error } },
          store: deps.store,
          lease: deps.lease,
          assertLease: deps.leaseAssert,
        },
      );
      if (moved) {
        await settleLandedFees(
          moved,
          { status: 'FAILED', hash: landed.hash, resp: landed.resp as rpc.Api.GetFailedTransactionResponse },
          { store: deps.store },
        );
        stats.resolved++;
        stats.handled++;
      }
    }
    return stats;
  }

  // NOT_FOUND everywhere. Past the timebounds nothing can land any more,
  // judged by ledger close time and RPC retention, never the host clock (#221).
  const expiry = ledgerExpiry(row, lastResp);
  if (expiry.decision === 'UNKNOWN' && row.maxTime != null) {
    // Past maxTime by ledger time but a landing could be outside RPC history:
    // leave the row in flight with the reason for an operator. A SIGNED row
    // still resubmits below (the network decides; a rejection is final).
    if (row.error !== expiry.reason) await store.recordError(row.id, expiry.reason);
    if (row.status !== 'SIGNED') return stats;
  }
  if (expiry.decision === 'EXPIRED') {
    const moved = await completeOutboxRow(
      row,
      { status: 'EXPIRED', txHash: row.hash },
      { transition: { from: [...IN_FLIGHT], to: 'EXPIRED', patch: { error: 'expired by timebounds' } }, store: deps.store, lease: deps.lease, assertLease: deps.leaseAssert },
    );
    if (moved) {
      await releaseSpend(moved.id).catch((err) => logger.warn({ err, outboxId: moved.id }, 'outbox: could not release expired fee reservation'));
      await releaseBumpReservations(row);
      stats.expired++;
      stats.handled++;
    }
    return stats;
  }

  // Row is still in-flight: extend its write intent while pending (#330).
  if (row.status === 'PENDING' || row.status === 'SUBMITTED') {
    await refreshWriteIntentForRow(row);
  }

  // Crash between sign and send: the stored envelope resubmits byte-for-byte,
  // which is safe (same hash, same sequence; at most one copy can execute).
  if (row.status === 'SIGNED' && row.envelopeXdr) {
    try {
      const signed = TransactionBuilder.fromXDR(row.envelopeXdr, config.STELLAR_NETWORK_PASSPHRASE) as Transaction;
      const resp = await withCallerClass('agent', () =>
        withTimeout('rpc-write', () => server.sendTransaction(signed)),
      );
      if (resp.status === 'PENDING' || resp.status === 'DUPLICATE') {
        await store.transition(row.id, ['SIGNED'], 'SUBMITTED', { submitLedger: resp.latestLedger ?? null });
        stats.resubmitted++;
      } else if (resp.status === 'ERROR') {
        // tx_bad_seq (or any decoded rejection) means this envelope can never land.
        const moved = await completeOutboxRow(
          row,
          { status: 'FAILED', error: 'rejected on resubmit' },
          { transition: { from: ['SIGNED'], to: 'FAILED', patch: { error: 'rejected on resubmit' } }, store: deps.store, lease: deps.lease, assertLease: deps.leaseAssert },
        );
        if (moved) {
          await releaseSpend(moved.id).catch((err) => logger.warn({ err, outboxId: moved.id }, 'outbox: could not release rejected fee reservation'));
          stats.handled++;
        }
      }
      // TRY_AGAIN_LATER: leave SIGNED; the next pass retries.
    } catch (err) {
      logger.warn({ err: err instanceof Error ? err.message : err, hash: row.hash }, 'outbox: resubmit failed; will retry');
    }
    return stats;
  }

  // Submitted but not yet visible: fee-bump when stuck past the threshold (#38).
  if (!config.FEE_BUMP_ENABLED) return stats;
  const latestLedger =
    deps.ledgerOverride ??
    (await withCallerClass('agent', () => withTimeout('rpc-read', () => server.getLatestLedger()))).sequence;
  if (!shouldBump(row, latestLedger, nowSecs, {
    afterLedgers: config.FEE_BUMP_AFTER_LEDGERS,
    maxAttempts: config.FEE_BUMP_MAX_ATTEMPTS,
  })) {
    return stats;
  }
  if (await bumpRow(row, server, feePayerKeypair(deps), store, deps.store !== undefined, deps.lease, deps.leaseAssert)) stats.bumped++;
  return stats;
}

/**
 * One recovery pass: resolve every non-terminal row, run completion handlers
 * for terminal rows a crash left unhandled, and fee-bump stuck submissions.
 */
export async function recoverInFlight(deps: RecoverDeps = {}): Promise<RecoveryStats> {
  const baseStore = deps.store ?? prismaOutboxStore();
  const store = deps.lease && !FENCED_STORES.has(baseStore)
    ? fencedOutboxStore(baseStore, deps.lease, deps.leaseAssert)
    : baseStore;
  const stats: RecoveryStats = { resolved: 0, resubmitted: 0, expired: 0, handled: 0, bumped: 0 };
  const now = deps.now ? new Date(deps.now() * 1000) : new Date();
  const leaseNow = PRISMA_STORES.has(baseStore) ? await dbNow(deps.leaseDb) : undefined;
  const leaseOpts: RowLeaseOptions = { store: baseStore, now: leaseNow, db: deps.leaseDb };

  // Crash between a terminal transition and its handler: run the handler now.
  for (const listed of await store.findUnhandled()) {
    if (deps.signal?.aborted) break;
    const leased = await withRowLease(listed.id, async () => {
      try {
        const row = await freshRow(store, listed, (r) => TERMINAL_STATUSES.includes(r.status as OutboxStatus) && !r.handledAt);
        if (!row) return;
        await runCompletionHandler(
          row,
          {
            status: row.status as 'SUCCESS' | 'FAILED' | 'EXPIRED',
            value: row.status === 'SUCCESS' ? row.returnValue : undefined,
            txHash: row.landedHash ?? row.hash,
            error: row.error,
          },
          store,
          deps.lease,
          deps.leaseAssert,
        );
        stats.handled++;
      } catch (err) {
        if (err instanceof LeaseLostError) throw err;
        logger.error({ err, outboxId: listed.id, kind: listed.kind }, 'outbox: completion handler failed; will retry');
      }
    }, leaseOpts);
    if (leased === 'BUSY') logger.debug({ outboxId: listed.id }, 'outbox: row leased elsewhere; skipped this pass');
  }

  for (const listed of await store.findInFlight(now, deps.signedGraceMs ?? SIGNED_GRACE_MS)) {
    if (deps.signal?.aborted) break;
    const leased = await withRowLease(listed.id, async () => {
      try {
        const row = await freshRow(store, listed, (r) => r.status === listed.status);
        if (!row) return;
        await recoverRow(row, { ...deps, store }, stats);
      } catch (err) {
        if (err instanceof LeaseLostError) throw err;
        logger.warn({ err: err instanceof Error ? err.message : err, outboxId: listed.id }, 'outbox: recovery of one row failed; next pass retries');
      }
    }, leaseOpts);
    if (leased === 'BUSY') logger.debug({ outboxId: listed.id }, 'outbox: row leased elsewhere; skipped this pass');
  }
  return stats;
}

/**
 * Indexer hook (#35): an indexed event's txHash proves the transaction landed,
 * so a matching non-terminal row resolves without waiting for the poll.
 */
export async function recoverByTxHash(txHash: string, deps: RecoverDeps = {}): Promise<void> {
  return withCallerClass('agent', async () => {
    const store = deps.store ?? prismaOutboxStore();
    const row = await store.findByAnyHash([txHash]);
    if (!row || TERMINAL_STATUSES.includes(row.status as OutboxStatus)) return;
    await recoverRow(row, { ...deps, store });
  });
}

async function bumpRow(
  row: ChainTransactionRow,
  server: Pick<rpc.Server, 'getTransaction' | 'sendTransaction'>,
  feePayer: Keypair,
  store: OutboxStore,
  useCustomStore = false,
  lease?: PgLease,
  assertLease?: (tx: Prisma.TransactionClient, lease: PgLease) => Promise<void>,
): Promise<boolean> {
  let inner: Transaction;
  try {
    inner = TransactionBuilder.fromXDR(row.envelopeXdr!, config.STELLAR_NETWORK_PASSPHRASE) as Transaction;
  } catch (err) {
    logger.error({ err, hash: row.hash }, 'fee bump: stored envelope could not be parsed');
    return false;
  }

  const prev = row.feeBumpEnvelopes && Array.isArray(row.feeBumpEnvelopes) && row.feeBumpEnvelopes.length > 0
    ? BigInt((row.feeBumpEnvelopes as Array<{ inclusionPerOp?: string }>)[row.feeBumpEnvelopes.length - 1].inclusionPerOp ?? innerInclusionPerOp(inner).toString())
    : innerInclusionPerOp(inner);

  let outer;
  try {
    const plan = planBump(inner, prev, {
      multiplier: config.FEE_BUMP_MULTIPLIER,
      maxStroops: BigInt(config.FEE_BUMP_MAX_STROOPS),
    });
    outer = buildFeeBump(inner, plan, feePayer.publicKey(), config.STELLAR_NETWORK_PASSPHRASE);
    outer.sign(feePayer);
  } catch (err) {
    if (err instanceof FeeBumpCapExceeded) {
      logger.warn({ hash: row.hash, outerFee: err.outerFee.toString() }, 'fee bump: cap exceeded; leaving row pending');
      await store.recordError(row.id, 'FEE_BUMP_CAP_EXCEEDED');
      return false;
    }
    logger.error({ err, hash: row.hash }, 'fee bump: could not build a bump');
    return false;
  }

  const outerHash = outer.hash().toString('hex');
  const reservationId = `${row.id}:bump:${row.bumpAttempts + 1}`;
  const originalTotal = BigInt(row.innerFee ?? '0') + BigInt(row.resourceFee ?? '0');
  const additionalFee = BigInt(outer.fee) > originalTotal ? BigInt(outer.fee) - originalTotal : 0n;
  if (row.opClass && additionalFee > 0n) {
    try {
      await reserveSpend(row.opClass as OperationClass, additionalFee, reservationId);
    } catch (err) {
      if (err instanceof FeeSpendBudgetExceeded) {
        logger.warn({ hash: row.hash, opClass: row.opClass }, 'fee bump: rolling budget exceeded');
        await store.recordError(row.id, 'FEE_SPEND_BUDGET_EXCEEDED');
      } else {
        logger.warn({ err, hash: row.hash }, 'fee bump: could not reserve rolling budget');
      }
      return false;
    }
  }
  const envelope = { hash: outerHash, fee: String(outer.fee), xdr: outer.toEnvelope().toXDR('base64'), reservationId, reservedAmount: additionalFee.toString(), at: new Date().toISOString() };

  // Compare-and-set on bumpAttempts so two workers produce one bump per attempt.
  if (!(await store.recordBump(row, outerHash, envelope))) {
    await releaseSpend(reservationId).catch(() => undefined);
    return false;
  }

  // Persisted before sending, as for every submission.
  try {
    const resp = await withCallerClass('agent', () =>
      withTimeout('rpc-write', () => server.sendTransaction(outer)),
    );
    if (resp.status === 'ERROR') {
      // Expected after the inner already landed; poll before deciding.
      const recheck = await withCallerClass('agent', () =>
        withTimeout('rpc-confirm', () => server.getTransaction(row.hash!)),
      );
      if (recheck.status === 'SUCCESS' || recheck.status === 'FAILED') {
        const value = recheck.status === 'SUCCESS' ? parseReturnValue(row, (recheck as { returnValue?: unknown }).returnValue) : undefined;
        const moved = await completeOutboxRow(
          row,
          { status: recheck.status, value, txHash: row.hash },
          {
            transition: {
              from: [...IN_FLIGHT],
              to: recheck.status === 'SUCCESS' ? 'SUCCESS' : 'FAILED',
              patch: { landedHash: row.hash },
            },
            landedHash: recheck.status === 'SUCCESS' ? row.hash : null,
            store: useCustomStore ? store : undefined,
            lease,
            assertLease,
          },
        );
        if (moved) {
          await settleLandedFees(
            moved,
            {
              status: recheck.status,
              hash: row.hash!,
              resp: recheck as rpc.Api.GetSuccessfulTransactionResponse | rpc.Api.GetFailedTransactionResponse,
            },
            { store: useCustomStore ? store : undefined },
          );
        }
      }
    }
  } catch (err) {
    logger.warn({ err, hash: row.hash, outerHash }, 'fee bump: submit errored; will re-poll');
  }
  logger.info({ hash: row.hash, outerHash, fee: String(outer.fee) }, 'fee bump submitted');
  return true;
}

// ─── Per-row lease (#221, #389) ──────────────────────────────────────────────

/**
 * Lease TTL. Renewed every third of it while the holder runs, so an action
 * that outlives it (RPC timeouts plus a fee bump) keeps the row; a crashed
 * holder blocks the row for at most one TTL.
 */
export const ROW_LEASE_TTL_MS = 30_000;

export interface RowLeaseOptions {
  ttlMs?: number;
  /** Custom OutboxStore for unit tests; uses Postgres when omitted or Prisma-backed. */
  store?: OutboxStore;
  /** Database timestamp from `SELECT now()` for the current pass. */
  now?: Date;
  /** Database handle for Postgres `SELECT now()` in tests. */
  db?: LeaseDb;
}

const memoryRowLeases = new WeakMap<OutboxStore, Map<string, { holder: string; expiresAt: number }>>();

function memoryLeaseMap(store: OutboxStore): Map<string, { holder: string; expiresAt: number }> {
  let map = memoryRowLeases.get(store);
  if (!map) {
    map = new Map();
    memoryRowLeases.set(store, map);
  }
  return map;
}

/**
 * Runs `fn` while holding the per-row Postgres lease on `chain_transactions`
 * (`lease_holder` / `lease_expires_at`), shared by the recovery worker and the
 * admin console so they never process the same row at the same moment. Returns
 * `'BUSY'` without running `fn` when another holder has a live lease.
 */
export async function withRowLease<T>(id: string, fn: () => Promise<T>, opts: RowLeaseOptions = {}): Promise<T | 'BUSY'> {
  const ttlMs = opts.ttlMs ?? ROW_LEASE_TTL_MS;
  const token = `${process.pid}:${Date.now()}:${Math.random().toString(36).slice(2)}`;

  if (opts.store && !PRISMA_STORES.has(opts.store)) {
    const leases = memoryLeaseMap(opts.store);
    const nowMs = Date.now();
    const existing = leases.get(id);
    if (existing && existing.expiresAt >= nowMs) return 'BUSY';
    leases.set(id, { holder: token, expiresAt: nowMs + ttlMs });
    const renew = setInterval(() => {
      const cur = leases.get(id);
      if (cur && cur.holder === token) {
        cur.expiresAt = Date.now() + ttlMs;
      } else {
        logger.warn({ outboxId: id }, 'outbox: row lease lost while still processing');
      }
    }, Math.max(50, Math.floor(ttlMs / 3)));
    renew.unref?.();
    try {
      return await fn();
    } finally {
      clearInterval(renew);
      const cur = leases.get(id);
      if (cur && cur.holder === token) leases.delete(id);
    }
  }

  const now = opts.now ?? await dbNow(opts.db);
  const got = await outbox().updateMany({
    where: {
      id,
      OR: [{ leaseExpiresAt: null }, { leaseExpiresAt: { lt: now } }],
    },
    data: {
      leaseHolder: token,
      leaseExpiresAt: new Date(now.getTime() + ttlMs),
    },
  });
  if (got.count === 0) return 'BUSY';

  const renew = setInterval(() => {
    void (async () => {
      const renewAt = await dbNow(opts.db);
      const renewed = await outbox().updateMany({
        where: { id, leaseHolder: token },
        data: { leaseExpiresAt: new Date(renewAt.getTime() + ttlMs) },
      });
      if (renewed.count === 0) logger.warn({ outboxId: id }, 'outbox: row lease lost while still processing');
    })().catch(() => undefined);
  }, Math.max(50, Math.floor(ttlMs / 3)));
  renew.unref?.();
  try {
    return await fn();
  } finally {
    clearInterval(renew);
    await outbox().updateMany({
      where: { id, leaseHolder: token },
      data: { leaseHolder: null, leaseExpiresAt: null },
    }).catch(() => undefined);
  }
}

/**
 * Re-reads a listed row under its lease: another holder may have moved it
 * between the listing and the lease. Null when it no longer qualifies.
 */
async function freshRow(
  store: OutboxStore,
  listed: ChainTransactionRow,
  qualifies: (row: ChainTransactionRow) => boolean,
): Promise<ChainTransactionRow | null> {
  const row = (await store.findById(listed.id)) ?? null;
  return row && qualifies(row) ? row : null;
}

// ─── Worker ──────────────────────────────────────────────────────────────────

export const RECOVERY_LEASE_NAME = 'outbox:recover';

export interface RecoveryLeaseOptions {
  ttlMs?: number;
  holder?: string;
  db?: LeaseDb;
  onLease?: (lease: PgLease | null) => void;
}

/**
 * Runs `fn` under a fenced Postgres lease (`worker_leases`). Fails closed:
 * skips and logs if the lease is held elsewhere or Postgres is unavailable.
 */
export async function withRecoveryLease(
  fn: (lease: PgLease, signal: AbortSignal) => Promise<void>,
  opts: RecoveryLeaseOptions = {},
): Promise<boolean> {
  const ttlMs = opts.ttlMs ?? config.OUTBOX_RECOVERY_LEASE_TTL_MS;
  const holder = opts.holder ?? `${os.hostname()}:${process.pid}:${Math.random().toString(36).slice(2)}`;
  const db = opts.db ?? prisma;
  let lease: PgLease | null;
  try {
    lease = await acquireLease(RECOVERY_LEASE_NAME, holder, ttlMs, db);
  } catch (err) {
    logger.warn({ err: err instanceof Error ? err.message : err }, 'outbox: recovery lease unavailable; skipping pass');
    return false;
  }
  if (!lease) {
    logger.debug('outbox: recovery lease held elsewhere');
    return false;
  }

  opts.onLease?.(lease);
  const ac = new AbortController();
  const renewEveryMs = Math.max(50, Math.floor(ttlMs / 3));
  const renewTimer = setInterval(() => {
    void renewLease(lease!, db)
      .then((ok) => {
        if (!ok) {
          logger.warn({ lease: lease!.name, holder: lease!.holder }, 'outbox: recovery lease lost; aborting pass');
          ac.abort(new LeaseLostError(lease!.name, lease!.holder));
        }
      })
      .catch((err) => {
        logger.warn({ err: err instanceof Error ? err.message : err }, 'outbox: recovery lease renewal failed; aborting pass');
        ac.abort(err);
      });
  }, renewEveryMs);
  renewTimer.unref?.();

  try {
    await fn(lease, ac.signal);
    return true;
  } finally {
    clearInterval(renewTimer);
    opts.onLease?.(null);
    await releaseLease(lease, db).catch(() => undefined);
  }
}

/**
 * The modules whose completion handlers must be registered before recovery
 * touches a row. Imported lazily: they import chain.service, which imports
 * this module, so a static import would be a cycle.
 */
async function loadCompletionHandlers(): Promise<void> {
  await Promise.all([
    import('../market-chain.service'),
    import('../trade.service'),
    import('../exit.service'),
    import('../trace-publish.service'),
  ]);
}

let workerRunning = false;

/** True between startOutboxWorker() and its stop function (#220 chain-writer detection). */
export function outboxWorkerRunning(): boolean {
  return workerRunning;
}

/**
 * Starts the recovery worker: one pass immediately (resolving whatever a
 * previous process left in flight), then every OUTBOX_POLL_MS. Returns an
 * async stop function for shutdown that awaits the active pass and releases
 * the recovery lease.
 */
export function startOutboxWorker(deps: RecoverDeps = {}): () => Promise<void> {
  let stopped = false;
  let timer: NodeJS.Timeout | null = null;
  let activePass: Promise<void> | null = null;
  let activeLease: PgLease | null = null;
  const handlersReady = loadCompletionHandlers().catch((err) => {
    logger.error({ err }, 'outbox: completion handlers failed to load; recovery still resolves rows');
  });
  const tick = async () => {
    await handlersReady;
    if (stopped) return;
    const pass = (async () => {
      try {
        await withRecoveryLease(
          async (lease, signal) => {
            const stats = await recoverInFlight({ ...deps, lease, signal });
            if (stats.resolved || stats.resubmitted || stats.expired || stats.handled || stats.bumped) {
              logger.info({ ...stats }, 'outbox: recovery pass');
            }
          },
          {
            ttlMs: deps.leaseTtlMs,
            db: deps.leaseDb,
            onLease: (l) => {
              activeLease = l;
            },
          },
        );
      } catch (err) {
        logger.warn({ err: err instanceof Error ? err.message : err }, 'outbox: recovery pass failed; will retry');
      }
    })();
    activePass = pass;
    await pass;
    if (activePass === pass) activePass = null;
    if (!stopped) timer = setTimeout(tick, config.OUTBOX_POLL_MS);
  };
  void tick();
  workerRunning = true;
  logger.info({ pollMs: config.OUTBOX_POLL_MS }, 'outbox recovery worker started');
  return async () => {
    stopped = true;
    workerRunning = false;
    if (timer) clearTimeout(timer);
    if (activePass) {
      await activePass.catch(() => undefined);
    }
    if (activeLease) {
      await releaseLease(activeLease, deps.leaseDb).catch(() => undefined);
      activeLease = null;
    }
  };
}
