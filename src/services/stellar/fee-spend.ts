import { config } from '../../config';
import { withAdvisoryLockWait } from '../../lib/advisory-lock';
import { logger } from '../../lib/logger';
import { prisma } from '../../lib/prisma';
import { AppError } from '../../middlewares/error.middleware';
import type { OperationClass } from './fees';

export interface FeeSpendWindow {
  windowSeconds: number;
  budget: bigint;
}

export interface FeeSpendSnapshot {
  opClass: OperationClass;
  windowSeconds: number;
  windowStart: Date;
  windowEnd: Date;
  reserved: bigint;
  budget: bigint;
  remaining: bigint;
}

export class FeeSpendBudgetExceeded extends AppError {
  constructor(public readonly opClass: OperationClass, public readonly amount: bigint, public readonly budget: bigint) {
    super(429, 'FEE_SPEND_BUDGET_EXCEEDED', `rolling fee spend budget exceeded for ${opClass}`, {
      opClass,
      amount: amount.toString(),
      budget: budget.toString(),
    });
    this.name = 'FeeSpendBudgetExceeded';
  }
}

const db = () => prisma as any;

export function feeSpendWindows(opClass: OperationClass): FeeSpendWindow[] {
  if (!config.FEE_SPEND_BUDGETS_JSON) return [];
  try {
    const parsed = JSON.parse(config.FEE_SPEND_BUDGETS_JSON) as Record<string, unknown>;
    const value = parsed[opClass];
    const values = Array.isArray(value) ? value : value ? [value] : [];
    return values
      .map((item: any) => ({ windowSeconds: Number(item.windowSeconds), budget: BigInt(item.budget) }))
      .filter((item) => Number.isSafeInteger(item.windowSeconds) && item.windowSeconds > 0 && item.budget >= 0n);
  } catch (err) {
    logger.error({ err, opClass }, 'Could not parse fee spend budgets');
    return [];
  }
}

/**
 * Rolling window ending at `now`: an entry counts while it was spent after
 * `now - windowSeconds`. `windowStart` is the entry's spend time and is never
 * rewritten by settle/release, so adjustments stay in the window the money was
 * committed in. `windowEnd` is when it ages out.
 */
function rolling(now: Date, windowSeconds: number): { since: Date; end: Date } {
  return { since: new Date(now.getTime() - windowSeconds * 1000), end: new Date(now.getTime() + windowSeconds * 1000) };
}

function sumActive(rows: Array<{ amount: bigint; status: string }>): bigint {
  return rows.reduce((total, row) => row.status === 'RELEASED' ? total : total + BigInt(row.amount), 0n);
}

/** Atomically reserves the amount in every configured window for this class. */
export async function reserveSpend(
  opClass: OperationClass,
  amount: bigint,
  reservationId: string,
  now = new Date(),
): Promise<{ reserved: boolean; entries: number }> {
  if (!config.FEE_SPEND_ENFORCE) return { reserved: false, entries: 0 };
  if (amount < 0n) throw new Error('fee spend amount must be non-negative');
  const windows = feeSpendWindows(opClass);
  if (windows.length === 0) throw new Error(`no fee spend budget configured for ${opClass}`);

  const result = await withAdvisoryLockWait(`fee-spend:${opClass}`, async (tx) => {
    const client = tx as any;
    for (const window of windows) {
      const { since } = rolling(now, window.windowSeconds);
      const rows = await client.feeSpendEntry.findMany({
        where: { opClass, windowSeconds: window.windowSeconds, windowStart: { gt: since }, status: { in: ['RESERVED', 'SETTLED'] } },
        select: { amount: true, status: true, reservationId: true },
      });
      const existing = rows.find((row: any) => row.reservationId === reservationId);
      const reserved = sumActive(rows.filter((row: any) => row.reservationId !== reservationId));
      if (!existing && reserved + amount > window.budget) throw new FeeSpendBudgetExceeded(opClass, reserved + amount, window.budget);
    }
    let entries = 0;
    for (const window of windows) {
      const { end } = rolling(now, window.windowSeconds);
      await client.feeSpendEntry.upsert({
        where: { reservationId_windowSeconds: { reservationId, windowSeconds: window.windowSeconds } },
        create: { reservationId, opClass, windowSeconds: window.windowSeconds, windowStart: now, windowEnd: end, amount, status: 'RESERVED' },
        update: {},
      });
      entries++;
    }
    return entries;
  }, { waitMs: config.SEQ_LOCK_WAIT_MS });

  if (!result.acquired) throw new Error('fee spend budget lock unavailable');
  return { reserved: true, entries: result.value };
}

export async function settleSpend(reservationId: string, actualAmount: bigint): Promise<void> {
  if (!config.FEE_SPEND_ENFORCE) return;
  await db().feeSpendEntry.updateMany({
    where: { reservationId, status: 'RESERVED' },
    data: { amount: actualAmount, status: 'SETTLED', settledAmount: actualAmount, settledAt: new Date() },
  });
}

export async function releaseSpend(reservationId: string): Promise<void> {
  if (!config.FEE_SPEND_ENFORCE) return;
  await db().feeSpendEntry.updateMany({
    where: { reservationId, status: 'RESERVED' },
    data: { status: 'RELEASED', settledAt: new Date() },
  });
}

export async function spendSnapshot(opClass: OperationClass, now = new Date()): Promise<FeeSpendSnapshot[]> {
  const snapshots: FeeSpendSnapshot[] = [];
  for (const window of feeSpendWindows(opClass)) {
    const { since } = rolling(now, window.windowSeconds);
    const rows = await db().feeSpendEntry.findMany({
      where: { opClass, windowSeconds: window.windowSeconds, windowStart: { gt: since }, status: { in: ['RESERVED', 'SETTLED'] } },
      select: { amount: true, status: true },
    });
    const reserved = sumActive(rows);
    snapshots.push({ opClass, windowSeconds: window.windowSeconds, windowStart: since, windowEnd: now, reserved, budget: window.budget, remaining: window.budget > reserved ? window.budget - reserved : 0n });
  }
  return snapshots;
}

/**
 * Settles a landed transaction so its entries sum to the fee actually charged:
 * the reservation of the envelope that landed (the inner transaction, or the
 * fee bump whose hash landed) takes `feeCharged`; every other reservation of the
 * row is released instead of also being counted.
 */
export async function settleLanded(
  row: { id: string; feeBumpEnvelopes?: unknown },
  landedHash: string | null | undefined,
  feeCharged: bigint,
): Promise<void> {
  if (!config.FEE_SPEND_ENFORCE) return;
  const envelopes = (Array.isArray(row.feeBumpEnvelopes) ? row.feeBumpEnvelopes : []) as Array<{ hash?: string; reservationId?: string }>;
  const landedBump = landedHash ? envelopes.find((e) => e.hash === landedHash && e.reservationId) : undefined;
  const landedId = landedBump?.reservationId ?? row.id;
  await settleSpend(landedId, feeCharged);
  const others = [row.id, ...envelopes.map((e) => e.reservationId)].filter((id): id is string => Boolean(id) && id !== landedId);
  for (const id of others) await releaseSpend(id);
}
