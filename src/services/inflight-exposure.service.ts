/**
 * In-flight agent exposure (#455).
 *
 * A live buy that was submitted but not confirmed inside the inline wait is a
 * PENDING Trade with no Position yet. Until the outbox resolves it, every
 * trader exposure check is blind to it, so the next cycle could buy the same
 * market again. This view lists those buys so the trader can count them.
 */
import { prisma } from '../lib/prisma';
import { config } from '../config';
import { usdcFromNumber } from '../lib/amounts';

export interface InflightEntry {
  tradeId: string;
  marketId: string;
  direction: string;
  collateralRaw: bigint;
  /** OUTBOX: an unresolved chain_transactions row exists. GRACE: too new to have one yet. */
  source: 'OUTBOX' | 'GRACE';
}

export interface InflightExposure {
  entries: InflightEntry[];
  /** PENDING trades past the grace window with no unresolved outbox row; reported, not counted. */
  orphanTradeIds: string[];
  /** Total in-flight collateral per market id. */
  byMarket: Map<string, bigint>;
}

const UNRESOLVED = ['BUILT', 'SIGNED', 'SUBMITTED', 'PENDING'] as const;
const BUY_KINDS = ['trade.buy', 'trade'];

export const EMPTY_INFLIGHT: InflightExposure = { entries: [], orphanTradeIds: [], byMarket: new Map() };

export async function readInflightExposure(now: Date = new Date()): Promise<InflightExposure> {
  const trades = await prisma.trade.findMany({
    where: { status: 'PENDING' },
    select: { id: true, marketId: true, direction: true, amount: true, createdAt: true },
  });
  if (trades.length === 0) return EMPTY_INFLIGHT;

  const rows = await prisma.chainTransaction.findMany({
    where: { kind: { in: BUY_KINDS }, refId: { in: trades.map((t) => t.id) }, status: { in: [...UNRESOLVED] } },
    select: { refId: true },
  });
  const withOutbox = new Set(rows.map((r) => r.refId));
  const graceMs = config.TRADER_INFLIGHT_GRACE_MS;

  const entries: InflightEntry[] = [];
  const orphanTradeIds: string[] = [];
  for (const t of trades) {
    const source = withOutbox.has(t.id)
      ? 'OUTBOX'
      : now.getTime() - t.createdAt.getTime() < graceMs
        ? 'GRACE'
        : null;
    if (!source) {
      orphanTradeIds.push(t.id);
      continue;
    }
    entries.push({
      tradeId: t.id,
      marketId: t.marketId,
      direction: t.direction,
      collateralRaw: usdcFromNumber(t.amount),
      source,
    });
  }

  const byMarket = new Map<string, bigint>();
  for (const e of entries) byMarket.set(e.marketId, (byMarket.get(e.marketId) ?? 0n) + e.collateralRaw);
  return { entries, orphanTradeIds, byMarket };
}
