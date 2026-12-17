/**
 * LP and protocol fee accounting from market-core events (#450).
 *
 * - `splitFee` mirrors the contract's `split_fee`: the protocol part is
 *   `ceil(fee * protocolShareBps / 10_000)`, the LP gets the remainder, so the
 *   two always sum to the fee and rounding never favours the LP.
 * - `applyLpFeesClaimed` adds a claim to `lpFeesClaimedRaw` only when the
 *   claimant is the position holder (the treasury); any other claimant is an
 *   anomaly and nothing is changed.
 * - `recordFeeSweep` stores one `market_fee_sweeps` row per `FeesSweptTo` event
 *   (unique by chain event id, so replays are no-ops) and flags recipients
 *   other than the treasury.
 *
 * Amounts are bigint / decimal strings, never floats. Reconciliation drift is
 * reported by callers; this module never clamps or rewrites accrued amounts.
 */
import { prisma } from '../lib/prisma';
import { logger } from '../lib/logger';
import { CONTRACTS } from '../config/contracts';

const BPS = 10_000n;

export function splitFee(fee: bigint, protocolShareBps: number): { protocol: bigint; lp: bigint } {
  if (fee < 0n) throw new RangeError('fee must be non-negative');
  if (!Number.isInteger(protocolShareBps) || protocolShareBps < 0 || protocolShareBps > 10_000) {
    throw new RangeError('protocolShareBps must be an integer from 0 to 10000');
  }
  const protocol = (fee * BigInt(protocolShareBps) + BPS - 1n) / BPS;
  return { protocol, lp: fee - protocol };
}

export interface FeeEventInput {
  id: string;
  ledger: number;
  txHash?: string | null;
  params: Record<string, unknown>;
}

/** Returns 'applied' | 'anomaly' | 'ignored' (no matching LP position). */
export async function applyLpFeesClaimed(event: FeeEventInput): Promise<'applied' | 'anomaly' | 'ignored'> {
  const onChainMarketId = BigInt(String(event.params.market_id));
  const claimant = String(event.params.creator ?? '');
  const amount = BigInt(String(event.params.amount ?? '0'));
  const position = await prisma.lpPosition.findUnique({ where: { onChainMarketId }, select: { marketId: true } });
  if (!position) return 'ignored';
  if (claimant !== CONTRACTS.treasury) {
    logger.error({ eventId: event.id, onChainMarketId: onChainMarketId.toString(), claimant }, 'LpFeesClaimed paid to a non-holder');
    return 'anomaly';
  }
  await prisma.lpPosition.update({
    where: { marketId: position.marketId },
    data: { lpFeesClaimedRaw: { increment: amount.toString() }, lastEventLedger: event.ledger },
  });
  return 'applied';
}

export async function recordFeeSweep(event: FeeEventInput): Promise<boolean> {
  const onChainMarketId = BigInt(String(event.params.market_id));
  const recipient = String(event.params.recipient ?? '');
  const expectedRecipient = CONTRACTS.treasury;
  const market = await prisma.market.findUnique({ where: { onChainMarketId }, select: { id: true } });
  const recipientMatches = recipient === expectedRecipient;
  if (!recipientMatches) {
    logger.error({ eventId: event.id, onChainMarketId: onChainMarketId.toString(), recipient }, 'Protocol fees swept to an unexpected recipient');
  }
  const res = await prisma.marketFeeSweep.createMany({
    data: [{
      eventId: event.id,
      onChainMarketId,
      marketId: market?.id ?? null,
      recipient,
      expectedRecipient,
      recipientMatches,
      amountRaw: String(event.params.amount ?? '0'),
      ledger: event.ledger,
      txHash: event.txHash ?? null,
    }],
    skipDuplicates: true,
  });
  return res.count === 1;
}
