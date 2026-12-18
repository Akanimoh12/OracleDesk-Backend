/**
 * The one place a market becomes RESOLVED or CANCELLED, shared by the indexer
 * (MarketResolved events) and the reconciler (missed resolutions, #83) so the
 * two cannot diverge.
 */
import { prisma } from '../lib/prisma';
import { bigintToDecimalString, decimalToBigint, toDisplayUsdc } from '../lib/amounts';

export type FinalOutcome = 'Yes' | 'No' | null; // null: the market was voided

/** Who is making the market final (#469). A reconciler repair is provisional. */
export type FinalitySource = 'EVENT' | 'RECONCILER';

/**
 * APPLIED: the market became final now. CORRECTED: an indexed event replaced a
 * reconciler's approximate finality. UNCHANGED: nothing to do (replay or newer
 * writer). CONFLICT: the event contradicts the reconciler's outcome; nothing was
 * changed and the caller must alert.
 */
export type FinalityResult = 'APPLIED' | 'CORRECTED' | 'UNCHANGED' | 'CONFLICT';

export const isFinalityWrite = (r: FinalityResult): boolean => r === 'APPLIED' || r === 'CORRECTED';

/**
 * Pure final mark values written when a market resolves or is voided (#422).
 * Shared by `applyMarketFinality` and the `CLOSED_POSITION_STALE_MARK` repair.
 */
export function finalityMark(
  direction: 'YES' | 'NO',
  outcome: FinalOutcome,
  realisedPnlRaw: bigint,
) {
  const priceBps = outcome === null ? 5_000 : (direction === outcome.toUpperCase() ? 10_000 : 0);
  return {
    unrealisedPnlRaw: '0',
    markValueRaw: '0',
    liquidationValueRaw: '0',
    markPriceBps: priceBps,
    currentPrice: priceBps / 10_000,
    pnl: toDisplayUsdc(realisedPnlRaw),
    illiquid: false,
  };
}

/**
 * Marks the market final and closes its open positions in one transaction.
 *
 * Guarded by `chainSyncedLedger`: the write applies only if the row has not
 * seen a newer ledger, and only from a non-final status (RESOLVING and every
 * other state may still become final). `lte` rather than `lt`, because the
 * transition is idempotent and an event may arrive for the ledger an earlier
 * observation already recorded. Returns false when the row was skipped, i.e.
 * a newer writer already moved it.
 *
 * Records `source`. An EVENT arriving for a market the reconciler already made
 * final with the same outcome overwrites the approximate `resolvedAt` and the
 * `closedAt` of the positions closed by finality (idempotent: the correction
 * only matches rows still marked RECONCILER).
 */
export async function applyMarketFinality(
  marketId: string,
  outcome: FinalOutcome,
  at: Date,
  ledger: number,
  source: FinalitySource = 'EVENT',
  db: Pick<typeof prisma, '$transaction'> = prisma,
): Promise<FinalityResult> {
  return db.$transaction(async (tx) => {
    const updated = await tx.market.updateMany({
      where: {
        id: marketId,
        status: { notIn: ['RESOLVED', 'CANCELLED'] },
        OR: [{ chainSyncedLedger: null }, { chainSyncedLedger: { lte: ledger } }],
      },
      data: {
        status: outcome ? 'RESOLVED' : 'CANCELLED',
        resolvedOutcome: outcome ? outcome === 'Yes' : null,
        resolvedAt: at,
        chainSyncedLedger: ledger,
        finalitySource: source,
        finalityLedger: ledger,
      },
    });
    if (updated.count === 0) {
      if (source !== 'EVENT') return 'UNCHANGED';
      const row = await tx.market.findUnique({
        where: { id: marketId },
        select: { finalitySource: true, resolvedOutcome: true },
      });
      if (!row || row.finalitySource !== 'RECONCILER') return 'UNCHANGED';
      // Compare against null explicitly: a void must not be read as `No`.
      const sameOutcome = row.resolvedOutcome === (outcome === null ? null : outcome === 'Yes');
      if (!sameOutcome) return 'CONFLICT';
      const corrected = await tx.market.updateMany({
        where: { id: marketId, finalitySource: 'RECONCILER' },
        data: { resolvedAt: at, finalityLedger: ledger, finalitySource: 'EVENT' },
      });
      if (corrected.count === 0) return 'UNCHANGED';
      // Only positions closed by finality; exits and stop-losses keep their time.
      await tx.position.updateMany({
        where: { marketId, closeReason: { in: ['YES_RESOLVED', 'NO_RESOLVED', 'VOIDED'] } },
        data: { closedAt: at },
      });
      return 'CORRECTED';
    }
    const positions = await tx.position.findMany({
      where: { marketId, status: 'OPEN' },
      select: {
        id: true,
        direction: true,
        sharesRaw: true,
        costBasisRaw: true,
        realisedCollateralRaw: true,
        realisedPnlRaw: true,
      },
    });
    await tx.position.updateMany({
      where: { marketId, status: 'OPEN' },
      data: {
        status: 'CLOSED',
        closedAt: at,
        closeReason: outcome ? `${outcome.toUpperCase()}_RESOLVED` : 'VOIDED',
        markValueRaw: null,
        liquidationValueRaw: null,
        unrealisedPnlRaw: null,
      },
    });
    for (const position of positions) {
      if (position.sharesRaw == null || position.costBasisRaw == null) continue;
      const sharesRaw = decimalToBigint(position.sharesRaw);
      const costBasisRaw = decimalToBigint(position.costBasisRaw);
      const payoutRaw = outcome === null
        ? sharesRaw / 2n
        : (position.direction === outcome.toUpperCase() ? sharesRaw : 0n);
      const realisedPnlRaw = decimalToBigint(position.realisedPnlRaw) + payoutRaw - costBasisRaw;
      await tx.position.update({
        where: { id: position.id },
        data: {
          status: 'CLOSED',
          closedAt: at,
          closeReason: outcome ? `${outcome.toUpperCase()}_RESOLVED` : 'VOIDED',
          sharesRaw: '0',
          costBasisRaw: '0',
          realisedCollateralRaw: bigintToDecimalString(decimalToBigint(position.realisedCollateralRaw) + payoutRaw),
          realisedPnlRaw: bigintToDecimalString(realisedPnlRaw),
          ...finalityMark(position.direction, outcome, realisedPnlRaw),
        },
      });
    }
    return 'APPLIED';
  });
}
