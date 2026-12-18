/**
 * One-off repair script for closed positions carrying stale mark-to-market
 * values from before #422.
 *
 * Usage:
 *   npx tsx scripts/repair-closed-position-marks.ts --dry-run
 *   npx tsx scripts/repair-closed-position-marks.ts
 */
import 'dotenv/config';
import { prisma } from '../src/lib/prisma';
import { decimalToBigint } from '../src/lib/amounts';
import { finalityMark, type FinalOutcome } from '../src/services/market-finality';
import { FINALITY_CLOSE_REASONS } from '../src/services/money-audit/invariants';

export interface StaleMarkCandidate {
  id: string;
  marketId: string;
  status: string;
  direction: 'YES' | 'NO';
  closeReason: string | null;
  unrealisedPnlRaw: unknown;
  markPriceBps: number | null;
  realisedPnlRaw: unknown;
}

export interface RepairMarksResult {
  dryRun: boolean;
  scanned: number;
  affected: Array<{
    id: string;
    closeReason: string;
    direction: 'YES' | 'NO';
    previousUnrealisedPnlRaw: string | null;
    previousMarkPriceBps: number | null;
    expectedMarkPriceBps: number;
  }>;
  repaired: number;
}

function expectedBps(direction: 'YES' | 'NO', closeReason: string): number {
  if (closeReason === 'VOIDED') return 5_000;
  if (closeReason === 'YES_RESOLVED') return direction === 'YES' ? 10_000 : 0;
  return direction === 'NO' ? 10_000 : 0;
}

export async function repairClosedPositionMarks(opts: {
  dryRun: boolean;
  db?: Pick<typeof prisma, 'position'>;
}): Promise<RepairMarksResult> {
  const db = opts.db ?? prisma;
  const candidates = (await db.position.findMany({
    where: {
      status: { in: ['CLOSED', 'STOP_LOSS'] },
      closeReason: { in: [...FINALITY_CLOSE_REASONS] },
    },
    select: {
      id: true,
      marketId: true,
      status: true,
      direction: true,
      closeReason: true,
      unrealisedPnlRaw: true,
      markPriceBps: true,
      realisedPnlRaw: true,
    },
  })) as unknown as StaleMarkCandidate[];

  const affected: RepairMarksResult['affected'] = [];
  let repaired = 0;

  for (const p of candidates) {
    if (!p.closeReason || !(FINALITY_CLOSE_REASONS as readonly string[]).includes(p.closeReason)) continue;
    const prevUnrealised = p.unrealisedPnlRaw == null ? null : String(p.unrealisedPnlRaw);
    const expBps = expectedBps(p.direction, p.closeReason);
    if ((prevUnrealised ?? '0') === '0' && p.markPriceBps === expBps) continue;

    affected.push({
      id: p.id,
      closeReason: p.closeReason,
      direction: p.direction,
      previousUnrealisedPnlRaw: prevUnrealised,
      previousMarkPriceBps: p.markPriceBps,
      expectedMarkPriceBps: expBps,
    });

    if (!opts.dryRun) {
      const outcome: FinalOutcome =
        p.closeReason === 'VOIDED' ? null : p.closeReason === 'YES_RESOLVED' ? 'Yes' : 'No';
      const mark = finalityMark(p.direction, outcome, decimalToBigint(String(p.realisedPnlRaw ?? '0')));
      const res = await db.position.updateMany({
        where: { id: p.id, status: p.status as any, closeReason: p.closeReason },
        data: mark,
      });
      if (res.count === 1) repaired++;
    }
  }

  return { dryRun: opts.dryRun, scanned: candidates.length, affected, repaired };
}

async function main() {
  const dryRun = process.argv.includes('--dry-run');
  const res = await repairClosedPositionMarks({ dryRun });
  console.log(JSON.stringify(res, null, 2));
}

if (require.main === module) {
  main()
    .then(() => prisma.$disconnect())
    .catch(async (err) => {
      console.error(err);
      await prisma.$disconnect();
      process.exit(1);
    });
}
