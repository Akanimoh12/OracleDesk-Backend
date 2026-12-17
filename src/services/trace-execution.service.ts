/**
 * Execution state of trader traces (#448). A trace is written before the order
 * is placed, so it must be marked once the outcome is definitive: EXECUTED when
 * the buy was applied, RETRACTED when the order definitively never executed.
 * Ambiguous outcomes (a pending chain submission) must call neither.
 *
 * Both transitions are compare-and-set on `AWAITING_EXECUTION`, so repeated
 * calls (inline path plus completion handler, retries) are no-ops and a
 * retracted trace can never flip to executed or back.
 */
import type { Prisma } from '@prisma/client';

type Db = Pick<Prisma.TransactionClient, 'reasoningTrace'>;

/** Returns true when this call performed the transition. */
export async function markTraceExecuted(tx: Db, traceId: string): Promise<boolean> {
  const res = await tx.reasoningTrace.updateMany({
    where: { id: traceId, executionState: 'AWAITING_EXECUTION' },
    data: { executionState: 'EXECUTED' },
  });
  return res.count === 1;
}

/** Returns true when this call performed the transition. */
export async function retractTrace(tx: Db, traceId: string, reason: string, now = new Date()): Promise<boolean> {
  const res = await tx.reasoningTrace.updateMany({
    where: { id: traceId, executionState: 'AWAITING_EXECUTION' },
    data: { executionState: 'RETRACTED', retractedAt: now, retractionReason: reason.slice(0, 200) },
  });
  return res.count === 1;
}
