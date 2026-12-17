// Per-run signal snapshot (#468).
//
// GATED aggregates signals once and stores them here; every later step and
// every replay reads this snapshot instead of calling aggregateSignals() again,
// so a run that resumes after a crash generates from the signals it gated on.
//
// Edge cases:
//   - first snapshot wins: the upsert has an empty `update`, so a GATED step that
//     crashed after the insert re-reads the same snapshot on resume.
//   - the payload keeps array order (relevance ranking matters to the prompt);
//     only object keys are sorted for the hash.
//   - a purged or tampered snapshot fails permanently (SIGNAL_SNAPSHOT_MISSING /
//     SIGNAL_SNAPSHOT_CORRUPT) rather than silently re-aggregating.
import { prisma } from '../lib/prisma';
import { AppError } from '../middlewares/error.middleware';
import { canonicalJson, sha256Hex } from '../utils/hash.util';
import type { AggregatedSignals } from '../types';

export interface SignalSnapshotRef {
  id: string;
  hash: string;
  signalCount: number;
  aggregatedAt: string;
}

export function signalIdsOf(signals: AggregatedSignals): string[] {
  return [...signals.news, ...signals.fed, ...signals.macro].map((s) => s.signalId);
}

/** Dates become ISO strings; array order is preserved. */
function toPayload(signals: AggregatedSignals): unknown {
  return JSON.parse(JSON.stringify(signals));
}

export function hashSignals(signals: AggregatedSignals): string {
  return sha256Hex(canonicalJson(toPayload(signals)));
}

export async function takeSignalSnapshot(runId: string, signals: AggregatedSignals): Promise<SignalSnapshotRef> {
  const payload = toPayload(signals);
  const row = await prisma.generationSignalSnapshot.upsert({
    where: { runId },
    create: {
      runId,
      aggregatedAt: signals.aggregatedAt,
      weightSetId: signals.weightSet?.id ?? null,
      weightSetVersion: signals.weightSet?.version ?? 0,
      signalIds: signalIdsOf(signals),
      payload: payload as any,
      contentHash: sha256Hex(canonicalJson(payload)),
    },
    update: {},
  });
  return {
    id: row.id,
    hash: row.contentHash,
    signalCount: row.signalIds.length,
    aggregatedAt: row.aggregatedAt.toISOString(),
  };
}

export async function loadSignalSnapshot(id: string): Promise<AggregatedSignals> {
  const row = await prisma.generationSignalSnapshot.findUnique({ where: { id } });
  if (!row) throw new AppError(404, 'SIGNAL_SNAPSHOT_MISSING', `Signal snapshot ${id} not found`);
  if (sha256Hex(canonicalJson(row.payload)) !== row.contentHash) {
    throw new AppError(500, 'SIGNAL_SNAPSHOT_CORRUPT', `Signal snapshot ${id} failed its hash check`);
  }
  const p = row.payload as any;
  // jsonSafe/JSON turned the Date into a string; consumers call getTime().
  return { ...p, aggregatedAt: new Date(p.aggregatedAt) } as AggregatedSignals;
}
