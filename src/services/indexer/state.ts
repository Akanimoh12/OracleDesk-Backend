import { indexerFreshness, type IndexerFreshness } from '../../lib/freshness';
import { sha256Hex } from '../../utils/hash.util';
import { openGaps, isTainted } from './gaps';

/** Longest a pod may reuse one snapshot before reading Postgres again. */
const STATE_CACHE_MS = 2_000;

export interface IndexerState {
  /** Depends only on the set of open gaps, so every pod derives the same value. */
  gapVersion: string;
  indexerStale: boolean;
  indexer: IndexerFreshness | null;
}

let cached: { state: IndexerState; at: number } | null = null;

export function clearIndexerStateCache(): void {
  cached = null;
}

export async function readIndexerState(): Promise<IndexerState> {
  if (cached && Date.now() - cached.at < STATE_CACHE_MS) return cached.state;
  const [gaps, indexer] = await Promise.all([openGaps().catch(() => null), indexerFreshness()]);
  const state: IndexerState = {
    gapVersion: gaps ? sha256Hex(gaps.map((g) => g.id).sort().join(',')) : 'unknown',
    // An unreadable gap table is never reported as "no gaps".
    indexerStale: gaps === null || isTainted(gaps),
    indexer,
  };
  if (gaps !== null) cached = { state, at: Date.now() };
  return state;
}
