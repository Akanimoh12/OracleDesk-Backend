import { indexerLag, latestLedgerView } from '../services/chain-freshness.service';

export type FreshnessSource = 'db' | 'indexed' | 'chain-cache' | 'rpc' | 'mixed';

export interface IndexerFreshness {
  lastLedger: number | null;
  lagLedgers: number | null;
  stale: boolean;
}

/** Indexer lag against the current ledger; null when it cannot be read. */
export async function indexerFreshness(): Promise<IndexerFreshness | null> {
  try {
    const view = await latestLedgerView();
    const lag = await indexerLag(view);
    return {
      lastLedger: lag.cursorLedger,
      lagLedgers: lag.lagLedgers,
      stale: lag.lagLedgers !== null && lag.lagLedgers > 12,
    };
  } catch {
    // Freshness must never make an otherwise healthy read fail.
    return null;
  }
}

/** Build the stable freshness metadata shared by chain-derived endpoints. */
export async function freshnessMeta(
  source: FreshnessSource,
  asOfLedger: number | null,
  indexer?: IndexerFreshness | null,
): Promise<{ freshness: Record<string, unknown> }> {
  return {
    freshness: {
      source,
      asOfLedger,
      ledgerClosedAt: null,
      indexer: indexer === undefined ? await indexerFreshness() : indexer,
    },
  };
}
