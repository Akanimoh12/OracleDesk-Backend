/**
 * Position valuation on the FPMM (#78).
 *
 * A position is a number of outcome shares, each redeemable for 1 collateral
 * unit if its outcome wins. Before resolution it is worth, in order of
 * realism:
 *   - mid value:         shares × price      (what the quoted price implies)
 *   - liquidation value: what selling all shares into the pool returns now
 *     (`collateralOutForShares`, rounded down, fee included)
 * Risk controls use liquidation value; the API reports both. Several positions
 * in one market are each valued by their own shares: selling them together
 * returns less than the sum, because each sale moves the pool.
 *
 * All arithmetic is bigint. Reserves come from the newest indexed market-core
 * `Trade` event (which carries the post-trade reserves) and fall back to
 * `get_market`; `fee_bps` is fixed at market creation and cached.
 */
import type { Prisma } from '@prisma/client';
import { now as clockNow } from '../lib/clock';
import { config } from '../config';
import { prisma } from '../lib/prisma';
import { logger } from '../lib/logger';
import { bigintToDecimalString, decimalToBigint, toDisplayUsdc } from '../lib/amounts';
import { BPS, MathError, collateralOutForShares, priceYesBps, settleValue } from '../generated/fpmm';
import { getMarketTwap, getOnChainMarket } from './chain.service';
import { rpcServer } from './stellar/clients';
import { ChainError } from './stellar/errors';
import { indexerStatus } from './indexer.service';

export type OutcomeName = 'YES' | 'NO';
export type ValuationSource = 'indexed' | 'rpc';

export interface MarketReserves {
  reserveYes: bigint;
  reserveNo: bigint;
  feeBps: bigint;
  asOfLedger: number;
  source: ValuationSource;
}

export interface PositionValue {
  /** Price of the held outcome in basis points. */
  priceBps: bigint;
  midValueRaw: bigint;
  /** What selling every share now returns; 0 when the pool can't absorb it. */
  liquidationValueRaw: bigint;
  /** liquidationValueRaw − costBasisRaw. */
  unrealisedPnlRaw: bigint;
  /** True when the pool cannot absorb a sale of all shares (liquidation is then 0). */
  illiquid: boolean;
  /** Value of the shares if the market resolved yes / no / void. */
  settlementValueRaw: { yes: bigint; no: bigint; void: bigint };
}

export function valuePosition(
  outcome: OutcomeName,
  sharesRaw: bigint,
  costBasisRaw: bigint,
  r: MarketReserves,
): PositionValue {
  const yesBps = priceYesBps(r.reserveYes, r.reserveNo);
  const priceBps = outcome === 'YES' ? yesBps : BPS - yesBps;
  const midValueRaw = (sharesRaw * priceBps) / BPS;

  // The sold side's reserve first: swapping these is the classic bug.
  const [rSold, rOther] = outcome === 'YES' ? [r.reserveYes, r.reserveNo] : [r.reserveNo, r.reserveYes];
  let liquidationValueRaw = 0n;
  let illiquid = false;
  if (sharesRaw > 0n) {
    try {
      liquidationValueRaw = collateralOutForShares(rSold, rOther, sharesRaw, r.feeBps);
    } catch (err) {
      if (!(err instanceof MathError)) throw err;
      illiquid = true;
    }
  }

  const [yesShares, noShares] = outcome === 'YES' ? [sharesRaw, 0n] : [0n, sharesRaw];
  return {
    priceBps,
    midValueRaw,
    liquidationValueRaw,
    unrealisedPnlRaw: liquidationValueRaw - costBasisRaw,
    illiquid,
    settlementValueRaw: {
      yes: settleValue('yes', yesShares, noShares),
      no: settleValue('no', yesShares, noShares),
      void: settleValue('void', yesShares, noShares),
    },
  };
}

// ─── Reserves ────────────────────────────────────────────────────────────────

export interface ReserveDeps {
  /** Newest indexed Trade event of a market, or null. */
  newestTradeEvent(onChainMarketId: bigint): Promise<{ ledger: number; params: Record<string, any> } | null>;
  getMarket(onChainMarketId: bigint): Promise<{ reserve_yes: bigint; reserve_no: bigint; fee_bps: number | bigint }>;
  /** Whether the indexer is demonstrably keeping up (so the newest event is current). */
  indexerFresh(maxAgeLedgers: number): boolean;
  /** Latest ledger sequence, used as effective ledger for the RPC reserve path (#422). */
  getLatestLedger?(): Promise<{ sequence: number }>;
}

/** Seconds per ledger on Stellar, to turn "ledgers behind" into a wall-clock age. */
const LEDGER_SECS = 5;
export const DEFAULT_MAX_AGE_LEDGERS = 120;

export const defaultReserveDeps: ReserveDeps = {
  async newestTradeEvent(onChainMarketId) {
    // Raw SQL so the planner can use the (params->>'market_id') expression index.
    const rows = await prisma.$queryRaw<Array<{ ledger: number; params: Record<string, any> }>>`
      SELECT "ledger", "params" FROM chain_events
      WHERE "eventName" = 'Trade' AND "contractName" = 'marketCore'
        AND params->>'market_id' = ${onChainMarketId.toString()}
      ORDER BY "ledger" DESC, "id" DESC
      LIMIT 1`;
    return rows[0] ?? null;
  },
  getMarket: (id) => getOnChainMarket(id),
  indexerFresh(maxAgeLedgers) {
    const status = indexerStatus();
    if (!status.enabled || status.lastLedger === null || !status.updatedAt) return false;
    return Date.now() - Date.parse(status.updatedAt) <= maxAgeLedgers * LEDGER_SECS * 1000;
  },
  getLatestLedger: () => rpcServer.getLatestLedger(),
};

const feeCache = new Map<string, bigint>();
export function clearFeeCacheForTest(): void {
  feeCache.clear();
}

async function cachedFeeBps(id: bigint, deps: ReserveDeps): Promise<bigint> {
  const cached = feeCache.get(id.toString());
  if (cached !== undefined) return cached;
  const feeBps = BigInt((await deps.getMarket(id)).fee_bps);
  feeCache.set(id.toString(), feeBps);
  return feeBps;
}

/**
 * Current reserves of a market: the newest indexed Trade event when the
 * indexer is keeping up, otherwise `get_market`.
 */
export async function latestReserves(
  onChainMarketId: bigint,
  maxAgeLedgers = DEFAULT_MAX_AGE_LEDGERS,
  deps: ReserveDeps = defaultReserveDeps,
): Promise<MarketReserves> {
  if (deps.indexerFresh(maxAgeLedgers)) {
    try {
      const event = await deps.newestTradeEvent(onChainMarketId);
      if (event && event.params.reserve_yes !== undefined && event.params.reserve_no !== undefined) {
        return {
          reserveYes: BigInt(event.params.reserve_yes),
          reserveNo: BigInt(event.params.reserve_no),
          feeBps: await cachedFeeBps(onChainMarketId, deps),
          asOfLedger: event.ledger,
          source: 'indexed',
        };
      }
    } catch (err) {
      logger.warn(
        { err: err instanceof Error ? err.message : err, onChainMarketId: onChainMarketId.toString() },
        'Indexed reserves unavailable; falling back to get_market',
      );
    }
  }
  const market = await deps.getMarket(onChainMarketId);
  const feeBps = BigInt(market.fee_bps);
  feeCache.set(onChainMarketId.toString(), feeBps);
  return {
    reserveYes: BigInt(market.reserve_yes),
    reserveNo: BigInt(market.reserve_no),
    feeBps,
    asOfLedger: 0,
    source: 'rpc',
  };
}

// ─── Mark to market ──────────────────────────────────────────────────────────

interface MarkInputs {
  id: string;
  direction: OutcomeName;
  sharesRaw: Prisma.Decimal;
  costBasisRaw: Prisma.Decimal | null;
  realisedPnlRaw: Prisma.Decimal;
}

async function writeMark(p: MarkInputs, reserves: MarketReserves, now: Date): Promise<'WRITTEN' | 'CONFLICT'> {
  const shares = decimalToBigint(p.sharesRaw);
  const cost = p.costBasisRaw == null ? 0n : decimalToBigint(p.costBasisRaw);
  const v = valuePosition(p.direction, shares, cost, reserves);
  const realised = decimalToBigint(p.realisedPnlRaw);
  const res = await prisma.position.updateMany({
    where: {
      id: p.id,
      status: 'OPEN',
      sharesRaw: p.sharesRaw,
      costBasisRaw: p.costBasisRaw,
      realisedPnlRaw: p.realisedPnlRaw,
      market: { status: { notIn: ['RESOLVED', 'CANCELLED'] } },
    },
    data: {
      markPriceBps: Number(v.priceBps),
      markValueRaw: bigintToDecimalString(v.midValueRaw),
      liquidationValueRaw: bigintToDecimalString(v.liquidationValueRaw),
      unrealisedPnlRaw: bigintToDecimalString(v.unrealisedPnlRaw),
      markedAt: now,
      valuationSource: reserves.source,
      illiquid: v.illiquid,
      // Display floats only.
      currentPrice: Number(v.priceBps) / 10_000,
      pnl: toDisplayUsdc(realised + v.unrealisedPnlRaw),
    },
  });
  return res.count === 1 ? 'WRITTEN' : 'CONFLICT';
}

async function readReservesWithFreshness(
  onChainMarketId: bigint,
  deps: ReserveDeps,
): Promise<MarketReserves | null> {
  const beforeLedger = deps.getLatestLedger
    ? (await deps.getLatestLedger().catch(() => ({ sequence: 0 }))).sequence
    : 0;
  let reserves = await latestReserves(onChainMarketId, DEFAULT_MAX_AGE_LEDGERS, deps);
  let effectiveLedger = reserves.source === 'indexed' ? reserves.asOfLedger : beforeLedger;
  const newest = await deps.newestTradeEvent(onChainMarketId).catch(() => null);
  if (newest && newest.ledger > effectiveLedger) {
    const retryBeforeLedger = deps.getLatestLedger
      ? (await deps.getLatestLedger().catch(() => ({ sequence: 0 }))).sequence
      : newest.ledger;
    reserves = await latestReserves(onChainMarketId, DEFAULT_MAX_AGE_LEDGERS, deps);
    effectiveLedger = reserves.source === 'indexed' ? reserves.asOfLedger : retryBeforeLedger;
    const newestAfter = await deps.newestTradeEvent(onChainMarketId).catch(() => null);
    if (newestAfter && newestAfter.ledger > effectiveLedger) {
      return null;
    }
  }
  return reserves;
}

/**
 * Marks every OPEN position that has shares and an on-chain market. Reserves
 * are read once per market, and every write is guarded by the exact valuation
 * inputs it was computed from (#422). A market that can't be read or has
 * stale reserves is skipped so one bad market never aborts the cycle.
 */
export async function markOpenPositions(
  deps: ReserveDeps = defaultReserveDeps,
  now = clockNow(),
): Promise<{ marked: number; skippedMarkets: number; conflicts: number; skippedClosed: number }> {
  const positions = await prisma.position.findMany({
    where: { status: 'OPEN', sharesRaw: { not: null } },
    include: { market: { select: { id: true, onChainMarketId: true, status: true } } },
  });

  const byMarket = new Map<string, typeof positions>();
  for (const p of positions) {
    if (p.market.onChainMarketId === null) continue;
    // Resolved or voided markets are closed by the indexer side effect.
    if (p.market.status === 'RESOLVED' || p.market.status === 'CANCELLED') continue;
    const key = p.market.onChainMarketId.toString();
    byMarket.set(key, [...(byMarket.get(key) ?? []), p]);
  }

  let marked = 0;
  let skippedMarkets = 0;
  let conflicts = 0;
  let skippedClosed = 0;
  for (const [key, group] of byMarket) {
    let reserves: MarketReserves | null;
    try {
      reserves = await readReservesWithFreshness(BigInt(key), deps);
    } catch (err) {
      skippedMarkets++;
      logger.warn(
        { err: err instanceof Error ? err.message : err, onChainMarketId: key },
        'Could not read reserves; positions keep their last mark',
      );
      continue;
    }
    if (!reserves) {
      skippedMarkets++;
      logger.debug({ onChainMarketId: key }, 'Reserves superseded by newer indexed Trade; skipping market mark');
      continue;
    }
    for (const p of group) {
      let outcome = await writeMark(p as unknown as MarkInputs, reserves, now);
      if (outcome === 'CONFLICT') {
        conflicts++;
        logger.debug({ positionId: p.id, onChainMarketId: key }, 'markOpenPositions: write conflicted, re-reading once');
        const fresh = await prisma.position.findUnique({
          where: { id: p.id },
          select: {
            id: true,
            direction: true,
            status: true,
            sharesRaw: true,
            costBasisRaw: true,
            realisedPnlRaw: true,
            market: { select: { status: true } },
          },
        });
        if (
          !fresh ||
          fresh.status !== 'OPEN' ||
          fresh.sharesRaw == null ||
          fresh.market?.status === 'RESOLVED' ||
          fresh.market?.status === 'CANCELLED'
        ) {
          skippedClosed++;
          continue;
        }
        outcome = await writeMark(fresh as unknown as MarkInputs, reserves, now);
        if (outcome === 'CONFLICT') {
          conflicts++;
          skippedClosed++;
          logger.debug({ positionId: p.id, onChainMarketId: key }, 'markOpenPositions: second conflict, skipping');
          continue;
        }
      }
      marked++;
    }
  }
  return { marked, skippedMarkets, conflicts, skippedClosed };
}

// ─── Market-core TWAP mark (#292) ────────────────────────────────────────────

export interface TwapDeps {
  twap(onChainMarketId: bigint, windowSecs: bigint): Promise<number>;
  countObservations(onChainMarketId: bigint, since: Date): Promise<number>;
}

export const defaultTwapDeps: TwapDeps = {
  twap: (id, windowSecs) => getMarketTwap(id, windowSecs),
  async countObservations(onChainMarketId, since) {
    const rows = await prisma.$queryRaw<Array<{ n: number }>>`
      SELECT count(*)::int AS n FROM chain_events
      WHERE "eventName" = 'Trade' AND "contractName" = 'marketCore'
        AND params->>'market_id' = ${onChainMarketId.toString()}
        AND "createdAt" >= ${since}`;
    return Number(rows[0]?.n ?? 0);
  },
};

export interface TwapMarkResult {
  yesBps: number | null;
  source: 'twap' | 'spot_fallback';
  fallbackReason?: 'NotSupported' | 'ObservationTooOld' | 'InsufficientObservations' | 'RpcError';
  windowSecs: number;
  observations: number;
}

/**
 * Reads the market-core TWAP over `TWAP_WINDOW_SECS` when at least
 * `TWAP_MIN_OBSERVATIONS` exist. Falls back explicitly to spot on
 * pre-accumulator markets (`NotSupported`), young rings (`ObservationTooOld`),
 * sparse trading (`InsufficientObservations`), or RPC errors.
 */
export async function twapMark(
  onChainMarketId: bigint,
  opts: { windowSecs?: number; minObservations?: number; deps?: TwapDeps; now?: Date } = {},
): Promise<TwapMarkResult> {
  const windowSecs = opts.windowSecs ?? config.TWAP_WINDOW_SECS;
  const minObservations = opts.minObservations ?? config.TWAP_MIN_OBSERVATIONS;
  const deps = opts.deps ?? defaultTwapDeps;
  const now = opts.now ?? clockNow();

  let observations = 0;
  if (minObservations > 1) {
    try {
      const since = new Date(now.getTime() - windowSecs * 1000);
      observations = await deps.countObservations(onChainMarketId, since);
    } catch {
      observations = 0;
    }
    if (observations < minObservations) {
      return {
        yesBps: null,
        source: 'spot_fallback',
        fallbackReason: 'InsufficientObservations',
        windowSecs,
        observations,
      };
    }
  }

  try {
    const yesBps = await deps.twap(onChainMarketId, BigInt(windowSecs));
    return { yesBps: Number(yesBps), source: 'twap', windowSecs, observations };
  } catch (err) {
    const contractErr = err instanceof ChainError ? err.contractError : null;
    const fallbackReason =
      contractErr === 'NotSupported'
        ? 'NotSupported'
        : contractErr === 'ObservationTooOld'
          ? 'ObservationTooOld'
          : 'RpcError';
    logger.debug(
      { onChainMarketId: onChainMarketId.toString(), fallbackReason, err: err instanceof Error ? err.message : err },
      'TWAP unavailable; falling back to spot mark',
    );
    return { yesBps: null, source: 'spot_fallback', fallbackReason, windowSecs, observations };
  }
}

/** Values a position at a given YES price in bps (e.g. from TWAP). */
export function valuePositionAtPrice(
  outcome: OutcomeName,
  sharesRaw: bigint,
  costBasisRaw: bigint,
  yesBps: bigint,
): { priceBps: bigint; midValueRaw: bigint; unrealisedPnlRaw: bigint } {
  const priceBps = outcome === 'YES' ? yesBps : BPS - yesBps;
  const midValueRaw = (sharesRaw * priceBps) / BPS;
  return {
    priceBps,
    midValueRaw,
    unrealisedPnlRaw: midValueRaw - costBasisRaw,
  };
}
