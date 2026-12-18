/**
 * Daily, chain-only transparency report (#159, #299).
 *
 * The report is a deterministic JSON document (schema v2) computed from chain
 * reads and `chain_events`. Prisma float models are never used.
 * Amounts are decimal strings in base units. The document is pinned, its
 * sha256 is published through the reasoning registry under the documented
 * sentinel market id, and a row is persisted for the public index.
 */
import dayjs from 'dayjs';
import { v4 as uuidv4 } from 'uuid';
import { Contract, xdr } from '@stellar/stellar-sdk';
import utc from 'dayjs/plugin/utc';
import { config } from '../config';
import { CONTRACTS } from '../config/contracts';
import { prisma } from '../lib/prisma';
import { logger } from '../lib/logger';
import { getCycleId } from '../lib/request-context';
import { withTimeout } from '../lib/resilience';
import { AppError } from '../middlewares/error.middleware';
import { priceYesBps, collateralOutForShares, settleValue, type Settlement } from '../generated/fpmm';
import type { Market as OnChainMarket, Position } from '../generated/market-core';
import { agentSigner, rpcServer } from './stellar/clients';
import { ChainPendingError } from './stellar/errors';
import {
  getOnChainMarket,
  getPosition,
  marketCount,
  treasuryAvailableCapital,
  treasuryConfig,
  treasuryDailyUsage,
  treasuryMarketValuation,
  treasuryOpenMarkets,
  usdcBalance,
} from './chain.service';
import {
  readTreasuryAccounting,
  type AccountingFlag,
  type TreasuryAccounting,
} from './treasury-accounting.service';
import { pinJson, prepareDocument } from './ipfs.service';
import { anchorRefs } from './pin-ledger.service';
import { publishPinnedDocument } from './trace-publish.service';
import { raiseOpsAlert } from './ops-alerts/engine';
import {
  DEFAULT_METHOD_DOC,
  createLiveReportChainReader,
  type ReportChainReader,
  type ReportContracts,
} from './report-chain-reader';

dayjs.extend(utc);

/** u64::MAX: reports are not about one market, so they use a sentinel. */
export const REPORT_MARKET_ID = 18446744073709551615n;
export const REPORT_KIND = 'oracledesk.transparency-report';
export const REPORT_SCHEMA_VERSION = 2;

export type ReconciliationFlag = AccountingFlag | 'NAV_DIFF_EXCEEDS_TOLERANCE';

export interface ReportMarket {
  marketId: string;
  status: 'Open' | 'Resolved:Yes' | 'Resolved:No' | 'Void';
  createdByTreasury: boolean;
  position: { yesRaw: string; noRaw: string };
  reserves: { yesRaw: string; noRaw: string };
  priceYesBps: number;
  markValueRaw: string;
  liquidationValueRaw: string;
  settlementValueRaw: string | null;
  lpRemainderRaw?: string;
  archived?: boolean;
}

export interface ReportChainBlock {
  navRaw: string;
  liquidRaw: string;
  yieldPrincipalRaw: string;
  yieldValueShares: string | null;
  queueReservedRaw: string;
  netExposureRaw: string;
  ledger: number;
}

export interface ReportReconciliationMarket {
  marketId: string;
  chainFloorRaw: string;
  recomputedFloorRaw: string;
  diffRaw: string;
}

export interface ReportReconciliationBlock {
  navDiffRaw: string;
  perMarket: ReportReconciliationMarket[];
  flags: ReconciliationFlag[];
}

export interface TransparencyReportV2 {
  kind: typeof REPORT_KIND;
  schemaVersion: typeof REPORT_SCHEMA_VERSION;
  network: string;
  contracts: { treasury: string; marketCore: string; usdc: string; reasoningRegistry: string };
  agent: string;
  period: { from: string; to: string };
  anchor: { ledger: number; closedAt: string };
  consistency: 'exact' | 'best_effort';
  treasury: {
    usdcBalanceRaw: string;
    availableCapitalRaw: string;
    riskConfig: { maxTradeRaw: string; maxMarketRaw: string; maxDailyRaw: string };
    dailyUsage: { amountRaw: string; dayStart: number };
  };
  chain: ReportChainBlock;
  reconciliation: ReportReconciliationBlock;
  markets: ReportMarket[];
  totals: { positionsMarkRaw: string; positionsLiquidationRaw: string; navRaw: string };
  period_flows: {
    coverage: { fromLedger: number; toLedger: number; complete: boolean; gaps: Array<[number, number]> };
    tradesBoughtRaw: string;
    tradesSoldRaw: string;
    feesPaidRaw: string;
    redeemedRaw: string;
    feesCollectedRaw: string;
    seedDeployedRaw: string;
    tradeCount: number;
  };
  traces: { total: number; byAction: Record<string, number> };
  method: { version: '2'; doc: string };
  previous: { onChainTraceId: string; traceHash: string } | null;
}

/** Backwards-compatible alias. */
export type TransparencyReportV1 = TransparencyReportV2;

function statusLabel(status: OnChainMarket['status']): ReportMarket['status'] {
  if (status.tag === 'Open') return 'Open';
  if (status.tag === 'Void') return 'Void';
  return status.values[0].tag === 'Yes' ? 'Resolved:Yes' : 'Resolved:No';
}

function settlementKind(label: ReportMarket['status']): Settlement | null {
  if (label === 'Resolved:Yes') return 'yes';
  if (label === 'Resolved:No') return 'no';
  if (label === 'Void') return 'void';
  return null;
}

const minBig = (a: bigint, b: bigint) => (a < b ? a : b);

export function markValueRaw(yes: bigint, no: bigint, yesBps: number): string {
  const p = BigInt(yesBps);
  return ((yes * p + no * (10_000n - p)) / 10_000n).toString();
}

export function liquidationValueRaw(
  reserveYes: bigint,
  reserveNo: bigint,
  yes: bigint,
  no: bigint,
  feeBps: bigint,
): string {
  let total = 0n;
  if (yes > 0n) total += collateralOutForShares(reserveYes, reserveNo, yes, feeBps);
  if (no > 0n) total += collateralOutForShares(reserveNo, reserveYes, no, feeBps);
  return total.toString();
}

export function settlementValueRaw(label: ReportMarket['status'], yes: bigint, no: bigint): string | null {
  const kind = settlementKind(label);
  return kind ? settleValue(kind, yes, no).toString() : null;
}

export interface RawMarketSnapshot {
  marketId: bigint;
  market: OnChainMarket;
  position: Position;
  archived?: boolean;
}

/**
 * Outcome-independent floor valuation for a market position (ADR 0005, #299):
 * - Open market: `min(yes, no)` for shares held, plus `min(reserve_yes, reserve_no)`
 *   for unclaimed LP pools created by the treasury.
 * - Final market: `settleValue(kind, yes, no)` plus unclaimed LP settlement.
 */
export function marketFloorRaw(snapshot: RawMarketSnapshot, treasuryAddress: string): bigint {
  const label = statusLabel(snapshot.market.status);
  const yes = BigInt(snapshot.position.yes);
  const no = BigInt(snapshot.position.no);
  const resYes = BigInt(snapshot.market.reserve_yes);
  const resNo = BigInt(snapshot.market.reserve_no);
  const kind = settlementKind(label);
  const isUnclaimedLp = !snapshot.market.lp_claimed && snapshot.market.creator === treasuryAddress;

  if (kind) {
    const posFloor = settleValue(kind, yes, no);
    const lpFloor = isUnclaimedLp ? settleValue(kind, resYes, resNo) : 0n;
    return posFloor + lpFloor;
  }

  const posFloor = minBig(yes, no);
  const lpFloor = isUnclaimedLp ? minBig(resYes, resNo) : 0n;
  return posFloor + lpFloor;
}

/** Pure valuation step, shared by the builder and tests. */
export function valueMarket(snapshot: RawMarketSnapshot, treasuryAddress: string): ReportMarket {
  const label = statusLabel(snapshot.market.status);
  const yesBps = Number(priceYesBps(BigInt(snapshot.market.reserve_yes), BigInt(snapshot.market.reserve_no)));
  const yes = BigInt(snapshot.position.yes);
  const no = BigInt(snapshot.position.no);
  const kind = settlementKind(label);
  const lpRemainder =
    kind && !snapshot.market.lp_claimed && snapshot.market.creator === treasuryAddress
      ? settleValue(kind, BigInt(snapshot.market.reserve_yes), BigInt(snapshot.market.reserve_no)).toString()
      : undefined;
  return {
    marketId: snapshot.marketId.toString(),
    status: label,
    createdByTreasury: snapshot.market.creator === treasuryAddress,
    position: { yesRaw: yes.toString(), noRaw: no.toString() },
    reserves: { yesRaw: BigInt(snapshot.market.reserve_yes).toString(), noRaw: BigInt(snapshot.market.reserve_no).toString() },
    priceYesBps: yesBps,
    markValueRaw: markValueRaw(yes, no, yesBps),
    liquidationValueRaw: liquidationValueRaw(
      BigInt(snapshot.market.reserve_yes),
      BigInt(snapshot.market.reserve_no),
      yes,
      no,
      BigInt(snapshot.market.fee_bps),
    ),
    settlementValueRaw: settlementValueRaw(label, yes, no),
    ...(lpRemainder !== undefined ? { lpRemainderRaw: lpRemainder } : {}),
    ...(snapshot.archived ? { archived: true } : {}),
  };
}

export function totalsFor(markets: ReportMarket[], usdcBalanceRaw: string) {
  const mark = markets.reduce((sum, m) => sum + BigInt(m.markValueRaw), 0n);
  const liquidation = markets.reduce((sum, m) => sum + BigInt(m.liquidationValueRaw), 0n);
  const nav = BigInt(usdcBalanceRaw) + mark;
  return {
    positionsMarkRaw: mark.toString(),
    positionsLiquidationRaw: liquidation.toString(),
    navRaw: nav.toString(),
  };
}

export interface ReportInputs {
  date: string;
  network: string;
  contracts: TransparencyReportV2['contracts'];
  agent: string;
  anchor: { ledger: number; closedAt: string };
  consistency: 'exact' | 'best_effort';
  treasury: TransparencyReportV2['treasury'];
  chain?: ReportChainBlock;
  reconciliation?: ReportReconciliationBlock;
  markets: ReportMarket[];
  periodFlows: TransparencyReportV2['period_flows'];
  traces: TransparencyReportV2['traces'];
  previous: TransparencyReportV2['previous'];
  methodDoc: string;
}

export function buildReportDocument(input: ReportInputs): TransparencyReportV2 {
  const chain: ReportChainBlock = input.chain ?? {
    navRaw: input.treasury.usdcBalanceRaw,
    liquidRaw: input.treasury.usdcBalanceRaw,
    yieldPrincipalRaw: '0',
    yieldValueShares: null,
    queueReservedRaw: '0',
    netExposureRaw: '0',
    ledger: input.anchor.ledger,
  };
  const reconciliation: ReportReconciliationBlock = input.reconciliation ?? {
    navDiffRaw: '0',
    perMarket: [],
    flags: [],
  };

  return {
    kind: REPORT_KIND,
    schemaVersion: REPORT_SCHEMA_VERSION,
    network: input.network,
    contracts: input.contracts,
    agent: input.agent,
    period: { from: `${input.date}T00:00:00.000Z`, to: `${input.date}T23:59:59.999Z` },
    anchor: input.anchor,
    consistency: input.consistency,
    treasury: input.treasury,
    chain,
    reconciliation,
    markets: input.markets,
    totals: totalsFor(input.markets, input.treasury.usdcBalanceRaw),
    period_flows: input.periodFlows,
    traces: input.traces,
    method: { version: '2', doc: input.methodDoc },
    previous: input.previous,
  };
}

export interface ReportDeps {
  reader?: ReportChainReader;
  network?: string;
  contracts?: ReportContracts;
  useTraceCache?: boolean;
  now?: () => Date;
  latestLedger?: () => Promise<number>;
  ledgerClosedAt?: (ledger: number) => Promise<string>;
  marketCount?: () => Promise<bigint>;
  openMarkets?: () => Promise<bigint[] | null>;
  getMarket?: (id: bigint) => Promise<OnChainMarket>;
  getPosition?: (id: bigint, holder: string) => Promise<Position>;
  marketValuation?: (id: bigint) => Promise<bigint>;
  treasuryConfig?: () => Promise<{ agent: string; max_daily: bigint; max_market: bigint; max_trade: bigint }>;
  dailyUsage?: () => Promise<{ amount: bigint; day_start: bigint }>;
  availableCapital?: () => Promise<bigint>;
  usdcBalance?: (holder: string) => Promise<bigint>;
  traceCount?: () => Promise<bigint>;
  getTrace?: (id: bigint) => Promise<{ agent: string; action: string }>;
  chainEvents?: (from: Date, to: Date) => Promise<Array<{ contractName: string; eventName: string; ledger: number; ledgerClosedAt: Date; params: unknown }>>;
  indexerCursor?: () => Promise<number | null>;
  previousReport?: (date: string) => Promise<{ onChainTraceId: bigint | null; hash: string } | null>;
  methodDoc?: string;
  ledgerEntries?: () => Promise<Array<{ lastModifiedLedgerSeq: number }>>;
}

const SNAPSHOT_ATTEMPTS = 3;

/** Treasury instance entry's lastModifiedLedgerSeq, used for drift detection. */
async function treasuryInstanceEntries(): Promise<Array<{ lastModifiedLedgerSeq: number }>> {
  try {
    const key = (xdr.LedgerKey.contractData as any)({
      contract: new Contract(CONTRACTS.treasury).address(),
      key: xdr.ScVal.scvLedgerKeyContractInstance(),
      durability: xdr.ContractDataDurability.persistent(),
    });
    const res = await withTimeout('rpc-read', () => rpcServer.getLedgerEntries(key));
    return (res.entries ?? []).map((entry) => ({ lastModifiedLedgerSeq: (entry as any).lastModifiedLedgerSeq ?? 0 }));
  } catch {
    return [];
  }
}

function eventParams(event: { params: unknown }): Record<string, unknown> {
  return (event.params ?? {}) as Record<string, unknown>;
}

export async function buildReportForDate(date: string, deps: ReportDeps = {}): Promise<TransparencyReportV1> {
  const reader = deps.reader ?? createLiveReportChainReader();
  const getLatest = deps.latestLedger ?? (() => reader.latestLedger());
  const getLedgerClosedAt = deps.ledgerClosedAt ?? (
    deps.reader
      ? (ledger: number) => reader.ledgerClosedAt(ledger)
      : deps.latestLedger
        ? async () => (deps.now ? deps.now() : new Date()).toISOString()
        : (ledger: number) => reader.ledgerClosedAt(ledger)
  );
  const count = deps.marketCount ?? (() => reader.marketCount());
  const market = deps.getMarket ?? ((id: bigint) => reader.getMarket(id));
  const position = deps.getPosition ?? ((id: bigint, holder: string) => reader.getPosition(id, holder));
  const risk = deps.treasuryConfig ?? (() => reader.treasuryConfig());
  const usage = deps.dailyUsage ?? (() => reader.dailyUsage());
  const available = deps.availableCapital ?? (() => reader.availableCapital());
  const readUsdcBalance = deps.usdcBalance ?? (
    deps.reader
      ? (holder: string) => reader.usdcBalance(holder)
      : deps.availableCapital
        ? async () => available()
        : (holder: string) => reader.usdcBalance(holder)
  );
  const entries = deps.ledgerEntries ?? (() => reader.ledgerEntries());
  const readTraceCount = deps.traceCount ?? (() => reader.traceCount());
  const getTrace = deps.getTrace ?? ((id: bigint) => reader.getTrace(id));
  const chainEvents = deps.chainEvents ?? ((from: Date, to: Date) => reader.chainEvents(from, to));
  const indexerCursor = deps.indexerCursor ?? (() => reader.indexerCursor());
  const previousReport = deps.previousReport ?? ((d: string) => reader.previousReport(d));
  const useTraceCache = deps.useTraceCache ?? (deps.reader ? reader.useTraceCache : !deps.getTrace);

  const [riskCfg, daily, capital] = await Promise.all([risk(), usage(), available()]);
  const treasuryAddress = (riskCfg as { agent: string }).agent;
  const usdcBalance = await readUsdcBalance(treasuryAddress);

  let consistency: 'exact' | 'best_effort' = 'exact';
  let anchor = 0;
  let snapshots: RawMarketSnapshot[] = [];

  for (let attempt = 1; attempt <= SNAPSHOT_ATTEMPTS; attempt++) {
    const l0 = await getLatest();
    const touched = await entries();

    // Prefer the treasury's open-market index (#299) to avoid an O(market_count) scan;
    // fall back to enumerating 0..market_count only when the index is unavailable.
    const openIds = await readOpenMarkets().catch(() => null);
    let candidateIds: bigint[];
    if (openIds !== null) {
      candidateIds = openIds;
    } else {
      const total = await count();
      candidateIds = [];
      for (let i = 0n; i < total; i++) candidateIds.push(i);
    }

    const next: RawMarketSnapshot[] = [];
    for (let i = 0n; i < total; i++) {
      const [m, p] = await Promise.all([market(i), position(i, treasuryAddress)]);
      const held = BigInt(p.yes) > 0n || BigInt(p.no) > 0n;
      if (m.creator === treasuryAddress || held) next.push({ marketId: i, market: m, position: p });
    }
    const l1 = await getLatest();
    snapshots = next;
    anchor = l1;
    const modifiedDuringSnapshot = touched.some((entry) => entry.lastModifiedLedgerSeq > l0);
    if (l1 <= l0 && !modifiedDuringSnapshot) {
      consistency = 'exact';
      break;
    }
    if (attempt === SNAPSHOT_ATTEMPTS) consistency = 'best_effort';
  }

  const anchorClosedAt = await getLedgerClosedAt(anchor);
  const markets = snapshots.map((snapshot) => valueMarket(snapshot, treasuryAddress));

  // Per-market floor reconciliation (#299): compare chain market_valuation(id)
  // against the independently recomputed outcome-independent floor.
  const perMarket: ReportReconciliationMarket[] = await Promise.all(
    snapshots.map(async (snapshot) => {
      const recomputedFloor = marketFloorRaw(snapshot, treasuryAddress);
      const chainFloor = await readMarketValuation(snapshot.marketId).catch(() => recomputedFloor);
      return {
        marketId: snapshot.marketId.toString(),
        chainFloorRaw: chainFloor.toString(),
        recomputedFloorRaw: recomputedFloor.toString(),
        diffRaw: (chainFloor - recomputedFloor).toString(),
      };
    }),
  );

  const chainBlock: ReportChainBlock = accountingResult
    ? {
        navRaw: accountingResult.navRaw.toString(),
        liquidRaw: accountingResult.liquidRaw.toString(),
        yieldPrincipalRaw: accountingResult.yieldPrincipalRaw.toString(),
        yieldValueShares: accountingResult.yieldValueShares !== null ? accountingResult.yieldValueShares.toString() : null,
        queueReservedRaw: accountingResult.queueReservedRaw.toString(),
        netExposureRaw: accountingResult.netExposureRaw.toString(),
        ledger: accountingResult.ledger || anchor,
      }
    : {
        navRaw: (usdcBalanceRawBig + perMarket.reduce((sum, m) => sum + BigInt(m.recomputedFloorRaw), 0n)).toString(),
        liquidRaw: usdcBalanceRawBig.toString(),
        yieldPrincipalRaw: '0',
        yieldValueShares: null,
        queueReservedRaw: '0',
        netExposureRaw: '0',
        ledger: anchor,
      };

  const recomputedFloorTotal = perMarket.reduce((sum, m) => sum + BigInt(m.recomputedFloorRaw), 0n);
  const recomputedFloorNav = usdcBalanceRawBig + recomputedFloorTotal - BigInt(chainBlock.queueReservedRaw);
  const navDiff = BigInt(chainBlock.navRaw) - recomputedFloorNav;
  const absNavDiff = navDiff < 0n ? -navDiff : navDiff;
  const navTolerance = BigInt(deps.navToleranceRaw ?? config.REPORT_NAV_TOLERANCE_RAW);

  const reconFlags: ReconciliationFlag[] = [...(accountingResult?.flags ?? [])];
  if (absNavDiff > navTolerance) {
    consistency = 'best_effort';
    reconFlags.push('NAV_DIFF_EXCEEDS_TOLERANCE');
  }

  const reconciliation: ReportReconciliationBlock = {
    navDiffRaw: navDiff.toString(),
    perMarket,
    flags: reconFlags,
  };

  const start = dayjs.utc(date).startOf('day').toDate();
  const end = dayjs.utc(date).endOf('day').toDate();
  const events = await chainEvents(start, end);
  let tradesBought = 0n;
  let tradesSold = 0n;
  let feesPaid = 0n;
  let redeemed = 0n;
  let feesCollected = 0n;
  let seedDeployed = 0n;
  let tradeCount = 0;

  for (const event of events) {
    const p = eventParams(event);
    const trader = String(p.trader ?? p.holder ?? p.creator ?? '');
    if (event.contractName === 'marketCore' && event.eventName === 'Trade' && trader === treasuryAddress) {
      tradeCount++;
      const collateral = BigInt((p.collateral as string | number | bigint | undefined) ?? 0);
      if (p.is_buy === true) tradesBought += collateral;
      else tradesSold += collateral;
      feesPaid += BigInt((p.fee as string | number | bigint | undefined) ?? 0);
    } else if (event.contractName === 'marketCore' && event.eventName === 'Redeemed' && trader === treasuryAddress) {
      redeemed += BigInt((p.amount as string | number | bigint | undefined) ?? 0);
    } else if (event.contractName === 'treasury' && event.eventName === 'FeesCollected') {
      feesCollected += BigInt((p.amount as string | number | bigint | undefined) ?? 0);
    } else if (event.contractName === 'marketCore' && event.eventName === 'MarketCreated' && trader === treasuryAddress) {
      seedDeployed += BigInt((p.seed_amount as string | number | bigint | undefined) ?? 0);
    }
  }

  const fromLedger = events.length > 0 ? events[0].ledger : anchor;
  const toLedger = events.length > 0 ? events[events.length - 1].ledger : anchor;
  const cursor = await indexerCursor();
  const complete = cursor === null ? events.length === 0 : cursor >= toLedger;
  const gaps: Array<[number, number]> = complete ? [] : [[(cursor ?? fromLedger) + 1, toLedger]];

  const totalTraces = Number(await readTraceCount());
  const byActionUnsorted: Record<string, number> = {};
  let agentTraceTotal = 0;
  for (let i = 0; i < totalTraces; i++) {
    let traceAgent = '';
    let traceAction = '';
    if (useTraceCache) {
      let cached = await prisma.registryTraceCache.findUnique({ where: { traceId: BigInt(i) } }).catch(() => null);
      if (!cached) {
        const trace = await getTrace(BigInt(i)).catch(() => null);
        if (trace) {
          await prisma.registryTraceCache.create({
            data: {
              traceId: BigInt(i),
              agent: (trace as { agent?: string }).agent ?? '',
              marketId: BigInt((trace as { market_id?: bigint }).market_id ?? 0n),
              action: (trace as { action?: string }).action ?? '',
              traceHash: Buffer.from((trace as { trace_hash?: Buffer }).trace_hash ?? Buffer.alloc(0)).toString('hex'),
              ipfsCid: (trace as { ipfs_cid?: string }).ipfs_cid ?? '',
              publishedAt: BigInt((trace as { published_at?: bigint }).published_at ?? 0n),
            },
          }).catch(() => undefined);
          cached = await prisma.registryTraceCache.findUnique({ where: { traceId: BigInt(i) } }).catch(() => null);
        }
      }
      if (cached) {
        traceAgent = cached.agent;
        traceAction = cached.action;
      }
    } else {
      const trace = await getTrace(BigInt(i)).catch(() => null);
      if (trace) {
        traceAgent = trace.agent ?? '';
        traceAction = trace.action ?? '';
      }
    }
    if (traceAgent === treasuryAddress) {
      agentTraceTotal++;
      byActionUnsorted[traceAction] = (byActionUnsorted[traceAction] ?? 0) + 1;
    }
  }
  const byAction: Record<string, number> = {};
  for (const key of Object.keys(byActionUnsorted).sort()) {
    byAction[key] = byActionUnsorted[key];
  }

  const previousRow = await previousReport(date);
  const methodDoc = deps.methodDoc ?? reader.methodDoc ?? DEFAULT_METHOD_DOC;

  return buildReportDocument({
    date,
    network: deps.network ?? reader.network,
    contracts: deps.contracts ?? reader.contracts,
    agent: treasuryAddress,
    anchor: { ledger: anchor, closedAt: anchorClosedAt },
    consistency,
    treasury: {
      usdcBalanceRaw: usdcBalance.toString(),
      availableCapitalRaw: capital.toString(),
      riskConfig: {
        maxTradeRaw: BigInt((riskCfg as { max_trade: bigint }).max_trade).toString(),
        maxMarketRaw: BigInt((riskCfg as { max_market: bigint }).max_market).toString(),
        maxDailyRaw: BigInt((riskCfg as { max_daily: bigint }).max_daily).toString(),
      },
      dailyUsage: { amountRaw: BigInt((daily as { amount: bigint }).amount).toString(), dayStart: Number((daily as { day_start: bigint }).day_start) },
    },
    chain: chainBlock,
    reconciliation,
    markets,
    periodFlows: {
      coverage: { fromLedger, toLedger, complete, gaps },
      tradesBoughtRaw: tradesBought.toString(),
      tradesSoldRaw: tradesSold.toString(),
      feesPaidRaw: feesPaid.toString(),
      redeemedRaw: redeemed.toString(),
      feesCollectedRaw: feesCollected.toString(),
      seedDeployedRaw: seedDeployed.toString(),
      tradeCount,
    },
    traces: { total: agentTraceTotal, byAction },
    previous: previousRow && previousRow.onChainTraceId !== null
      ? { onChainTraceId: previousRow.onChainTraceId.toString(), traceHash: previousRow.hash }
      : null,
    methodDoc,
  });
}

/** Previous UTC day in YYYY-MM-DD (#418). */
export function defaultReportDate(now: Date = new Date()): string {
  return dayjs.utc(now).subtract(1, 'day').format('YYYY-MM-DD');
}

/** Rejects any report date whose UTC day has not yet closed (#418). */
export function assertPeriodClosed(date: string, now: Date = new Date()): void {
  const periodEnd = dayjs.utc(date).endOf('day').toDate();
  if (now.getTime() <= periodEnd.getTime()) {
    throw new AppError(400, 'REPORT_PERIOD_OPEN', `Report period ${date} has not closed yet`, {
      date,
      periodEnd: periodEnd.toISOString(),
      now: now.toISOString(),
    });
  }
}

/**
 * Claims a per-date lease on `transparency_reports` so at most one runner
 * builds/pins/publishes a given UTC day at a time (#418).
 */
export async function claimReportDate(
  date: string,
  owner: string,
  ttlMs: number = config.REPORT_LEASE_TTL_MS,
  opts: { dryRun?: boolean } = {},
): Promise<'CLAIMED' | 'BUSY' | 'DONE'> {
  const isDryRun = opts.dryRun ?? config.REPORT_MODE === 'dry-run';
  const n = await prisma.$executeRaw`
    UPDATE "transparency_reports"
    SET "leaseOwner" = ${owner},
        "leaseExpiresAt" = now() + (${ttlMs} * interval '1 millisecond')
    WHERE "date" = ${date}
      AND (
        "status" NOT IN ('PUBLISHED', 'DRY_RUN')
        OR ("status" = 'DRY_RUN' AND ${!isDryRun})
      )
      AND ("leaseExpiresAt" IS NULL OR "leaseExpiresAt" < now() OR "leaseOwner" = ${owner})
  `;
  if (Number(n) > 0) return 'CLAIMED';

  const existing = await prisma.transparencyReport.findUnique({ where: { date } });
  if (!existing) return 'CLAIMED';
  if (existing.status === 'PUBLISHED') return 'DONE';
  if (existing.status === 'DRY_RUN' && isDryRun) return 'DONE';
  return 'BUSY';
}

/**
 * Walks the tail of `REPORT_MARKET_ID` on the reasoning registry to detect an
 * already-landed report trace matching `hash` before submitting a duplicate (#418).
 */
export async function findPublishedReportTrace(
  hash: string,
  reader: Pick<ReportChainReader, 'marketTraceCount' | 'marketTraceAt' | 'getTrace'> = createLiveReportChainReader(),
): Promise<bigint | null> {
  const count = await reader.marketTraceCount(REPORT_MARKET_ID);
  const min = count > 5n ? count - 5n : 0n;
  for (let i = count - 1n; i >= min; i--) {
    const id = await reader.marketTraceAt(REPORT_MARKET_ID, i);
    const trace = await reader.getTrace(id);
    if (trace.trace_hash && Buffer.from(trace.trace_hash).toString('hex') === hash) {
      return id;
    }
  }
  return null;
}

async function countMatchingReportTraces(
  hashes: Set<string>,
  reader: Pick<ReportChainReader, 'marketTraceCount' | 'marketTraceAt' | 'getTrace'>,
): Promise<number> {
  try {
    const count = await reader.marketTraceCount(REPORT_MARKET_ID);
    const min = count > 10n ? count - 10n : 0n;
    let matches = 0;
    for (let i = count - 1n; i >= min; i--) {
      const id = await reader.marketTraceAt(REPORT_MARKET_ID, i);
      const trace = await reader.getTrace(id);
      if (trace.trace_hash && hashes.has(Buffer.from(trace.trace_hash).toString('hex'))) {
        matches++;
      }
    }
    return matches;
  } catch {
    return 0;
  }
}

export interface RunReportJobOptions {
  owner?: string;
  ttlMs?: number;
  dryRun?: boolean;
}

async function renewLease(id: string, owner: string, ttlMs: number, now: Date) {
  return new Date(now.getTime() + ttlMs);
}

async function loadOrBuild(
  date: string,
  owner: string,
  ttlMs: number,
  isDryRun: boolean,
  deps: ReportDeps,
) {
  const now = deps.now?.() ?? new Date();
  const existing = await prisma.transparencyReport.findUnique({ where: { date } });
  if (existing) {
    if (existing.status === 'DRY_RUN' && !isDryRun) {
      const report = await buildReportForDate(date, deps);
      const docName = `oracledesk-report-${date}`;
      const prepared = prepareDocument(report, docName);
      return prisma.transparencyReport.update({
        where: { id: existing.id },
        data: {
          anchorLedger: report.anchor.ledger,
          cid: prepared.cid,
          hash: prepared.hash,
          bytes: Buffer.from(prepared.bytes),
          consistency: report.consistency,
          report: report as unknown as object,
          status: 'BUILT',
          mode: 'live',
          leaseOwner: owner,
          leaseExpiresAt: await renewLease(existing.id, owner, ttlMs, now),
        },
      });
    }
    return existing;
  }

  const report = await buildReportForDate(date, deps);
  const docName = `oracledesk-report-${date}`;
  const prepared = prepareDocument(report, docName);
  const periodStart = dayjs.utc(date).startOf('day').toDate();
  const periodEnd = dayjs.utc(date).endOf('day').toDate();
  const initialStatus = isDryRun ? 'DRY_RUN' : 'BUILT';

  try {
    return await prisma.transparencyReport.create({
      data: {
        date,
        anchorLedger: report.anchor.ledger,
        cid: prepared.cid,
        hash: prepared.hash,
        onChainTraceId: null,
        mode: isDryRun ? 'dry-run' : 'live',
        consistency: report.consistency,
        report: report as unknown as object,
        status: initialStatus,
        bytes: Buffer.from(prepared.bytes),
        publishTxHash: null,
        leaseOwner: isDryRun ? null : owner,
        leaseExpiresAt: isDryRun ? null : await renewLease('new', owner, ttlMs, now),
        periodStart,
        periodEnd,
      },
    });
  } catch (err: any) {
    if (err?.code === 'P2002') {
      const raced = await prisma.transparencyReport.findUnique({ where: { date } });
      if (raced) return raced;
    }
    throw err;
  }
}

/**
 * Crash-safe, lease-guarded daily transparency report job (#159, #418):
 *   BUILT (persisted before pin) → PINNED → PUBLISHING → PUBLISHED.
 * Resumes from stored canonical bytes and never recomputes after BUILT.
 */
export async function runReportJob(
  date = defaultReportDate(new Date()),
  deps: ReportDeps & RunReportJobOptions = {},
) {
  const now = deps.now?.() ?? new Date();
  assertPeriodClosed(date, now);

  const isDryRun = deps.dryRun ?? config.REPORT_MODE === 'dry-run';
  const owner = deps.owner ?? `${config.INSTANCE_ID}:${getCycleId() ?? uuidv4()}`;
  const ttlMs = deps.ttlMs ?? config.REPORT_LEASE_TTL_MS;

  const claim = await claimReportDate(date, owner, ttlMs, { dryRun: isDryRun });
  if (claim === 'BUSY') {
    return { status: 'BUSY' as const, date };
  }
  if (claim === 'DONE') {
    const existing = await prisma.transparencyReport.findUnique({ where: { date } });
    if (existing) return existing;
  }

  let row = await loadOrBuild(date, owner, ttlMs, isDryRun, deps);
  if (row.status === 'PUBLISHED' || row.status === 'DRY_RUN') {
    return row;
  }
  if (row.leaseOwner && row.leaseOwner !== owner && row.leaseExpiresAt && row.leaseExpiresAt > now) {
    return { status: 'BUSY' as const, date };
  }

  const docName = `oracledesk-report-${date}`;

  if (row.status === 'BUILT') {
    const doc = JSON.parse(Buffer.from(row.bytes).toString('utf8'));
    const pinned = await pinJson(doc, docName, { owner: { kind: 'DOCUMENT', id: docName } });
    row = await prisma.transparencyReport.update({
      where: { id: row.id },
      data: {
        status: 'PINNED',
        cid: pinned.cid,
        leaseOwner: owner,
        leaseExpiresAt: new Date((deps.now?.() ?? new Date()).getTime() + ttlMs),
      },
    });
  }

  if (row.status === 'PINNED') {
    row = await prisma.transparencyReport.update({
      where: { id: row.id },
      data: {
        status: 'PUBLISHING',
        leaseOwner: owner,
        leaseExpiresAt: new Date((deps.now?.() ?? new Date()).getTime() + ttlMs),
      },
    });
  }

  if (row.status === 'PUBLISHING') {
    const reader = deps.reader ?? createLiveReportChainReader();
    const existingTraceId = await findPublishedReportTrace(row.hash, reader).catch(() => null);
    if (existingTraceId !== null) {
      row = await prisma.transparencyReport.update({
        where: { id: row.id },
        data: {
          status: 'PUBLISHED',
          onChainTraceId: existingTraceId,
          mode: 'live',
          leaseOwner: null,
          leaseExpiresAt: null,
        },
      });
      await anchorRefs('DOCUMENT', docName, `trace:${existingTraceId.toString()}`).catch(() => undefined);
    } else {
      try {
        const published = await publishPinnedDocument(
          {
            cid: row.cid,
            hash: row.hash,
            action: 'report',
            marketId: REPORT_MARKET_ID,
          },
          { dryRun: isDryRun },
        );
        if (published.onChainTraceId !== null) {
          row = await prisma.transparencyReport.update({
            where: { id: row.id },
            data: {
              status: 'PUBLISHED',
              onChainTraceId: published.onChainTraceId,
              publishTxHash: published.publishTxHash ?? row.publishTxHash,
              mode: published.mode,
              leaseOwner: null,
              leaseExpiresAt: null,
            },
          });
          await anchorRefs('DOCUMENT', docName, `trace:${published.onChainTraceId.toString()}`).catch(() => undefined);
        }
      } catch (err) {
        if (err instanceof ChainPendingError) {
          row = await prisma.transparencyReport.update({
            where: { id: row.id },
            data: {
              publishTxHash: err.txHash ?? row.publishTxHash,
              leaseOwner: owner,
              leaseExpiresAt: new Date((deps.now?.() ?? new Date()).getTime() + ttlMs),
            },
          });
          return row;
        }
        throw err;
      }
    }

    if (row.status === 'PUBLISHED') {
      const traceCount = await countMatchingReportTraces(new Set([row.hash]), reader);
      if (traceCount > 1) {
        await raiseOpsAlert({
          subjectType: 'report_duplicate_trace',
          subjectKey: date,
          severity: 'CRITICAL',
          summary: `Multiple report traces (${traceCount}) found on chain for ${date}`,
          detail: { date, hash: row.hash, traceCount, onChainTraceId: row.onChainTraceId?.toString() ?? null },
        });
      }
    }
  }

  return row;
}

export function reportAgent(): string {
  return agentSigner().publicKey as string;
}
