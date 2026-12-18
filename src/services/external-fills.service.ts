/**
 * External runtime treasury fill attribution (#392).
 *
 * Classifies indexed `marketCore/Trade` events whose `trader` is the treasury
 * contract as BACKEND, EXTERNAL, or ORPHAN_MARKET, books external fills into
 * `EXTERNAL_RUNTIME` Trade/Position rows, and keeps attribution idempotent per
 * `chain_events.id`.
 */
import { config } from '../config';
import { CONTRACTS } from '../config/contracts';
import { prisma } from '../lib/prisma';
import { logger } from '../lib/logger';
import { writeAgentLog } from '../lib/agent-log';
import { bigintToDecimalString, decimalToBigint, toDisplayUsdc } from '../lib/amounts';
import { outcomeTag } from './agent-fill.service';
import { findRowByAnyHash } from './stellar/outbox';

export type Classification = 'BACKEND' | 'EXTERNAL' | 'ORPHAN_MARKET';

export interface StoredTradeEvent {
  id: string;
  txHash: string;
  ledger: number;
  ledgerClosedAt: Date;
  params: Record<string, unknown>;
}

export interface ExternalFillDeps {
  treasury?: string;
  findRowByAnyHash?: typeof findRowByAnyHash;
}

export async function classifyTradeEvent(
  ev: StoredTradeEvent,
  deps: ExternalFillDeps = {},
): Promise<Classification> {
  const treasury = deps.treasury ?? CONTRACTS.treasury;
  if (ev.params.trader !== treasury) {
    throw new Error('not a treasury trade');
  }
  const findOutbox = deps.findRowByAnyHash ?? findRowByAnyHash;
  const row = await findOutbox([ev.txHash]);
  if (row) return 'BACKEND';

  const legacy = await prisma.trade.findFirst({
    where: {
      OR: [{ txHash: ev.txHash }, { innerTxHash: ev.txHash }],
      origin: 'BACKEND',
    },
    select: { id: true },
  });
  if (legacy) return 'BACKEND';

  const market = await prisma.market.findUnique({
    where: { onChainMarketId: BigInt(String(ev.params.market_id)) },
    select: { id: true },
  });
  return market ? 'EXTERNAL' : 'ORPHAN_MARKET';
}

export interface AttributionSummary {
  processed: number;
  backend: number;
  attributed: number;
  orphan: number;
}

const CURSOR_ID = 'stellar-events';

async function findAuthorizedAgent(txHash: string): Promise<string | null> {
  try {
    const auth = await prisma.chainEvent.findFirst({
      where: { contractName: 'treasury', eventName: 'TradeAuthorized', txHash },
      select: { params: true },
    });
    const agent = (auth?.params as Record<string, unknown> | null)?.agent;
    return typeof agent === 'string' ? agent : null;
  } catch {
    return null;
  }
}

export async function attributeTreasuryTrades(
  opts: { limit?: number; graceLedgers?: number; deps?: ExternalFillDeps } = {},
): Promise<AttributionSummary> {
  const limit = opts.limit ?? 200;
  const graceLedgers = opts.graceLedgers ?? config.EXTERNAL_FILL_GRACE_LEDGERS;
  const deps = opts.deps ?? {};
  const treasury = deps.treasury ?? CONTRACTS.treasury;

  const cursorRow = await prisma.indexerCursor.findUnique({ where: { id: CURSOR_ID } });
  const cursor = cursorRow?.lastLedger ?? null;
  if (cursor === null) {
    return { processed: 0, backend: 0, attributed: 0, orphan: 0 };
  }
  const maxLedger = cursor - graceLedgers;
  if (maxLedger < 0) {
    return { processed: 0, backend: 0, attributed: 0, orphan: 0 };
  }

  const events = await prisma.$queryRaw<StoredTradeEvent[]>`
    SELECT e.id, e."txHash", e.ledger, e."ledgerClosedAt", e.params
    FROM chain_events e
    LEFT JOIN external_treasury_fills f ON f."chainEventId" = e.id
    WHERE e."contractName" = 'marketCore'
      AND e."eventName" = 'Trade'
      AND e.params->>'trader' = ${treasury}
      AND (f."chainEventId" IS NULL OR f.status = 'ORPHAN_MARKET')
      AND e.ledger <= ${maxLedger}
    ORDER BY e.ledger ASC, e.id ASC
    LIMIT ${limit}
  `;

  let processed = 0;
  let backend = 0;
  let attributed = 0;
  let orphan = 0;

  for (const ev of events) {
    const tag = outcomeTag(ev.params.outcome);
    if (!tag) {
      logger.warn({ chainEventId: ev.id, outcome: ev.params.outcome }, 'external-fills: unknown outcome tag, skipping');
      continue;
    }
    const outcome = tag === 'Yes' ? 'YES' : 'NO';
    const onChainMarketId = BigInt(String(ev.params.market_id));
    const isBuy = Boolean(ev.params.is_buy);
    const collateralRaw = BigInt(String(ev.params.collateral ?? 0));
    const sharesRaw = BigInt(String(ev.params.shares ?? 0));
    const feeRaw = BigInt(String(ev.params.fee ?? 0));

    const classification = await classifyTradeEvent(ev, deps);
    const agent = await findAuthorizedAgent(ev.txHash);

    if (classification === 'BACKEND') {
      await prisma.externalTreasuryFill.upsert({
        where: { chainEventId: ev.id },
        create: {
          chainEventId: ev.id,
          txHash: ev.txHash,
          onChainMarketId,
          outcome,
          isBuy,
          collateralRaw: bigintToDecimalString(collateralRaw),
          sharesRaw: bigintToDecimalString(sharesRaw),
          feeRaw: bigintToDecimalString(feeRaw),
          agent,
          status: 'BACKEND',
          positionId: null,
          ledger: ev.ledger,
        },
        update: { status: 'BACKEND', agent },
      });
      processed++;
      backend++;
      continue;
    }

    if (classification === 'ORPHAN_MARKET') {
      await prisma.externalTreasuryFill.upsert({
        where: { chainEventId: ev.id },
        create: {
          chainEventId: ev.id,
          txHash: ev.txHash,
          onChainMarketId,
          outcome,
          isBuy,
          collateralRaw: bigintToDecimalString(collateralRaw),
          sharesRaw: bigintToDecimalString(sharesRaw),
          feeRaw: bigintToDecimalString(feeRaw),
          agent,
          status: 'ORPHAN_MARKET',
          positionId: null,
          ledger: ev.ledger,
        },
        update: { agent },
      });
      processed++;
      orphan++;
      continue;
    }

    if (sharesRaw === 0n) {
      await writeAgentLog('WARN', 'EXTERNAL_FILL_ZERO_SHARES', {
        chainEventId: ev.id,
        txHash: ev.txHash,
        onChainMarketId: onChainMarketId.toString(),
        outcome,
        isBuy,
      }).catch(() => undefined);
      await prisma.externalTreasuryFill.upsert({
        where: { chainEventId: ev.id },
        create: {
          chainEventId: ev.id,
          txHash: ev.txHash,
          onChainMarketId,
          outcome,
          isBuy,
          collateralRaw: bigintToDecimalString(collateralRaw),
          sharesRaw: '0',
          feeRaw: bigintToDecimalString(feeRaw),
          agent,
          status: 'ATTRIBUTED',
          positionId: null,
          ledger: ev.ledger,
        },
        update: { status: 'ATTRIBUTED', agent },
      });
      processed++;
      attributed++;
      continue;
    }

    try {
      await prisma.$transaction(async (tx) => {
        const existingFill = await tx.externalTreasuryFill.findUnique({ where: { chainEventId: ev.id } });
        if (existingFill && existingFill.status !== 'ORPHAN_MARKET') return;

        await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${`treasury-side:${onChainMarketId.toString()}:${outcome}`}))`;

        const market = await tx.market.findUnique({ where: { onChainMarketId }, select: { id: true } });
        if (!market) return;

        let positionId: string | null = null;
        let overflowSharesRaw: string | null = null;

        if (isBuy) {
          const costBasisRaw = collateralRaw > feeRaw ? collateralRaw - feeRaw : 0n;
          const rawPrice = Number(collateralRaw) / Number(sharesRaw);
          const entryPrice = Number.isFinite(rawPrice) ? Math.min(1, Math.max(0, rawPrice)) : 0;

          const trade = await tx.trade.create({
            data: {
              marketId: market.id,
              direction: outcome,
              status: 'EXECUTED',
              origin: 'EXTERNAL_RUNTIME',
              txHash: ev.txHash,
              amount: toDisplayUsdc(collateralRaw),
              amountRaw: bigintToDecimalString(collateralRaw),
              collateralRaw: bigintToDecimalString(collateralRaw),
              price: entryPrice,
              edgeDetected: 0,
              kellyFraction: 0,
              executedAt: ev.ledgerClosedAt,
            },
          });

          const pos = await tx.position.create({
            data: {
              marketId: market.id,
              tradeId: trade.id,
              direction: outcome,
              status: 'OPEN',
              origin: 'EXTERNAL_RUNTIME',
              entryPrice,
              size: toDisplayUsdc(costBasisRaw),
              sharesRaw: bigintToDecimalString(sharesRaw),
              costBasisRaw: bigintToDecimalString(costBasisRaw),
              feesPaidRaw: bigintToDecimalString(feeRaw),
            },
          });
          positionId = pos.id;
        } else {
          const openExternal = await tx.position.findMany({
            where: {
              marketId: market.id,
              direction: outcome,
              status: 'OPEN',
              origin: 'EXTERNAL_RUNTIME',
            },
            orderBy: { createdAt: 'asc' },
          });

          let remainingShares = sharesRaw;
          let remainingCollateral = collateralRaw;

          for (const pos of openExternal) {
            if (remainingShares <= 0n) break;
            const posShares = pos.sharesRaw == null ? 0n : decimalToBigint(pos.sharesRaw);
            if (posShares <= 0n) continue;

            const take = remainingShares < posShares ? remainingShares : posShares;
            const posCost = pos.costBasisRaw == null ? 0n : decimalToBigint(pos.costBasisRaw);
            const costSold = take === posShares ? posCost : (posCost * take) / posShares;
            const collateralSlice =
              take === remainingShares ? remainingCollateral : (collateralRaw * take) / sharesRaw;

            const nextShares = posShares - take;
            const nextCost = posCost - costSold;
            const nextRealisedCol = decimalToBigint(pos.realisedCollateralRaw) + collateralSlice;
            const nextRealisedPnl = decimalToBigint(pos.realisedPnlRaw) + (collateralSlice - costSold);
            const isClosed = nextShares === 0n;

            await tx.position.update({
              where: { id: pos.id },
              data: {
                sharesRaw: bigintToDecimalString(nextShares),
                costBasisRaw: bigintToDecimalString(nextCost),
                realisedCollateralRaw: bigintToDecimalString(nextRealisedCol),
                realisedPnlRaw: bigintToDecimalString(nextRealisedPnl),
                ...(isClosed
                  ? {
                      status: 'CLOSED',
                      closedAt: ev.ledgerClosedAt,
                      closeReason: 'EXTERNAL_SELL',
                      unrealisedPnlRaw: '0',
                      markValueRaw: '0',
                      liquidationValueRaw: '0',
                      pnl: toDisplayUsdc(nextRealisedPnl),
                    }
                  : {}),
              },
            });

            positionId = pos.id;
            remainingShares -= take;
            remainingCollateral -= collateralSlice;
          }

          if (remainingShares > 0n) {
            overflowSharesRaw = bigintToDecimalString(remainingShares);
            await writeAgentLog('WARN', 'EXTERNAL_SELL_EXCEEDS_EXTERNAL_HOLDINGS', {
              chainEventId: ev.id,
              txHash: ev.txHash,
              onChainMarketId: onChainMarketId.toString(),
              outcome,
              soldSharesRaw: sharesRaw.toString(),
              overflowSharesRaw,
            }).catch(() => undefined);
          }
        }

        await tx.externalTreasuryFill.upsert({
          where: { chainEventId: ev.id },
          create: {
            chainEventId: ev.id,
            txHash: ev.txHash,
            onChainMarketId,
            outcome,
            isBuy,
            collateralRaw: bigintToDecimalString(collateralRaw),
            sharesRaw: bigintToDecimalString(sharesRaw),
            feeRaw: bigintToDecimalString(feeRaw),
            overflowSharesRaw,
            agent,
            status: 'ATTRIBUTED',
            positionId,
            ledger: ev.ledger,
          },
          update: {
            status: 'ATTRIBUTED',
            positionId,
            overflowSharesRaw,
            agent,
          },
        });
      });
      processed++;
      attributed++;
    } catch (err: any) {
      if (err?.code === 'P2002') {
        // Already booked by a concurrent runner.
        continue;
      }
      throw err;
    }
  }

  return { processed, backend, attributed, orphan };
}
