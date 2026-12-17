/**
 * Delayed public view of the agent portfolio (#457).
 *
 * The public endpoints must not be a low-latency feed of what the trading agent
 * just did. Only positions whose opening trade is older than
 * PUBLIC_PORTFOLIO_DELAY_SECONDS are listed, and model outputs (edge, Kelly
 * fraction) and exit detail are never included. Live detail is served by the
 * admin portfolio routes.
 */
import { prisma } from '../lib/prisma';
import { config } from '../config';
import { parsePagination } from '../utils/response.util';

export function publicPortfolioCutoff(now: Date = new Date()): Date {
  return new Date(now.getTime() - config.PUBLIC_PORTFOLIO_DELAY_SECONDS * 1000);
}

/** Prisma filter shared by the public list and its ETag. */
export function publicPositionsWhere(status: string | undefined, now: Date = new Date()) {
  return {
    ...(status ? { status: status as any } : {}),
    trade: { createdAt: { lte: publicPortfolioCutoff(now) } },
  };
}

export async function publicPositions(query: Record<string, unknown>, now: Date = new Date()) {
  const { page, limit, skip } = parsePagination(query);
  const where = publicPositionsWhere(query.status as string | undefined, now);

  const [rows, total] = await Promise.all([
    prisma.position.findMany({
      where,
      skip,
      take: limit,
      orderBy: { createdAt: 'desc' },
      include: {
        market: {
          select: { question: true, category: true, settlementCurrency: true, expiryTimestamp: true, onChainMarketId: true },
        },
        // No edgeDetected / edgeBps / kellyFraction: model outputs stay private.
        trade: {
          select: {
            direction: true,
            amount: true,
            amountRaw: true,
            collateralRaw: true,
            sharesRaw: true,
            feeRaw: true,
            price: true,
            priceBps: true,
            fillPriceBps: true,
            txHash: true,
          },
        },
      },
    }),
    prisma.position.count({ where }),
  ]);

  return {
    rows,
    total,
    page,
    limit,
    meta: {
      delaySeconds: config.PUBLIC_PORTFOLIO_DELAY_SECONDS,
      asOf: publicPortfolioCutoff(now).toISOString(),
    },
  };
}
