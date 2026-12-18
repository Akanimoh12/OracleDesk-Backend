import test from 'node:test';
import assert from 'node:assert/strict';
import { nativeToScVal, scValToNative, Keypair } from '@stellar/stellar-sdk';
import { setupTestEnv } from './helpers/env';
import { memoryStore } from './helpers/memory-outbox';

setupTestEnv();

const TREASURY = 'CDUMMYTREASURY0000000000000000000000000000000000000000000';
const AGENT = Keypair.random().publicKey();
const H = (c: string) => c.repeat(64);
const NOW = new Date('2026-12-01T12:00:00.000Z');

function tradeParamsRoundTrip(opts: {
  marketId: bigint;
  outcome: 'Yes' | 'No';
  isBuy: boolean;
  collateral: bigint;
  shares: bigint;
  fee: bigint;
}) {
  const sc = nativeToScVal({
    trader: TREASURY,
    market_id: opts.marketId,
    outcome: opts.outcome === 'Yes' ? { tag: 'Yes', values: undefined } : { tag: 'No', values: undefined },
    is_buy: opts.isBuy,
    collateral: opts.collateral,
    shares: opts.shares,
    fee: opts.fee,
    reserve_yes: 1_000_000_000n,
    reserve_no: 1_000_000_000n,
  });
  const decoded = scValToNative(sc) as Record<string, unknown>;
  // Normalize outcome enum shape as decoded by Stellar contract bindings
  decoded.outcome = { tag: opts.outcome };
  decoded.trader = TREASURY;
  return decoded;
}

function makeWorld() {
  const outbox = memoryStore();
  const markets: Array<{ id: string; onChainMarketId: bigint }> = [];
  const trades: any[] = [];
  const positions: any[] = [];
  const fills: any[] = [];
  const events: any[] = [];
  const logs: any[] = [];
  let cursor: number | null = 100;
  let seq = 0;

  async function install(prisma: any) {
    prisma.indexerCursor = {
      findUnique: async () => (cursor === null ? null : { id: 'stellar-events', lastLedger: cursor }),
    };
    prisma.agentLog = {
      create: async ({ data }: any) => { logs.push(data); return data; },
    };
    prisma.market = {
      findUnique: async ({ where }: any) =>
        markets.find((m) => (where.id ? m.id === where.id : m.onChainMarketId === where.onChainMarketId)) ?? null,
    };
    prisma.chainEvent = {
      findFirst: async ({ where }: any) =>
        events.find((e) => e.contractName === where.contractName && e.eventName === where.eventName && e.txHash === where.txHash) ?? null,
    };
    prisma.trade = {
      findFirst: async ({ where }: any) =>
        trades.find((t) => {
          if (where?.origin && t.origin !== where.origin) return false;
          if (where?.OR) {
            return where.OR.some((cond: any) => (cond.txHash && t.txHash === cond.txHash) || (cond.innerTxHash && t.innerTxHash === cond.innerTxHash));
          }
          return false;
        }) ?? null,
      create: async ({ data }: any) => {
        const row = { id: `t-${++seq}`, createdAt: new Date(NOW.getTime() + seq), updatedAt: NOW, ...data };
        trades.push(row);
        return row;
      },
    };
    prisma.position = {
      findUnique: async ({ where }: any) => {
        const p = positions.find((x) => x.id === where.id) ?? null;
        if (!p) return null;
        const m = markets.find((x) => x.id === p.marketId);
        return { ...p, market: m ? { ...m, expiryTimestamp: new Date(NOW.getTime() + 3_600_000) } : null };
      },
      findMany: async ({ where }: any) =>
        positions
          .filter((p) => {
            if (where?.marketId && p.marketId !== where.marketId) return false;
            if (where?.direction && p.direction !== where.direction) return false;
            if (where?.status && p.status !== where.status) return false;
            if (where?.origin && p.origin !== where.origin) return false;
            return true;
          })
          .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime()),
      create: async ({ data }: any) => {
        const row = {
          id: `p-${++seq}`,
          realisedCollateralRaw: '0',
          realisedPnlRaw: '0',
          createdAt: new Date(NOW.getTime() + seq),
          updatedAt: NOW,
          ...data,
        };
        positions.push(row);
        return row;
      },
      update: async ({ where, data }: any) => {
        const p = positions.find((x) => x.id === where.id);
        Object.assign(p, data);
        return p;
      },
    };
    prisma.externalTreasuryFill = {
      findUnique: async ({ where }: any) => fills.find((f) => f.chainEventId === where.chainEventId) ?? null,
      upsert: async ({ where, create, update }: any) => {
        const existing = fills.find((f) => f.chainEventId === where.chainEventId);
        if (existing) {
          Object.assign(existing, update);
          return existing;
        }
        const row = { createdAt: NOW, overflowSharesRaw: null, ...create };
        fills.push(row);
        return row;
      },
    };
    prisma.$executeRaw = async () => 1;
    prisma.$queryRaw = async (strings: TemplateStringsArray, ...values: any[]) => {
      const sql = strings.join(' ');
      if (sql.includes('FROM chain_events')) {
        const [treasury, maxLedger, limit] = values;
        return events
          .filter((e) => e.contractName === 'marketCore' && e.eventName === 'Trade' && e.params?.trader === treasury && e.ledger <= maxLedger)
          .filter((e) => {
            const f = fills.find((x) => x.chainEventId === e.id);
            return !f || f.status === 'ORPHAN_MARKET';
          })
          .sort((a, b) => a.ledger - b.ledger || a.id.localeCompare(b.id))
          .slice(0, Number(limit));
      }
      return [];
    };
    prisma.$transaction = async (fn: any) => fn(prisma);
  }

  return {
    outbox,
    markets,
    trades,
    positions,
    fills,
    events,
    logs,
    setCursor: (c: number | null) => { cursor = c; },
    install,
  };
}

test('classifies outbox hash, feeBumpHashes, landedHash, and legacy trade as BACKEND (#392)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { attributeTreasuryTrades } = await import('../src/services/external-fills.service');

  const w = makeWorld();
  await w.install(prisma);
  w.markets.push({ id: 'm1', onChainMarketId: 12n });

  // 1. Outbox inner hash
  w.outbox.seed({ kind: 'trade.buy', status: 'SUCCESS', hash: H('1') });
  // 2. Outbox feeBumpHashes & landedHash
  w.outbox.seed({ kind: 'trade.buy', status: 'SUCCESS', hash: H('2'), feeBumpHashes: [H('3')], landedHash: H('4') });
  // 3. Legacy backend trade
  w.trades.push({ id: 'legacy-1', origin: 'BACKEND', txHash: H('5'), innerTxHash: null });

  const baseParams = () => tradeParamsRoundTrip({ marketId: 12n, outcome: 'Yes', isBuy: true, collateral: 100_000_000n, shares: 200_000_000n, fee: 1_000_000n });
  w.events.push(
    { id: 'e1', contractName: 'marketCore', eventName: 'Trade', txHash: H('1'), ledger: 50, ledgerClosedAt: NOW, params: baseParams() },
    { id: 'e2', contractName: 'marketCore', eventName: 'Trade', txHash: H('3'), ledger: 51, ledgerClosedAt: NOW, params: baseParams() },
    { id: 'e3', contractName: 'marketCore', eventName: 'Trade', txHash: H('4'), ledger: 52, ledgerClosedAt: NOW, params: baseParams() },
    { id: 'e4', contractName: 'marketCore', eventName: 'Trade', txHash: H('5'), ledger: 53, ledgerClosedAt: NOW, params: baseParams() },
  );

  const summary = await attributeTreasuryTrades({
    graceLedgers: 12,
    deps: { treasury: TREASURY, findRowByAnyHash: (hashes) => w.outbox.findByAnyHash(hashes) },
  });
  assert.equal(summary.backend, 4);
  assert.equal(summary.attributed, 0);
  assert.equal(w.positions.length, 0);
});

test('external buy creates EXTERNAL_RUNTIME trade and position idempotently (#392)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { attributeTreasuryTrades } = await import('../src/services/external-fills.service');

  const w = makeWorld();
  await w.install(prisma);
  w.markets.push({ id: 'm12', onChainMarketId: 12n });
  w.events.push(
    {
      id: 'e-ext-buy',
      contractName: 'marketCore',
      eventName: 'Trade',
      txHash: H('a'),
      ledger: 60,
      ledgerClosedAt: NOW,
      params: tradeParamsRoundTrip({ marketId: 12n, outcome: 'Yes', isBuy: true, collateral: 400_000_000n, shares: 800_000_000n, fee: 4_000_000n }),
    },
    {
      id: 'e-auth',
      contractName: 'treasury',
      eventName: 'TradeAuthorized',
      txHash: H('a'),
      ledger: 60,
      ledgerClosedAt: NOW,
      params: { agent: AGENT },
    },
  );

  const deps = { treasury: TREASURY, findRowByAnyHash: (hashes: string[]) => w.outbox.findByAnyHash(hashes) };
  const s1 = await attributeTreasuryTrades({ graceLedgers: 12, deps });
  assert.equal(s1.attributed, 1);
  assert.equal(w.positions.length, 1);
  assert.equal(w.positions[0].origin, 'EXTERNAL_RUNTIME');
  assert.equal(w.positions[0].sharesRaw, '800000000');
  assert.equal(w.positions[0].costBasisRaw, '396000000');
  assert.equal(w.positions[0].feesPaidRaw, '4000000');
  assert.equal(w.fills[0].agent, AGENT);

  // Running twice books once.
  const s2 = await attributeTreasuryTrades({ graceLedgers: 12, deps });
  assert.equal(s2.processed, 0);
  assert.equal(w.positions.length, 1);
});

test('external sell reduces external positions oldest first and records overflow without touching backend (#392)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { attributeTreasuryTrades } = await import('../src/services/external-fills.service');

  const w = makeWorld();
  await w.install(prisma);
  w.markets.push({ id: 'm12', onChainMarketId: 12n });
  w.positions.push(
    {
      id: 'p-backend',
      marketId: 'm12',
      direction: 'YES',
      status: 'OPEN',
      origin: 'BACKEND',
      sharesRaw: '500',
      costBasisRaw: '250',
      realisedCollateralRaw: '0',
      realisedPnlRaw: '0',
      createdAt: new Date(NOW.getTime() - 10_000),
    },
    {
      id: 'p-ext-1',
      marketId: 'm12',
      direction: 'YES',
      status: 'OPEN',
      origin: 'EXTERNAL_RUNTIME',
      sharesRaw: '100',
      costBasisRaw: '50',
      realisedCollateralRaw: '0',
      realisedPnlRaw: '0',
      createdAt: new Date(NOW.getTime() - 5_000),
    },
  );

  w.events.push({
    id: 'e-ext-sell',
    contractName: 'marketCore',
    eventName: 'Trade',
    txHash: H('b'),
    ledger: 70,
    ledgerClosedAt: NOW,
    params: tradeParamsRoundTrip({ marketId: 12n, outcome: 'Yes', isBuy: false, collateral: 75_000_000n, shares: 150n, fee: 0n }),
  });

  const s = await attributeTreasuryTrades({
    graceLedgers: 12,
    deps: { treasury: TREASURY, findRowByAnyHash: (hashes) => w.outbox.findByAnyHash(hashes) },
  });
  assert.equal(s.attributed, 1);
  assert.equal(w.positions[0].sharesRaw, '500', 'backend position untouched');
  assert.equal(w.positions[1].sharesRaw, '0');
  assert.equal(w.positions[1].status, 'CLOSED');
  assert.equal(w.positions[1].closeReason, 'EXTERNAL_SELL');
  assert.equal(w.fills[0].overflowSharesRaw, '50');
  assert.ok(w.logs.some((l) => l.action === 'EXTERNAL_SELL_EXCEEDS_EXTERNAL_HOLDINGS'));
});

test('ORPHAN_MARKET is promoted when market appears; grace window defers recent events (#392)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { attributeTreasuryTrades } = await import('../src/services/external-fills.service');

  const w = makeWorld();
  await w.install(prisma);
  w.events.push(
    {
      id: 'e-orphan',
      contractName: 'marketCore',
      eventName: 'Trade',
      txHash: H('c'),
      ledger: 70,
      ledgerClosedAt: NOW,
      params: tradeParamsRoundTrip({ marketId: 99n, outcome: 'No', isBuy: true, collateral: 100n, shares: 200n, fee: 0n }),
    },
    {
      id: 'e-grace',
      contractName: 'marketCore',
      eventName: 'Trade',
      txHash: H('d'),
      ledger: 95,
      ledgerClosedAt: NOW,
      params: tradeParamsRoundTrip({ marketId: 99n, outcome: 'No', isBuy: true, collateral: 100n, shares: 200n, fee: 0n }),
    },
  );

  const deps = { treasury: TREASURY, findRowByAnyHash: (hashes: string[]) => w.outbox.findByAnyHash(hashes) };
  const s1 = await attributeTreasuryTrades({ graceLedgers: 12, deps });
  assert.equal(s1.orphan, 1);
  assert.equal(w.fills[0].status, 'ORPHAN_MARKET');
  assert.equal(w.fills.length, 1, 'e-grace inside grace window not classified');

  // Market appears -> promoted
  w.markets.push({ id: 'm99', onChainMarketId: 99n });
  const s2 = await attributeTreasuryTrades({ graceLedgers: 12, deps });
  assert.equal(s2.attributed, 1);
  assert.equal(w.fills[0].status, 'ATTRIBUTED');
  assert.equal(w.positions.length, 1);
});

test('exitPosition on an EXTERNAL_RUNTIME position throws POSITION_EXTERNAL (#392)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { exitPosition } = await import('../src/services/exit.service');

  const w = makeWorld();
  await w.install(prisma);
  w.markets.push({ id: 'm12', onChainMarketId: 12n });
  w.positions.push({
    id: 'p-ext',
    marketId: 'm12',
    direction: 'YES',
    status: 'OPEN',
    origin: 'EXTERNAL_RUNTIME',
    sharesRaw: '100',
    costBasisRaw: '50',
    createdAt: NOW,
  });

  await assert.rejects(
    () => exitPosition('p-ext', { reason: 'manual' }),
    (err: any) => err.code === 'POSITION_EXTERNAL',
  );
});

test('money-audit sharesMismatch compares external-only side and passes when DB equals chain (#392)', async () => {
  const { sharesMismatch } = await import('../src/services/money-audit/invariants');
  const snapshot: any = {
    orphanMarketFillSides: async () => new Set<string>(),
    sidePositions: async () => [
      {
        id: 'p-ext',
        marketId: 'm12',
        onChainMarketId: 12n,
        direction: 'YES',
        status: 'OPEN',
        closeReason: null,
        sharesRaw: '800000000',
        tradeId: 't-ext',
        updatedAt: new Date(0),
        tradeUpdatedAt: new Date(0),
        exits: [],
      },
    ],
  };
  const candidates = await sharesMismatch.find(snapshot, {} as any);
  assert.equal(candidates.length, 1);
  const chain: any = {
    getPositionWithLedger: async () => ({ position: { yes: 800_000_000n, no: 0n }, ledger: 100 }),
  };
  const finding = await sharesMismatch.confirm!(candidates[0], chain, { indexerEnabled: false } as any);
  assert.equal(finding, null);
});
