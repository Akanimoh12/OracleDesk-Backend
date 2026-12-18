import test from 'node:test';
import assert from 'node:assert/strict';
import { Keypair } from '@stellar/stellar-sdk';
import { setupTestEnv } from './helpers/env';

setupTestEnv();

const TREASURY_ID = 'CDUMMYTREASURY0000000000000000000000000000000000000000000';
const AGENT_ID = Keypair.random().publicKey();

function makeMemoryReportTable() {
  const rows = new Map<string, any>();
  const statusHistory: string[] = [];

  function install(prisma: any) {
    prisma.$executeRaw = async (strings: TemplateStringsArray, ...values: any[]) => {
      const sql = strings.join(' ');
      if (!sql.includes('UPDATE "transparency_reports"')) return 0;
      const [owner, ttlMs, date, allowDryRun, owner2] = values;
      const row = rows.get(date);
      if (!row) return 0;
      const notDone =
        (row.status !== 'PUBLISHED' && row.status !== 'DRY_RUN') ||
        (row.status === 'DRY_RUN' && Boolean(allowDryRun));
      const leaseFree =
        row.leaseExpiresAt === null ||
        row.leaseExpiresAt.getTime() < Date.now() ||
        row.leaseOwner === owner2;
      if (!notDone || !leaseFree) return 0;
      row.leaseOwner = owner;
      row.leaseExpiresAt = new Date(Date.now() + Number(ttlMs));
      return 1;
    };

    prisma.transparencyReport = {
      async findUnique({ where }: any) {
        const r = where.date ? rows.get(where.date) : [...rows.values()].find((x) => x.id === where.id);
        return r ? { ...r } : null;
      },
      async findFirst({ where }: any) {
        const list = [...rows.values()]
          .filter((r) => {
            if (where?.date?.lt && !(r.date < where.date.lt)) return false;
            if (where?.status && r.status !== where.status) return false;
            if (where?.onChainTraceId?.not === null && r.onChainTraceId === null) return false;
            return true;
          })
          .sort((a, b) => (a.date > b.date ? -1 : 1));
        return list[0] ? { ...list[0] } : null;
      },
      async create({ data }: any) {
        const row = { id: `rep-${rows.size + 1}`, createdAt: new Date(), updatedAt: new Date(), ...data };
        rows.set(row.date, row);
        statusHistory.push(row.status);
        return { ...row };
      },
      async update({ where, data }: any) {
        const row = [...rows.values()].find((r) => r.id === where.id);
        if (!row) throw new Error('not found');
        Object.assign(row, data, { updatedAt: new Date() });
        if (data.status) statusHistory.push(data.status);
        return { ...row };
      },
    };
  }

  return { rows, statusHistory, install };
}

function baseReportDeps(nowIso = '2026-12-02T00:10:00.000Z') {
  return {
    now: () => new Date(nowIso),
    treasuryContractId: TREASURY_ID,
    latestLedger: async () => 100,
    openMarkets: async () => [],
    marketCount: async () => 0n,
    treasuryConfig: async () => ({ agent: AGENT_ID, max_daily: 1000n, max_market: 100n, max_trade: 10n }),
    dailyUsage: async () => ({ amount: 0n, day_start: 0n }),
    availableCapital: async () => 0n,
    usdcBalance: async () => 0n,
    accounting: async () => ({
      ledger: 100,
      navRaw: 0n,
      liquidRaw: 0n,
      yieldPrincipalRaw: 0n,
      yieldValueShares: 0n,
      queueReservedRaw: 0n,
      dailyHeadroomRaw: 1000n,
      netExposureRaw: 0n,
      spendableRaw: 0n,
      flags: [],
    }),
    chainEvents: async () => [],
    indexerCursor: async () => 100,
    traceCount: async () => 0n,
    previousReport: async () => null,
    methodDoc: 'doc',
    reader: {
      marketTraceCount: async () => 0n,
      marketTraceAt: async () => 0n,
      getTrace: async () => ({ agent: AGENT_ID, action: 'report' }),
    } as any,
  };
}

test('fresh run writes BUILT → PINNED → PUBLISHING → PUBLISHED with identical bytes, cid, and hash (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const ipfs = await import('../src/services/ipfs.service');
  const tracePublish = await import('../src/services/trace-publish.service');
  const pinLedger = await import('../src/services/pin-ledger.service');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);

  let pinnedBytesHash = '';
  let publishedCid = '';
  (ipfs as any).pinJson = async (doc: unknown, name: string) => {
    const prep = ipfs.prepareDocument(doc, name);
    pinnedBytesHash = prep.hash;
    return prep;
  };
  (tracePublish as any).publishPinnedDocument = async (params: any) => {
    publishedCid = params.cid;
    return { onChainTraceId: 42n, publishTxHash: 'tx-42', mode: 'live' };
  };
  (pinLedger as any).anchorRefs = async () => 1;

  const res: any = await runReportJob('2026-12-01', { ...baseReportDeps(), owner: 'inst:1', dryRun: false });
  assert.deepEqual(table.statusHistory, ['BUILT', 'PINNED', 'PUBLISHING', 'PUBLISHED']);
  assert.equal(res.hash, pinnedBytesHash);
  assert.equal(res.cid, publishedCid);
  assert.equal(res.onChainTraceId, 42n);
});

test('crash after pin resumes from PINNED and never rebuilds (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const ipfs = await import('../src/services/ipfs.service');
  const tracePublish = await import('../src/services/trace-publish.service');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);

  let buildCount = 0;
  const deps = baseReportDeps();
  const origLatest = deps.latestLedger;
  deps.latestLedger = async () => { buildCount++; return origLatest(); };

  (ipfs as any).pinJson = async (doc: unknown, name: string) => ipfs.prepareDocument(doc, name);
  let shouldFail = true;
  (tracePublish as any).publishPinnedDocument = async () => {
    if (shouldFail) throw new Error('rpc down');
    return { onChainTraceId: 99n, publishTxHash: 'tx-99', mode: 'live' };
  };

  await assert.rejects(() => runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false }), /rpc down/);
  assert.equal(buildCount, 1);
  assert.equal(table.rows.get('2026-12-01').status, 'PUBLISHING');

  shouldFail = false;
  const resumed: any = await runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false });
  assert.equal(buildCount, 1, 'never recomputes on resume');
  assert.equal(resumed.status, 'PUBLISHED');
  assert.equal(resumed.onChainTraceId, 99n);
});

test('already-landed trace found by hash completes row without second publish (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const tracePublish = await import('../src/services/trace-publish.service');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);

  const hash = 'c'.repeat(64);
  table.rows.set('2026-12-01', {
    id: 'rep-1',
    date: '2026-12-01',
    status: 'PUBLISHING',
    cid: 'bafy-c',
    hash,
    bytes: Buffer.from('{}'),
    onChainTraceId: null,
    mode: 'live',
    leaseOwner: null,
    leaseExpiresAt: null,
  });

  let publishCalls = 0;
  (tracePublish as any).publishPinnedDocument = async () => {
    publishCalls++;
    return { onChainTraceId: 100n, publishTxHash: 'tx-100', mode: 'live' };
  };

  const deps = baseReportDeps();
  deps.reader = {
    marketTraceCount: async () => 1n,
    marketTraceAt: async () => 77n,
    getTrace: async () => ({ agent: AGENT_ID, action: 'report', trace_hash: Buffer.from(hash, 'hex') }),
  } as any;

  const res: any = await runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false });
  assert.equal(publishCalls, 0);
  assert.equal(res.status, 'PUBLISHED');
  assert.equal(res.onChainTraceId, 77n);
});

test('ChainPendingError leaves row PUBLISHING with publishTxHash, then next run resolves (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const tracePublish = await import('../src/services/trace-publish.service');
  const { ChainPendingError } = await import('../src/services/stellar/errors');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);
  const hash = 'd'.repeat(64);
  table.rows.set('2026-12-01', {
    id: 'rep-1',
    date: '2026-12-01',
    status: 'PINNED',
    cid: 'bafy-d',
    hash,
    bytes: Buffer.from('{}'),
    onChainTraceId: null,
    publishTxHash: null,
    mode: 'live',
    leaseOwner: null,
    leaseExpiresAt: null,
  });

  (tracePublish as any).publishPinnedDocument = async () => {
    throw new ChainPendingError('pending', 'ob1', 'pending-tx-hash');
  };

  const deps = baseReportDeps();
  const pendingRes: any = await runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false });
  assert.equal(pendingRes.status, 'PUBLISHING');
  assert.equal(pendingRes.publishTxHash, 'pending-tx-hash');

  deps.reader = {
    marketTraceCount: async () => 1n,
    marketTraceAt: async () => 88n,
    getTrace: async () => ({ agent: AGENT_ID, action: 'report', trace_hash: Buffer.from(hash, 'hex') }),
  } as any;
  const done: any = await runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false });
  assert.equal(done.status, 'PUBLISHED');
  assert.equal(done.onChainTraceId, 88n);
});

test('concurrent runner gets BUSY; expired lease is taken over (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);
  table.rows.set('2026-12-01', {
    id: 'rep-1',
    date: '2026-12-01',
    status: 'PINNED',
    cid: 'bafy-e',
    hash: 'e'.repeat(64),
    bytes: Buffer.from('{}'),
    onChainTraceId: null,
    mode: 'live',
    leaseOwner: 'inst:1',
    leaseExpiresAt: new Date(Date.now() + 60_000),
  });

  const busy: any = await runReportJob('2026-12-01', { ...baseReportDeps(), owner: 'inst:2', dryRun: false });
  assert.equal(busy.status, 'BUSY');

  // Expire lease and take over
  table.rows.get('2026-12-01').leaseExpiresAt = new Date(Date.now() - 1000);
  const tracePublish = await import('../src/services/trace-publish.service');
  (tracePublish as any).publishPinnedDocument = async () => ({ onChainTraceId: 55n, publishTxHash: 'tx', mode: 'live' });
  const resumed: any = await runReportJob('2026-12-01', { ...baseReportDeps(), owner: 'inst:2', dryRun: false });
  assert.equal(resumed.status, 'PUBLISHED');
  assert.equal(resumed.onChainTraceId, 55n);
});

test('defaultReportDate returns previous UTC day and open period throws REPORT_PERIOD_OPEN (#418)', async () => {
  const { defaultReportDate, runReportJob } = await import('../src/services/transparency-report.service');
  const now = new Date('2026-12-02T00:10:00.000Z');
  assert.equal(defaultReportDate(now), '2026-12-01');
  await assert.rejects(
    () => runReportJob('2026-12-02', { now: () => now }),
    (err: any) => err.code === 'REPORT_PERIOD_OPEN',
  );
});

test('previousReport ignores non-PUBLISHED rows (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const { createLiveReportChainReader } = await import('../src/services/report-chain-reader');
  const table = makeMemoryReportTable();
  table.install(prisma);
  table.rows.set('2026-11-30', { date: '2026-11-30', status: 'PUBLISHED', onChainTraceId: 10n, hash: 'h10' });
  table.rows.set('2026-12-01', { date: '2026-12-01', status: 'BUILT', onChainTraceId: null, hash: 'h11' });

  const prev = await createLiveReportChainReader().previousReport('2026-12-02');
  assert.deepEqual(prev, { onChainTraceId: 10n, hash: 'h10' });
});

test('dry-run writes DRY_RUN and never pins; later live run rebuilds and publishes (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const ipfs = await import('../src/services/ipfs.service');
  const tracePublish = await import('../src/services/trace-publish.service');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);

  let pinCalls = 0;
  (ipfs as any).pinJson = async (doc: unknown, name: string) => {
    pinCalls++;
    return ipfs.prepareDocument(doc, name);
  };
  (tracePublish as any).publishPinnedDocument = async () => ({ onChainTraceId: 61n, publishTxHash: 'tx-61', mode: 'live' });

  const dry: any = await runReportJob('2026-12-01', { ...baseReportDeps(), owner: 'inst:1', dryRun: true });
  assert.equal(dry.status, 'DRY_RUN');
  assert.equal(pinCalls, 0);

  const live: any = await runReportJob('2026-12-01', { ...baseReportDeps(), owner: 'inst:1', dryRun: false });
  assert.equal(live.status, 'PUBLISHED');
  assert.equal(pinCalls, 1);
  assert.equal(live.onChainTraceId, 61n);
});

test('duplicate report traces for one date raise REPORT_DUPLICATE_TRACE (#418)', async () => {
  const { prisma } = await import('../src/lib/prisma');
  const tracePublish = await import('../src/services/trace-publish.service');
  const engine = await import('../src/services/ops-alerts/engine');
  const { runReportJob } = await import('../src/services/transparency-report.service');

  const table = makeMemoryReportTable();
  table.install(prisma);

  const hash = 'f'.repeat(64);
  table.rows.set('2026-12-01', {
    id: 'rep-1',
    date: '2026-12-01',
    status: 'PINNED',
    cid: 'bafy-f',
    hash,
    bytes: Buffer.from('{}'),
    onChainTraceId: null,
    mode: 'live',
    leaseOwner: null,
    leaseExpiresAt: null,
  });

  let alertRaised: any = null;
  (engine as any).raiseOpsAlert = async (opts: any) => { alertRaised = opts; };
  (tracePublish as any).publishPinnedDocument = async () => ({ onChainTraceId: 200n, publishTxHash: 'tx', mode: 'live' });

  const deps = baseReportDeps();
  let calls = 0;
  deps.reader = {
    marketTraceCount: async () => (calls++ === 0 ? 0n : 2n),
    marketTraceAt: async (_m: bigint, idx: bigint) => 200n + idx,
    getTrace: async () => ({ agent: AGENT_ID, action: 'report', trace_hash: Buffer.from(hash, 'hex') }),
  } as any;

  await runReportJob('2026-12-01', { ...deps, owner: 'inst:1', dryRun: false });
  assert.ok(alertRaised);
  assert.equal(alertRaised.subjectType, 'report_duplicate_trace');
  assert.equal(alertRaised.subjectKey, '2026-12-01');
});
