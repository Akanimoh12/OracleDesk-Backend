/**
 * The trader's decision policy, free of Prisma, chain and wall-clock access:
 * everything it needs comes through a TraderEnv. Production runs it with
 * `prodTraderEnv()`; the backtester runs the same code against replayed
 * history (#81).
 *
 * Full flow:
 *   0. Read the treasury budget (capital and caps); skip the cycle if it
 *      cannot be read (#76)
 *   1. Check daily drawdown against the live bankroll — pause if limit hit
 *   2. Mark open positions to market, then stop-loss check (liquidation value)
 *   3. Check for hedge opportunities on deteriorating positions
 *   4. Scan active markets for +EV opportunities
 *   5. For each mispriced market: compute Kelly size, check correlation,
 *      clamp to the treasury's headroom in base units, then trace and execute
 */
import { calculateKellySize } from '../services/kelly';
import { evaluateDailyDrawdown } from '../services/hedging.service';
import {
  MIN_TRADE_RAW,
  budgetSnapshot,
  clampSize,
  spend,
  type SizingBinding,
  type TreasuryBudget,
} from '../services/treasury-budget.service';
import { toDisplayUsdc, usdcFromNumber } from '../lib/amounts';
import { config } from '../config';
import { runMarketAnalyses, type MarketOutcomeStatus } from './trader-scheduler';
import { logger } from '../lib/logger';
import { correlation, newId } from '../lib/context';
import { canonicalJson, sha256Hex } from '../utils/hash.util';
import type { BuyOrder, DecisionRecord, MarketView, TraderEnv, DecisionPrice } from './trader-env';
import { StalePriceError } from '../services/market-price.service';
import type { AggregatedSignals, ConfidenceInterval, KellyResult } from '../types';

export interface TraderParams {
  minEdge: number;
  minLiquidity: number;
  horizonDays: number;
  /** Share of daily and per-market headroom left unused, in basis points (#76). */
  headroomSafetyBps: number;
  /** A budget older than this is re-read before the next order (#76). */
  budgetMaxAgeMs: number;
}

export const DEFAULT_PARAMS: TraderParams = {
  minEdge: 0.08,
  minLiquidity: 500,
  horizonDays: 14,   // markets expiring within 14 days
  headroomSafetyBps: config.TREASURY_HEADROOM_SAFETY_BPS,
  budgetMaxAgeMs: 60_000,
};

/** Ledger context recorded with every BuyOrder and SizingRecord (#266). */
export interface PriceAsOf {
  ledger: number;
  source: 'indexed' | 'rpc';
  lagLedgers: number;
  yesBps: string;
}

/** The sizing decision recorded in the trace: every intermediate size in base units (#76). */
export interface SizingRecord {
  kellyRaw: string;
  correlationRaw: string;
  marketExposureRaw: string;
  marketExposureEstimated: boolean;
  finalRaw: string;
  binding: SizingBinding;
  safetyBps: number;
  budget: Record<string, string>;
  /** Ledger view the decision was made against (#266). */
  priceAsOf: PriceAsOf;
}

diff --git a/docs/architecture.md b/docs/architecture.md
index ee26158..f01c8ed 100644
--- a/docs/architecture.md
+++ b/docs/architecture.md
@@ -708,7 +708,7 @@ The closed-form Kelly assumed any amount fills at the mid. The trader now sizes
 
 ## Backtesting (#81)
 
-`scripts/backtest.ts` replays stored market-core history through the trader's real decision code. The decisions live in `src/agents/trader-policy.ts` (`runTraderPolicy(env, params)`), which touches only a `TraderEnv` (`trader-env.ts`: a clock, reads of markets, positions and signals, execution, and a decision sink). `prodTraderEnv()` wraps Prisma and the chain service and `runTraderCycle()` is `runTraderPolicy(prodTraderEnv(), DEFAULT_PARAMS)`; `tests/backtest.test.ts` records every Prisma and chain call a cycle makes and asserts the sequence is unchanged.
+`scripts/backtest.ts` replays stored market-core history through the trader's real decision code. The decisions live in `src/agents/trader-policy.ts` (`runTraderPolicy(env, params)`), which touches only a `TraderEnv` (`trader-env.ts`: a clock, reads of markets, positions and signals, execution, control actions, and a decision sink). Control actions are explicit: on a drawdown breach the policy awaits `env.pause()` first and fails the cycle if the pause cannot be stored, and only then records the decision. `recordDecision()` is best effort and has no side effects, so a failed decision insert never blocks a pause. The backtester implements the same pause and skips cycles until it ends, like `gateCycle`. `prodTraderEnv()` wraps Prisma and the chain service and `runTraderCycle()` is `runTraderPolicy(prodTraderEnv(), DEFAULT_PARAMS)`; `tests/backtest.test.ts` records every Prisma and chain call a cycle makes and asserts the sequence is unchanged.
 
 ```bash
 npm run backtest -- --from 2026-10-01 --to 2026-10-15 --out ./bt \
diff --git a/src/agents/trader-env.ts b/src/agents/trader-env.ts
index 6f8c1ef..15e6ad4 100644
--- a/src/agents/trader-env.ts
+++ b/src/agents/trader-env.ts
@@ -177,7 +177,17 @@ export interface TraderEnv {
   hedge(rec: HedgeRecommendation): Promise<void>;
   buy(order: BuyOrder): Promise<ExecResult>;
   exit(positionId: string, reason: string, price: number): Promise<ExecResult>;
-  /** Trace sink: every decision the policy makes that is worth keeping. */
+  /**
+   * Persists a drawdown pause of the TRADER scope until `drawdown.pauseUntil`.
+   * Must reject when the pause was not stored: the policy treats that as fatal.
+   */
+  pause(drawdown: DrawdownEvaluation): Promise<void>;
+  /** Writes an operator-facing warning. Independent of recordDecision. */
+  warn(action: string, data: Record<string, unknown>): Promise<void>;
+  /**
+   * Trace sink: every decision the policy makes that is worth keeping. Logging
+   * only: the policy ignores its failures, so no control action may live here.
+   */
   recordDecision(d: DecisionRecord): Promise<void>;
   /** Ledger-tagged decision price for a market (#266). Throws StalePriceError when no fresh source is available. */
   price(m: MarketView): Promise<DecisionPrice>;
@@ -424,6 +434,13 @@ export function prodTraderEnv(): TraderEnv {
       return { ok: result.status === 'CONFIRMED' || result.status === 'SIMULATED', ...(result.code ? { reason: result.code } : {}) };
     },
 
+    // agent_controls is what the next cycle, every replica and chain writes check (#79).
+    pause: (drawdown) => recordDrawdownPause(drawdown),
+
+    async warn(action, data) {
+      await writeAgentLog({ agentType: 'TRADER', level: 'WARN', action, data });
+    },
+
     async recordDecision(d) {
       await recordAgentDecision({
         cycleId: d.cycleId,
@@ -439,27 +456,6 @@ export function prodTraderEnv(): TraderEnv {
         sizingRecord: d.sizingRecord ?? d.data.sizing,
         outcome: d.outcome,
       });
-      if (d.kind === 'TREASURY_READ_FAILED') {
-        await writeAgentLog({ agentType: 'TRADER', level: 'WARN', action: 'TREASURY_READ_FAILED', data: d.data }).catch(() => {});
-        return;
-      }
-      if (d.kind === 'DRAWDOWN_PAUSE') {
-        const { drawdownPct, dailyLoss, dailyLossRaw, pauseUntil } = d.data as {
-          drawdownPct: number;
-          dailyLoss: number;
-          dailyLossRaw: string;
-          pauseUntil?: string;
-        };
-        const evaluation: DrawdownEvaluation = {
-          isPaused: true,
-          drawdownPct,
-          dailyLoss,
-          dailyLossRaw: BigInt(dailyLossRaw),
-          pauseUntil: pauseUntil ? new Date(pauseUntil) : undefined,
-        };
-        await recordDrawdownPause(evaluation);
-        return;
-      }
       logger.debug({ decision: d.kind, marketId: d.marketId, ...d.data }, 'Trader decision');
     },
 
diff --git a/src/agents/trader-policy.ts b/src/agents/trader-policy.ts
index 2d779cc..35a2049 100644
--- a/src/agents/trader-policy.ts
+++ b/src/agents/trader-policy.ts
@@ -98,8 +98,18 @@ export async function runTraderPolicy(
 ): Promise<void> {
   const { signal } = opts;
   const cycleId = correlation().cycleId ?? newId('cyc');
-  const recordDecision = (decision: Omit<DecisionRecord, 'cycleId'>) =>
-    env.recordDecision({ ...decision, cycleId });
+  // Best effort: a failed decision insert must never stop the cycle or undo a
+  // control action. Anything safety-relevant goes through env.pause() instead.
+  const recordDecision = async (decision: Omit<DecisionRecord, 'cycleId'>): Promise<void> => {
+    try {
+      await env.recordDecision({ ...decision, cycleId });
+    } catch (err) {
+      logger.error(
+        { err, cycleId, kind: decision.kind, reasonCode: decision.reasonCode, marketId: decision.marketId },
+        'AGENT_DECISION_WRITE_FAILED',
+      );
+    }
+  };
   signal?.throwIfAborted();
 
   // Step 0: The treasury is the source of truth for capital and caps (#76).
@@ -109,11 +119,14 @@ export async function runTraderPolicy(
     budget = await env.budget();
   } catch (err) {
     logger.warn({ err: (err as Error)?.message }, 'Trader Agent: treasury budget read failed — skipping cycle');
-    await recordDecision({
-      kind: 'TREASURY_READ_FAILED',
-      reasonCode: 'TREASURY_READ_FAILED',
-      data: { error: String((err as Error)?.message ?? err).slice(0, 300) },
-    });
+    const data = { error: String((err as Error)?.message ?? err).slice(0, 300) };
+    // The warning does not depend on the decision insert, and neither can fail the cycle.
+    try {
+      await env.warn('TREASURY_READ_FAILED', data);
+    } catch (warnErr) {
+      logger.error({ err: warnErr, cycleId }, 'Trader Agent: TREASURY_READ_FAILED warning could not be written');
+    }
+    await recordDecision({ kind: 'TREASURY_READ_FAILED', reasonCode: 'TREASURY_READ_FAILED', data });
     return;
   }
   // Unresolved buys are invisible to the position checks, so read them once per cycle (#455).
@@ -137,6 +150,9 @@ export async function runTraderPolicy(
   const closedToday = await env.closedPnlSince(env.clock.startOfDay());
   const drawdown = evaluateDailyDrawdown(closedToday, budget.availableRaw, now);
   if (drawdown.isPaused) {
+    // Control action first, and deliberately not caught: if the pause cannot be
+    // persisted the cycle fails (closed) instead of carrying on as if it were.
+    await env.pause(drawdown);
     await recordDecision({
       kind: 'DRAWDOWN_PAUSE',
       reasonCode: 'DRAWDOWN_LIMIT',
diff --git a/src/backtest/engine.ts b/src/backtest/engine.ts
index 59d1937..df51344 100644
--- a/src/backtest/engine.ts
+++ b/src/backtest/engine.ts
@@ -19,7 +19,7 @@ import { StalePriceError } from '../services/market-price.service';
 import { MathError } from '../generated/fpmm';
 import { toDisplayUsdc, usdcFromNumber } from '../lib/amounts';
 import { canonicalJson, sha256Hex } from '../utils/hash.util';
-import { evaluateStopLoss, planHedges } from '../services/hedging.service';
+import { evaluateStopLoss, planHedges, type DrawdownEvaluation } from '../services/hedging.service';
 import { evaluateCorrelation } from '../services/correlation.service';
 import type { AggregatedSignals, HedgeRecommendation } from '../types';
 import { parseForecaster, type Forecaster } from './forecasters';
@@ -107,6 +107,8 @@ class Replay {
   turnoverRaw = 0n;
   stopLossCount = 0;
   drawdownPauses = 0;
+  /** End of the current drawdown pause: the replay's agent_controls row. */
+  pausedUntil: Date | null = null;
   externalTradesSkipped = 0;
   latestEventAt: Date | null = null;
   /** Ledger of the newest applied event: what the simulated pools are "as of". */
@@ -133,6 +135,19 @@ class Replay {
     return Math.floor(this.now.getTime() / 1000);
   }
 
+  /** Mirrors pauseAgent: a pause never shortens a longer one, and none means indefinite. */
+  pause(until?: Date): void {
+    const end = until ?? new Date(8.64e15);
+    if (this.pausedUntil && end.getTime() <= this.pausedUntil.getTime()) return;
+    this.pausedUntil = end;
+    this.drawdownPauses++;
+  }
+
+  /** Mirrors gateCycle: the pause ends exactly at `pausedUntil`. */
+  get paused(): boolean {
+    return this.pausedUntil !== null && this.now.getTime() < this.pausedUntil.getTime();
+  }
+
   /** Applies every not-yet-applied event with ledgerClosedAt ≤ now. */
   advance(now: Date): void {
     this.now = now;
@@ -497,10 +512,14 @@ class BacktestEnv implements TraderEnv {
     return this.r.exit(positionId, reason);
   }
 
-  async recordDecision(d: DecisionRecord) {
-    if (d.kind === 'DRAWDOWN_PAUSE') this.r.drawdownPauses++;
+  async pause(drawdown: DrawdownEvaluation) {
+    this.r.pause(drawdown.pauseUntil);
   }
 
+  async warn() {}
+
+  async recordDecision(_d: DecisionRecord) {}
+
   /** The replayed pool is the indexed state as of the newest applied event: never stale (#266). */
   async price(m: MarketView): Promise<DecisionPrice> {
     this.seen('price');
@@ -618,7 +637,8 @@ export function runOnce(inputs: BacktestInputs, cfg: BacktestConfig, impact: Imp
 
     for (let t = start; t <= end; t += stepMs) {
       replay.advance(new Date(t));
-      await policy(env, cfg.params);
+      // Production skips the whole cycle while TRADER is paused (gateCycle).
+      if (!replay.paused) await policy(env, cfg.params);
       curve.push({ t: new Date(t), equity: replay.equityRaw() });
     }
     return buildReport(replay, impact, curve, cfg.bankrollRaw);
diff --git a/src/backtest/report.ts b/src/backtest/report.ts
index b127538..5633164 100644
--- a/src/backtest/report.ts
+++ b/src/backtest/report.ts
@@ -32,7 +32,7 @@ function runSection(run: RunReport): string {
     `| Closed / still open | ${s.closedPositions} / ${s.openAtEnd} |`,
     `| Win rate (closed) | ${s.winRate === null ? 'n/a' : pct(s.winRate * 100)} |`,
     `| Stop-losses | ${s.stopLossCount} |`,
-    `| Daily-drawdown pause cycles | ${s.drawdownPauses} |`,
+    `| Daily-drawdown pauses | ${s.drawdownPauses} |`,
     `| Cap hits | ${caps} |`,
     `| Avg edge at entry | ${num(s.avgEdgeAtEntry)} |`,
     `| Forecast vs realised edge (resolved) | ${num(s.avgForecastEdgeResolved)} vs ${num(s.avgRealisedEdgeResolved)} |`,
diff --git a/src/services/hedging.service.ts b/src/services/hedging.service.ts
index 35468e2..6e8eb86 100644
--- a/src/services/hedging.service.ts
+++ b/src/services/hedging.service.ts
@@ -444,8 +444,9 @@ export function evaluateDailyDrawdown(closedPnlRaw: bigint[], bankrollRaw: bigin
 }
 
 /**
- * Logs and persists a drawdown pause. The pause lives in agent_controls, so
- * the next cycle, a restart and every other instance see it (#79).
+ * Persists and logs a drawdown pause. The pause lives in agent_controls, so
+ * the next cycle, a restart and every other instance see it (#79). Rejects only
+ * when the pause itself was not stored; the agent log row is best effort.
  */
 export async function recordDrawdownPause(result: DrawdownEvaluation): Promise<void> {
   logger.warn({
@@ -471,7 +472,7 @@ export async function recordDrawdownPause(result: DrawdownEvaluation): Promise<v
       dailyLossRaw: result.dailyLossRaw.toString(),
       pauseUntil: result.pauseUntil?.toISOString(),
     },
-  });
+  }).catch((err) => logger.error({ err }, 'Drawdown pause is stored, but its agent log row was not written'));
 }
 
 // ─── Internal helper ───
diff --git a/tests/helpers/fake-trader-env.ts b/tests/helpers/fake-trader-env.ts
index fdeb9bd..c10285a 100644
--- a/tests/helpers/fake-trader-env.ts
+++ b/tests/helpers/fake-trader-env.ts
@@ -4,6 +4,7 @@
  */
 import type { BuyOrder, DecisionRecord, Forecast, MarketView, PoolView, TraderEnv } from '../../src/agents/trader-env';
 import { priceYesBps, seedReserves } from '../../src/generated/fpmm';
+import type { DrawdownEvaluation } from '../../src/services/hedging.service';
 import type { TreasuryBudget } from '../../src/services/treasury-budget.service';
 import type { AggregatedSignals } from '../../src/types';
 
@@ -56,6 +57,8 @@ export function pool(yesProb = 0.55, opts: { seedUsdc?: bigint; feeBps?: bigint;
 export interface FakeEnv extends TraderEnv {
   buys: BuyOrder[];
   decisions: DecisionRecord[];
+  pauses: DrawdownEvaluation[];
+  warnings: Array<{ action: string; data: Record<string, unknown> }>;
   calls: string[];
   correlationBankrolls: number[];
   /** Sizes passed to the correlation check, in USDC. */
@@ -81,6 +84,8 @@ export function fakeTraderEnv(opts: {
   const env: FakeEnv = {
     buys: [],
     decisions: [],
+    pauses: [],
+    warnings: [],
     calls: [],
     correlationBankrolls: [],
     correlationSizes: [],
@@ -123,6 +128,8 @@ export function fakeTraderEnv(opts: {
     async hedge() {},
     async buy(order) { env.buys.push(order); return { ok: true }; },
     async exit() { return { ok: true }; },
+    async pause(d) { env.pauses.push(d); },
+    async warn(action, data) { env.warnings.push({ action, data }); },
     async recordDecision(d) { env.decisions.push(d); },
     async price(m) {
       const p = env.poolOf(m);
diff --git a/tests/trader-caps.test.ts b/tests/trader-caps.test.ts
index a5d5765..c7d6c1f 100644
--- a/tests/trader-caps.test.ts
+++ b/tests/trader-caps.test.ts
@@ -131,7 +131,9 @@ test('budget read failure skips the cycle and logs TREASURY_READ_FAILED', async
   assert.equal(env.decisions[0].kind, 'TREASURY_READ_FAILED');
   assert.match(String(env.decisions[0].data.error), /rpc unreachable/);
 
-  // Production writes the durable decision record and retains the agent log.
+  assert.equal(env.warnings[0].action, 'TREASURY_READ_FAILED');
+
+  // Production writes the agent log and the decision record independently.
   const { prisma } = await import('../src/lib/prisma');
   const { prodTraderEnv } = await import('../src/agents/trader-env');
   const logs: any[] = [];
@@ -140,7 +142,10 @@ test('budget read failure skips the cycle and logs TREASURY_READ_FAILED', async
   (prisma.agentLog.create as any) = async ({ data }: any) => { logs.push(data); return data; };
   (prisma.agentDecision.upsert as any) = async ({ create }: any) => { decisions.push(create); return create; };
   try {
-    await prodTraderEnv().recordDecision(env.decisions[0]);
+    const prod = prodTraderEnv();
+    await prod.warn(env.warnings[0].action, env.warnings[0].data);
+    await prod.recordDecision(env.decisions[0]);
+    assert.equal(logs.length, 1);
     assert.equal(logs[0].action, 'TREASURY_READ_FAILED');
     assert.equal(logs[0].agentType, 'TRADER');
     assert.equal(decisions[0].reasonCode, 'TREASURY_READ_FAILED');
@@ -156,6 +161,7 @@ test('bankroll for drawdown and correlation equals available capital', async ()
   // A 40 USDC loss is 4% of 1 000 (pause at 3%) but 0.4% of 10 000.
   const small = fakeTraderEnv({ budget: async () => budget({ availableRaw: 1_000n * USDC }), closedPnl: [-40n * USDC] });
   await run(small, params);
+  assert.equal(small.pauses.length, 1);
   assert.equal(small.decisions[0].kind, 'DRAWDOWN_PAUSE');
   assert.equal(small.buys.length, 0);
 
diff --git a/tests/trader-pause.test.ts b/tests/trader-pause.test.ts
new file mode 100644
index 0000000..6f11259
--- /dev/null
+++ b/tests/trader-pause.test.ts
@@ -0,0 +1,152 @@
+/**
+ * The drawdown breaker is a control action, not a log line: the pause is
+ * persisted before the decision is recorded, its failure is fatal, and a
+ * failed decision insert can neither skip nor undo it.
+ */
+import test from 'node:test';
+import assert from 'node:assert/strict';
+import { setupTestEnv } from './helpers/env';
+import { fakeHoldDelegate } from './helpers/fake-holds';
+import { USDC, budget, fakeTraderEnv } from './helpers/fake-trader-env';
+
+setupTestEnv();
+
+const HOUR = 3_600_000;
+
+async function policy() {
+  const { DEFAULT_PARAMS, runTraderPolicy } = await import('../src/agents/trader-policy');
+  return { params: DEFAULT_PARAMS, run: runTraderPolicy };
+}
+
+/** A 40 USDC loss on 1 000 USDC: 4%, past the 3% limit. */
+const breached = () => fakeTraderEnv({ budget: async () => budget({ availableRaw: 1_000n * USDC }), closedPnl: [-40n * USDC] });
+
+test('the pause is persisted before the decision is recorded', async () => {
+  const { params, run } = await policy();
+  const env = breached();
+  const order: string[] = [];
+  const { pause, recordDecision } = env;
+  env.pause = async (d) => { order.push('pause'); await pause(d); };
+  env.recordDecision = async (d) => { order.push(`decision:${d.kind}`); await recordDecision(d); };
+  await run(env, params);
+  assert.deepEqual(order, ['pause', 'decision:DRAWDOWN_PAUSE']);
+  assert.equal(env.pauses[0].pauseUntil!.getTime(), env.clock.now().getTime() + 4 * HOUR);
+  assert.equal(env.buys.length, 0);
+});
+
+test('a failed decision insert neither loses the pause nor fails the cycle', async () => {
+  const { params, run } = await policy();
+  const env = breached();
+  env.recordDecision = async () => { throw new Error('enum value not migrated'); };
+  await run(env, params);
+  assert.equal(env.pauses.length, 1);
+  assert.equal(env.buys.length, 0);
+});
+
+test('a pause that cannot be persisted fails the cycle closed', async () => {
+  const { params, run } = await policy();
+  const env = breached();
+  env.pause = async () => { throw new Error('agent_controls unavailable'); };
+  await assert.rejects(run(env, params), /agent_controls unavailable/);
+  assert.equal(env.decisions.length, 0, 'no decision claims a pause that was not stored');
+  assert.equal(env.buys.length, 0);
+  assert.ok(!env.calls.includes('openPositions') && !env.calls.includes('candidateMarkets'), 'nothing runs after the breaker');
+});
+
+test('TREASURY_READ_FAILED warns even when the decision insert fails, and vice versa', async () => {
+  const { params, run } = await policy();
+  const noBudget = { budget: async () => { throw new Error('rpc unreachable'); } };
+
+  const a = fakeTraderEnv(noBudget);
+  a.recordDecision = async () => { throw new Error('lock timeout'); };
+  await run(a, params);
+  assert.equal(a.warnings[0].action, 'TREASURY_READ_FAILED');
+  assert.match(String(a.warnings[0].data.error), /rpc unreachable/);
+
+  const b = fakeTraderEnv(noBudget);
+  b.warn = async () => { throw new Error('agent_logs down'); };
+  await run(b, params);
+  assert.equal(b.decisions[0].kind, 'TREASURY_READ_FAILED');
+});
+
+test('production: agent_controls is paused and listeners fire with the decision and log tables down', async () => {
+  const { params, run } = await policy();
+  const { prisma } = await import('../src/lib/prisma');
+  const { prodTraderEnv } = await import('../src/agents/trader-env');
+  const controls = await import('../src/services/agent-controls.service');
+  const p = prisma as any;
+
+  const row: any = { scope: 'TRADER', paused: false, reason: null, source: null, pausedUntil: null, pausedBy: null, version: 0 };
+  const down = async () => { throw new Error('insert failed'); };
+  p.agentControlHold = fakeHoldDelegate();
+  p.agentControl = { findMany: async () => [{ ...row }] };
+  p.agentDecision = { upsert: down };
+  p.agentLog = { create: down };
+  p.$transaction = async (fn: any) => fn({
+    $queryRawUnsafe: async () => [{ ...row }],
+    agentControl: { update: async ({ data: { version: _v, ...data } }: any) => { Object.assign(row, data); row.version++; } },
+    agentControlEvent: { create: async () => ({}) },
+  });
+
+  const fired: string[] = [];
+  const off = controls.onAgentPaused((scope, source) => fired.push(`${scope}:${source}`));
+  try {
+    const now = new Date();
+    const env = breached();
+    const prod = prodTraderEnv();
+    env.clock = { now: () => now, startOfDay: () => now };
+    env.pause = prod.pause;
+    env.recordDecision = prod.recordDecision;
+    await run(env, params);
+
+    assert.equal(row.paused, true);
+    assert.equal(row.source, 'drawdown');
+    assert.equal(row.pausedUntil.getTime(), now.getTime() + 4 * HOUR);
+    assert.deepEqual(fired, ['TRADER:drawdown']);
+    await assert.rejects(controls.assertAgentActive('TRADER'), (e: any) => e.code === 'AGENT_PAUSED');
+  } finally {
+    off();
+  }
+});
+
+test('production: recordDecision has no side effects', async () => {
+  const { prisma } = await import('../src/lib/prisma');
+  const { prodTraderEnv } = await import('../src/agents/trader-env');
+  const p = prisma as any;
+  const writes: string[] = [];
+  p.agentDecision = { upsert: async () => { writes.push('decision'); } };
+  p.agentLog = { create: async () => { writes.push('log'); } };
+  p.$transaction = async () => { writes.push('transaction'); };
+  await prodTraderEnv().recordDecision({
+    cycleId: 'cyc_1', kind: 'DRAWDOWN_PAUSE', reasonCode: 'DRAWDOWN_LIMIT',
+    data: { drawdownPct: 0.04, dailyLoss: 40, dailyLossRaw: '400000000', pauseUntil: new Date().toISOString() },
+  });
+  assert.deepEqual(writes, ['decision']);
+});
+
+test('backtest: a pause skips cycles for 4 h, across UTC midnight, like production', async () => {
+  const { runBacktest } = await import('../src/backtest/engine');
+  const { DEFAULT_PARAMS } = await import('../src/agents/trader-policy');
+  const start = Date.UTC(2026, 9, 1, 21);
+  const ran: number[] = [];
+  const report = await runBacktest(
+    { events: [], signals: [], forecasts: [] },
+    {
+      from: new Date(start).toISOString(), to: new Date(start + 6 * HOUR).toISOString(), stepMinutes: 60,
+      bankrollRaw: 1_000n * USDC, maxTradeRaw: 500n * USDC, maxMarketRaw: 500n * USDC, maxDailyRaw: 500n * USDC,
+      forecaster: 'prior', seed: 1, params: DEFAULT_PARAMS,
+    } as any,
+    {
+      impacts: ['reset'],
+      policy: async (env) => {
+        const now = env.clock.now();
+        ran.push((now.getTime() - start) / HOUR);
+        if (ran.length === 2) { // 22:00: pause until 02:00
+          await env.pause({ isPaused: true, drawdownPct: 0.04, dailyLoss: 40, dailyLossRaw: 40n * USDC, pauseUntil: new Date(now.getTime() + 4 * HOUR) });
+        }
+      },
+    },
+  );
+  assert.deepEqual(ran, [0, 1, 5, 6], 'nothing runs at 23:00, 00:00 or 01:00; the cycle at 02:00 does');
+  assert.equal(report.runs.reset!.summary.drawdownPauses, 1);
+});

export type ExplainStep =
  | { step: 'FORECAST'; p: number; ci: ConfidenceInterval; available: boolean }
  | { step: 'EDGE'; edge: number; minEdge: number; pass: boolean }
  | { step: 'KELLY'; conservativeProb: number; sidePrice: number; result: KellyResult }
  | { step: 'CAPS'; sizing: SizingRecord }
  | { step: 'ORDER'; order: BuyOrder }
  | { step: 'OUTCOME'; branch: string };

export interface Explainer { step(step: ExplainStep): void }

/** Budget state shared by the orders of one cycle. */
interface CycleBudget {
  current: TreasuryBudget;
  /** Markets with an unresolved buy in flight (#455). */
  inflightMarkets: Set<string>;
}

export async function runTraderPolicy(
  env: TraderEnv,
  params: TraderParams,
  opts: { signal?: AbortSignal } = {},
): Promise<void> {
  const { signal } = opts;
  const cycleId = correlation().cycleId ?? newId('cyc');
  const recordDecision = (decision: Omit<DecisionRecord, 'cycleId'>) =>
    env.recordDecision({ ...decision, cycleId });
  signal?.throwIfAborted();

  // Step 0: The treasury is the source of truth for capital and caps (#76).
  // Without it there is no safe size: fail closed, never fall back to a constant.
  let budget: TreasuryBudget;
  try {
    budget = await env.budget();
  } catch (err) {
    logger.warn({ err: (err as Error)?.message }, 'Trader Agent: treasury budget read failed — skipping cycle');
    await recordDecision({
      kind: 'TREASURY_READ_FAILED',
      reasonCode: 'TREASURY_READ_FAILED',
      data: { error: String((err as Error)?.message ?? err).slice(0, 300) },
    });
    return;
  }
  // Unresolved buys are invisible to the position checks, so read them once per cycle (#455).
  let inflightMarkets = new Set<string>();
  try {
    const inflight = await env.inflight?.();
    if (inflight) {
      inflightMarkets = new Set(inflight.byMarket.keys());
      if (inflight.orphanTradeIds.length > 0) {
        logger.warn({ tradeIds: inflight.orphanTradeIds }, 'INFLIGHT_ORPHAN_TRADE');
      }
    }
  } catch (err) {
    logger.warn({ err: (err as Error)?.message }, 'Trader Agent: in-flight exposure read failed');
  }
  const cycle: CycleBudget = { current: budget, inflightMarkets };
  const bankroll = toDisplayUsdc(budget.availableRaw);

  // Step 1: Check daily drawdown limit against the live bankroll
  const now = env.clock.now();
  const closedToday = await env.closedPnlSince(env.clock.startOfDay());
  const drawdown = evaluateDailyDrawdown(closedToday, budget.availableRaw, now);
  if (drawdown.isPaused) {
    await recordDecision({
      kind: 'DRAWDOWN_PAUSE',
      reasonCode: 'DRAWDOWN_LIMIT',
      data: {
        drawdownPct: drawdown.drawdownPct,
        dailyLoss: drawdown.dailyLoss,
        dailyLossRaw: drawdown.dailyLossRaw.toString(),
        pauseUntil: drawdown.pauseUntil?.toISOString(),
      },
    });
    logger.warn({ drawdownPct: drawdown.drawdownPct }, 'Trader Agent: paused due to drawdown limit');
    return;
  }

  signal?.throwIfAborted();

  // Step 2: Mark to market, then check every open position
  await env.markToMarket?.();
  signal?.throwIfAborted();
  const openPositions = await env.openPositions();

  for (const position of openPositions) {
    signal?.throwIfAborted();
    const { shouldClose, reason } = await env.stopLoss(position);
    if (shouldClose && reason) {
      const exit = await env.exit(position.id, 'STOP_LOSS', position.currentPrice ?? position.entryPrice);
      await recordDecision({
        kind: 'STOP_LOSS', marketId: position.marketId,
        reasonCode: 'STOP_LOSS_TRIGGERED',
        positionId: position.id,
        outcome: { exited: exit.ok, ...(exit.reason ? { exitReason: exit.reason } : {}) },
        data: { positionId: position.id, reason, exited: exit.ok, ...(exit.reason ? { exitReason: exit.reason } : {}) },
      });
      logger.info({ positionId: position.id, reason, exited: exit.ok }, 'Stop-loss triggered');
    }
  }

  signal?.throwIfAborted();

  // Step 3: Hedge opportunities
  const hedgeRecs = await env.hedges();
  for (const rec of hedgeRecs) {
    signal?.throwIfAborted();
    try {
      await env.hedge(rec);
    } catch (err) {
      logger.warn({ err, rec }, 'Trader Agent: hedge failed');
      await recordDecision({
        kind: 'HEDGE',
        reasonCode: 'HEDGE_FAILED',
        marketId: rec.hedgeMarketId,
        data: { ...rec, error: String(err).slice(0, 300) },
        outcome: { status: 'FAILED' },
      });
      continue;
    }
    await recordDecision({
      kind: 'HEDGE',
      reasonCode: 'HEDGE_EXECUTED',
      marketId: rec.hedgeMarketId,
      data: { ...rec },
      outcome: { status: 'EXECUTED' },
    });
  }

  signal?.throwIfAborted();

  // Step 4: Scan markets for opportunities
  const signals = await env.signals(now, signal);
  const activeMarkets = await env.candidateMarkets(now, {
    minLiquidity: params.minLiquidity,
    horizonDays: params.horizonDays,
  });

  // Circuit breaker: abort the scan if too many consecutive stale-price markets (#266).
  let consecutiveStale = 0;
  const scanStart = env.clock.now().getTime();
  const scheduled = await runMarketAnalyses(
    activeMarkets.map((market) => ({ marketId: market.id, budgetMs: config.TRADER_MARKET_DEADLINE_MS })),
    async (task, marketSignal) => {
      const market = activeMarkets.find((candidate) => candidate.id === task.marketId);
      if (!market) throw new Error(`market ${task.marketId} disappeared from candidate set`);
      return analyzeAndTradeMarket(env, params, cycle, market, signals, recordDecision, marketSignal);
    },
    // All time comes from the env clock so a replay's deadlines do not depend on wall-clock speed (#466).
    {
      concurrency: config.TRADER_MARKET_CONCURRENCY,
      signal,
      now: () => env.clock.now().getTime(),
      scanDeadlineAt: scanStart + config.TRADER_SCAN_BUDGET_MS,
    },
  );
  const REASON: Record<Exclude<MarketOutcomeStatus, 'DONE'>, AgentDecisionReason> = {
    NOT_STARTED: 'MARKET_NOT_STARTED' as AgentDecisionReason,
    DEADLINE_EXCEEDED: 'MARKET_DEADLINE_EXCEEDED' as AgentDecisionReason,
    CYCLE_ABORTED: 'MARKET_ANALYSIS_ABORTED' as AgentDecisionReason,
    FAILED: 'MARKET_ANALYSIS_FAILED' as AgentDecisionReason,
  };
  const counts: Record<MarketOutcomeStatus, number> = {
    DONE: 0,
    NOT_STARTED: 0,
    DEADLINE_EXCEEDED: 0,
    CYCLE_ABORTED: 0,
    FAILED: 0,
  };
  for (const result of scheduled) {
    counts[result.status]++;
    if (result.status !== 'DONE') {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: REASON[result.status],
        marketId: result.marketId,
        data: { status: result.status, elapsedMs: result.elapsedMs, error: result.error },
      });
      continue;
    }
    signal?.throwIfAborted();
    const stale = result.value;
    if (stale) {
      consecutiveStale++;
      if (consecutiveStale >= config.TRADER_STALE_ABORT_COUNT) {
        await recordDecision({
          kind: 'SKIP',
          reasonCode: 'PRICE_SOURCE_DOWN',
          data: { reason: 'PRICE_SOURCE_DOWN', consecutiveStale },
        });
        logger.warn({ consecutiveStale }, 'Trader Agent: price source down — aborting market scan');
        break;
      }
    } else {
      consecutiveStale = 0;
    }
  }
  if (counts.NOT_STARTED > 0) {
    await recordDecision({
      kind: 'SKIP',
      reasonCode: 'MARKET_NOT_STARTED' as AgentDecisionReason,
      data: { scan: counts },
    });
  }

  logger.info({ scan: counts }, 'Trader Agent: cycle complete');
}

/** Returns true when the market was skipped due to a stale price (for circuit breaker tracking). */
export async function analyzeMarket(
  env: TraderEnv,
  params: TraderParams,
  cycle: CycleBudget,
  market: MarketView,
  signals: AggregatedSignals,
  recordDecision: (decision: Omit<DecisionRecord, 'cycleId'>) => Promise<void>,
  signal?: AbortSignal,
  opts: { explain?: Explainer } = {},
): Promise<boolean> {
  const finish = async (branch: string, stale = false) => {
    opts.explain?.step({ step: 'OUTCOME', branch });
    return stale;
  };
  try {
    // Skip if we already have an open position in this market
    if (await env.hasOpenPosition(market.id)) {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'POSITION_ALREADY_OPEN',
        marketId: market.id,
        data: { reason: 'POSITION_ALREADY_OPEN' },
      });
      return finish('POSITION_ALREADY_OPEN');
    }

    // Skip if a buy on this market was submitted but is not confirmed yet (#455).
    if (cycle.inflightMarkets.has(market.id)) {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'TRADE_IN_FLIGHT',
        marketId: market.id,
        data: { reason: 'TRADE_IN_FLIGHT' },
      });
      return finish('TRADE_IN_FLIGHT');
    }

    // Guard: skip markets without an on-chain id — price() cannot serve them (#266).
    if (!market.onChainMarketId) {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'MARKET_NOT_ON_CHAIN',
        marketId: market.id,
        data: { reason: 'NOT_ON_CHAIN' },
      });
      return finish('MARKET_NOT_ON_CHAIN');
    }

    // Step 0 of pricing: get a ledger-tagged price BEFORE spending LLM budget on a forecast (#266).
    let decisionPriceResult: DecisionPrice;
    try {
      decisionPriceResult = await env.price(market);
    } catch (err) {
      if (err instanceof StalePriceError) {
        await recordDecision({
          kind: 'SKIP', marketId: market.id,
          reasonCode: 'PRICE_STALE',
          data: { reason: 'PRICE_STALE', detail: (err as StalePriceError).details },
        });
        return finish('PRICE_STALE', true); // signal stale to circuit breaker
      }
      throw err;
    }

    const marketProb = Number(decisionPriceResult.yesBps) / 10_000;
    const priceAsOf: PriceAsOf = {
      ledger: decisionPriceResult.asOfLedger,
      source: decisionPriceResult.source,
      lagLedgers: decisionPriceResult.lagLedgers,
      yesBps: decisionPriceResult.yesBps.toString(),
    };

    const forecast = await env.forecast(market, signals);
    opts.explain?.step({ step: 'FORECAST', p: forecast?.p ?? 0, ci: forecast?.ci ?? { lower: 0, upper: 0 }, available: Boolean(forecast) });
    if (!forecast) {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'FORECAST_UNAVAILABLE',
        marketId: market.id,
        data: { reason: 'FORECAST_UNAVAILABLE', signalCount: signals.signalCount },
      });
      return finish('FORECAST_UNAVAILABLE');
    }
    const forecastRef = sha256Hex(canonicalJson(forecast));
    const { p: agentProb, ci: confidenceInterval } = forecast;

    // Compute edge
    const edge = agentProb - marketProb;
    opts.explain?.step({ step: 'EDGE', edge, minEdge: params.minEdge, pass: Math.abs(edge) >= params.minEdge });

    // Guard: insufficient edge
    if (Math.abs(edge) < params.minEdge) {
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'EDGE_BELOW_MIN',
        marketId: market.id,
        forecastRef,
        data: { edge, minEdge: params.minEdge, p: forecast.p, marketProb },
      });
      return finish('EDGE_BELOW_MIN');
    }

    // Kelly sizing — use conservative end of CI. Everything is from the side
    // being bought: a NO bet compares P(NO) = 1 − ci.upper with the NO price
    // 1 − marketProb, never with the YES price.
    const conservativeProb = edge > 0 ? confidenceInterval.lower : 1 - confidenceInterval.upper;
    const sidePrice = edge > 0 ? marketProb : 1 - marketProb;
    // A budget read more than budgetMaxAgeMs ago is re-read before sizing.
    if (env.clock.now().getTime() - cycle.current.readAt.getTime() > params.budgetMaxAgeMs) {
      cycle.current = await env.budget();
    }
    const budget = cycle.current;
    const bankroll = toDisplayUsdc(budget.availableRaw);

    const kellyResult = calculateKellySize({
      agentProbability:  Math.max(0.01, conservativeProb),
      marketProbability: sidePrice,
      bankroll,
      netOdds:           (1 - sidePrice) / sidePrice,
    });
    opts.explain?.step({ step: 'KELLY', conservativeProb, sidePrice, result: kellyResult });

    // Correlation check — may reduce position size
    const direction = edge > 0 ? 'YES' : 'NO';

    if (kellyResult.betSize <= 0) {
      // The point edge clears minEdge but the conservative end of the interval
      // does not: intended, the forecast is too uncertain to size (#75).
      logger.debug({ marketId: market.id, edge, conservativeProb, sidePrice }, 'SIZE_ZERO_WIDE_CI: interval too wide to size');
      await recordDecision({
        kind: 'SKIP', marketId: market.id,
        reasonCode: 'SIZE_ZERO_WIDE_CI',
        forecastRef,
        data: { reason: 'SIZE_ZERO_WIDE_CI', direction, edge, p: agentProb, ci: confidenceInterval },
      });
      return finish('SIZE_ZERO_WIDE_CI');
    }
    const correlation = await env.correlation(market.id, kellyResult.betSize, direction, bankroll);

    // Treasury caps, in base units, before any trace exists (#76). Floats stop
    // here: Kelly and correlation are display-USDC inputs, the order is raw.
    const kellyRaw = usdcFromNumber(kellyResult.betSize);
    const correlationRaw = usdcFromNumber(Math.max(0, correlation.adjustedPositionSize));
    const exposure = await env.marketExposure(market.id);
    const headroomRaw = budget.maxMarketRaw > exposure.totalRaw ? budget.maxMarketRaw - exposure.totalRaw : 0n;
    const clamped = clampSize(correlationRaw, budget, headroomRaw, params.headroomSafetyBps);
    const binding: SizingBinding = clamped.binding === 'KELLY' && correlationRaw < kellyRaw ? 'CORRELATION' : clamped.binding;
    const sizing: SizingRecord = {
      kellyRaw: kellyRaw.toString(),
      correlationRaw: correlationRaw.toString(),
      marketExposureRaw: exposure.totalRaw.toString(),
      marketExposureEstimated: exposure.estimated,
      finalRaw: clamped.sizeRaw.toString(),
      binding,
      safetyBps: params.headroomSafetyBps,
      budget: budgetSnapshot(budget),
      priceAsOf,
    };
    opts.explain?.step({ step: 'CAPS', sizing });

    if (clamped.sizeRaw < MIN_TRADE_RAW) {
      logger.debug({ marketId: market.id, binding, finalRaw: sizing.finalRaw }, 'Position size below minimum after caps — skipping');
      await recordDecision({
        kind: 'SKIP',
        reasonCode: 'SIZE_BELOW_MIN',
        marketId: market.id,
        forecastRef,
        sizingRecord: sizing as unknown as Record<string, unknown>,
        data: { reason: 'SIZE_BELOW_MIN', direction, edge, sizing },
      });
      return finish('SIZE_BELOW_MIN');
    }

    const amount = toDisplayUsdc(clamped.sizeRaw);
    const price  = direction === 'YES' ? marketProb : 1 - marketProb;

    signal?.throwIfAborted();

    const order: BuyOrder = {
      marketId: market.id,
      direction,
      amount,
      amountRaw: clamped.sizeRaw,
      price,
      marketProb,
      edge,
      kelly: kellyResult.halfKelly,
      forecast,
      correlation,
      sizing,
      priceAsOf,
    };
    opts.explain?.step({ step: 'ORDER', order });
    const result = await env.buy(order);
    if (result.ok) cycle.current = spend(cycle.current, clamped.sizeRaw);
    await recordDecision({
      kind: result.ok ? 'BUY' : 'SKIP',
      reasonCode: result.ok ? 'BUY_ACCEPTED' : 'BUY_REJECTED',
      marketId: market.id,
      traceId: result.traceId,
      tradeId: result.tradeId,
      positionId: result.positionId,
      forecastRef,
      sizingRecord: sizing as unknown as Record<string, unknown>,
      outcome: result.outcome ?? { accepted: result.ok, ...(result.reason ? { reason: result.reason } : {}) },
      data: { direction, amount, amountRaw: sizing.finalRaw, binding, edge, ...(result.reason ? { reason: result.reason } : {}) },
    });

    if (result.ok) logger.info({ marketId: market.id, direction, amount, binding, edge }, 'Trader Agent: trade executed');
    return finish(result.ok ? 'BUY_ACCEPTED' : 'BUY_REJECTED');
  } catch (err) {
    logger.warn({ err, marketId: market.id }, 'Trader Agent: market analysis failed');
    await recordDecision({
      kind: 'SKIP',
      reasonCode: 'MARKET_ANALYSIS_FAILED',
      marketId: market.id,
      data: { error: String(err).slice(0, 300) },
      outcome: { status: 'FAILED' },
    });
    return finish('MARKET_ANALYSIS_FAILED');
  }
}
