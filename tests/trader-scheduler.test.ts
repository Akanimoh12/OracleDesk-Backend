import test from 'node:test';
import assert from 'node:assert/strict';
import { runMarketAnalyses } from '../src/agents/trader-scheduler';

test('trader scheduler bounds concurrent analyses and preserves task order (including duplicate ids)', async () => {
  let active = 0;
  let peak = 0;
  const result = await runMarketAnalyses(
    [{ marketId: 'a', budgetMs: 1_000 }, { marketId: 'b', budgetMs: 1_000 }, { marketId: 'a', budgetMs: 1_000 }],
    async (task, _sig) => {
      active += 1;
      peak = Math.max(peak, active);
      await new Promise((resolve) => setTimeout(resolve, 5));
      active -= 1;
      return task.marketId;
    },
    { concurrency: 2 },
  );
  assert.equal(peak, 2);
  assert.deepEqual(result.map((item) => item.marketId), ['a', 'b', 'a']);
  assert.ok(result.every((item) => item.status === 'DONE'));
});

test('concurrency 1, three tasks of 20 ms each with budgetMs 30: all DONE', async () => {
  let fakeNow = 10_000;
  const result = await runMarketAnalyses(
    [
      { marketId: 'm1', budgetMs: 30 },
      { marketId: 'm2', budgetMs: 30 },
      { marketId: 'm3', budgetMs: 30 },
    ],
    async (task, sig) => {
      assert.equal(sig.aborted, false);
      fakeNow += 20;
      await new Promise((r) => setTimeout(r, 15));
      return task.marketId;
    },
    { concurrency: 1, now: () => fakeNow },
  );
  assert.deepEqual(result.map((r) => r.status), ['DONE', 'DONE', 'DONE']);
});

test('task exceeding its own budget reports DEADLINE_EXCEEDED with elapsedMs >= budgetMs', async () => {
  let fakeNow = 1_000;
  const result = await runMarketAnalyses(
    [{ marketId: 'slow', budgetMs: 25 }],
    async (_task, sig) => {
      await new Promise((_resolve, reject) => {
        sig.addEventListener('abort', () => {
          fakeNow += 30;
          reject(sig.reason);
        }, { once: true });
      });
    },
    { concurrency: 1, now: () => fakeNow },
  );
  assert.equal(result[0].status, 'DEADLINE_EXCEEDED');
  assert.ok(result[0].elapsedMs >= 25);
});

test('scanDeadlineAt reached while tasks remain: remaining tasks NOT_STARTED with elapsedMs 0', async () => {
  let fakeNow = 1_000;
  const result = await runMarketAnalyses(
    [
      { marketId: 'm1', budgetMs: 100 },
      { marketId: 'm2', budgetMs: 100 },
      { marketId: 'm3', budgetMs: 100 },
    ],
    async (task) => {
      fakeNow += 60;
      return task.marketId;
    },
    { concurrency: 1, now: () => fakeNow, scanDeadlineAt: 1_050 },
  );
  assert.equal(result[0].status, 'DONE');
  assert.equal(result[1].status, 'NOT_STARTED');
  assert.equal(result[1].elapsedMs, 0);
  assert.equal(result[2].status, 'NOT_STARTED');
  assert.equal(result[2].elapsedMs, 0);
});

test('parent signal aborted mid-task: running and queued tasks report CYCLE_ABORTED', async () => {
  const parent = new AbortController();
  let fakeNow = 1_000;
  const result = await runMarketAnalyses(
    [
      { marketId: 'm1', budgetMs: 500 },
      { marketId: 'm2', budgetMs: 500 },
    ],
    async (_task, sig) => {
      setTimeout(() => parent.abort(new Error('cycle timeout')), 10);
      await new Promise((_resolve, reject) => {
        sig.addEventListener('abort', () => {
          fakeNow += 10;
          reject(new DOMException('Aborted', 'AbortError'));
        }, { once: true });
      });
    },
    { concurrency: 1, signal: parent.signal, now: () => fakeNow },
  );
  assert.deepEqual(result.map((r) => r.status), ['CYCLE_ABORTED', 'CYCLE_ABORTED']);
  assert.equal(result[1].elapsedMs, 0);
});

test('task throwing without abort reports FAILED with error text', async () => {
  const result = await runMarketAnalyses(
    [{ marketId: 'bad', budgetMs: 500 }],
    async () => {
      throw new Error('boom');
    },
    { concurrency: 1 },
  );
  assert.equal(result[0].status, 'FAILED');
  assert.match(result[0].error ?? '', /Error: boom/);
});

test('scan deadline shorter than market budget reports DEADLINE_EXCEEDED', async () => {
  const fakeNow = 1_000;
  const result = await runMarketAnalyses(
    [{ marketId: 'm1', budgetMs: 5_000 }],
    async (_task, sig) => {
      await new Promise((_resolve, reject) => {
        sig.addEventListener('abort', () => reject(sig.reason), { once: true });
      });
    },
    { concurrency: 1, now: () => fakeNow, scanDeadlineAt: fakeNow + 20 },
  );
  assert.equal(result[0].status, 'DEADLINE_EXCEEDED');
});
