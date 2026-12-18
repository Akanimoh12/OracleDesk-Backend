export type MarketOutcomeStatus = 'DONE' | 'NOT_STARTED' | 'DEADLINE_EXCEEDED' | 'CYCLE_ABORTED' | 'FAILED';

export interface MarketTask {
  marketId: string;
  /** Per-market analysis budget in milliseconds, measured from when work starts. */
  budgetMs: number;
}

export interface MarketOutcome {
  marketId: string;
  status: MarketOutcomeStatus;
  elapsedMs: number;
  error?: string;
}

export interface SchedulerOptions {
  concurrency: number;
  signal?: AbortSignal;
  now?: () => number;
  /** Absolute epoch ms after which no new task starts and running tasks are cut. */
  scanDeadlineAt?: number;
}

const MARKET_DEADLINE = Symbol('market-deadline');

function errorClass(err: unknown): string {
  if (err instanceof Error) {
    const code = (err as { code?: unknown }).code;
    const prefix = typeof code === 'string' && code ? `${err.name}[${code}]` : err.name || 'Error';
    const msg = err.message ? `: ${err.message.slice(0, 200)}` : '';
    return `${prefix}${msg}`;
  }
  return String(err).slice(0, 200);
}

/** Runs market analysis concurrently, while leaving commits to the caller. */
export async function runMarketAnalyses<T>(
  tasks: MarketTask[],
  analyze: (task: MarketTask, signal: AbortSignal) => Promise<T>,
  options: SchedulerOptions,
): Promise<Array<MarketOutcome & { value?: T }>> {
  const concurrency = Math.max(1, Math.floor(options.concurrency));
  const now = options.now ?? Date.now;
  const results = new Array<MarketOutcome & { value?: T }>(tasks.length);
  let next = 0;

  const worker = async (): Promise<void> => {
    while (next < tasks.length) {
      const i = next++;
      const task = tasks[i];
      const started = now();
      if (options.signal?.aborted) {
        results[i] = { marketId: task.marketId, status: 'CYCLE_ABORTED', elapsedMs: 0 };
        continue;
      }
      if (options.scanDeadlineAt !== undefined && started >= options.scanDeadlineAt) {
        results[i] = { marketId: task.marketId, status: 'NOT_STARTED', elapsedMs: 0 };
        continue;
      }
      const deadlineAt = Math.min(started + task.budgetMs, options.scanDeadlineAt ?? Infinity);
      const controller = new AbortController();
      const abort = () => controller.abort(options.signal?.reason);
      options.signal?.addEventListener('abort', abort, { once: true });
      const timer = setTimeout(() => controller.abort(MARKET_DEADLINE), Math.max(0, deadlineAt - started));
      try {
        const value = await analyze(task, controller.signal);
        results[i] = { marketId: task.marketId, status: 'DONE', elapsedMs: now() - started, value };
      } catch (err) {
        const status: MarketOutcomeStatus = !controller.signal.aborted
          ? 'FAILED'
          : controller.signal.reason === MARKET_DEADLINE
            ? 'DEADLINE_EXCEEDED'
            : 'CYCLE_ABORTED';
        results[i] = {
          marketId: task.marketId,
          status,
          elapsedMs: now() - started,
          error: errorClass(err),
        };
      } finally {
        clearTimeout(timer);
        options.signal?.removeEventListener('abort', abort);
      }
    }
  };

  await Promise.all(Array.from({ length: Math.min(concurrency, tasks.length) }, worker));
  return results;
}
