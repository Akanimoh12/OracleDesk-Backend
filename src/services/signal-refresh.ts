// Single-flight provider refresh with failure backoff (#470).
//
// Replaces the old per-caller `ensureFresh`: at most one provider call per
// source at a time (in process, and across processes through a Redis lease),
// and a provider that keeps failing is retried on an exponential schedule
// instead of on every cycle. Backoff is derived from `signal_fetches` rows, so
// it survives restarts and is shared by every process.
//
// Edge cases:
//   - `skipped_no_key` rows and aborted attempts never count toward backoff.
//   - Waiters never start a second call; a wait timeout is not an error, the
//     caller just reads whatever the store has.
//   - One caller's abort rejects only that caller, never the shared refresh.
//   - Redis down: falls back to in-process single-flight (a double fetch across
//     processes is possible in that degraded mode, and is accepted).
import { randomUUID } from 'node:crypto';
import { config } from '../config';
import { logger } from '../lib/logger';
import { nowMs } from '../lib/clock';
import { RELEASE_LOCK_SCRIPT, getRedis } from '../lib/redis';
import { getSignalStore, type FetchHistory } from './signal-store.service';

export type RefreshDecision = { kind: 'fresh' } | { kind: 'backoff'; untilMs: number } | { kind: 'due' };

export interface RefreshConfig {
  refreshMs: number;
  baseMs: number;
  maxMs: number;
}

export interface RefreshOutcome {
  source: string;
  fetched: boolean;
  reason?: 'fresh' | 'backoff' | 'waited' | 'wait_timeout';
}

export function decideRefresh(h: FetchHistory, nowMillis: number, cfg: RefreshConfig): RefreshDecision {
  if (h.lastOkAt && nowMillis - h.lastOkAt.getTime() < cfg.refreshMs) return { kind: 'fresh' };
  if (h.consecutiveFailures > 0 && h.lastAttemptAt) {
    const delay = Math.min(cfg.baseMs * 2 ** (h.consecutiveFailures - 1), cfg.maxMs);
    const until = h.lastAttemptAt.getTime() + delay;
    if (nowMillis < until) return { kind: 'backoff', untilMs: until };
  }
  return { kind: 'due' };
}

function refreshConfig(): RefreshConfig {
  return {
    refreshMs: config.SIGNAL_REFRESH_MINUTES * 60_000,
    baseMs: config.SIGNAL_BACKOFF_BASE_MS,
    maxMs: config.SIGNAL_BACKOFF_MAX_MS,
  };
}

const inflight = new Map<string, Promise<RefreshOutcome>>();

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const t = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      reject(signal!.reason);
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/** Rejects with the caller's own abort reason without touching the shared promise. */
function raceAbort<T>(p: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return p;
  return new Promise<T>((resolve, reject) => {
    if (signal.aborted) return reject(signal.reason);
    const onAbort = () => reject(signal.reason);
    signal.addEventListener('abort', onAbort, { once: true });
    p.then(resolve, reject).finally(() => signal.removeEventListener('abort', onAbort));
  });
}

/**
 * The leader writes its `SignalFetch` row only after its upserts commit, so a
 * newer `lastAttemptAt` means the new signals are readable.
 */
async function waitForLeader(source: string, before: FetchHistory): Promise<RefreshOutcome> {
  const deadline = nowMs() + config.SIGNAL_REFRESH_WAIT_MS;
  while (nowMs() < deadline) {
    await sleep(250);
    const h = await getSignalStore().fetchHistory(source);
    if (h.lastAttemptAt && (!before.lastAttemptAt || h.lastAttemptAt > before.lastAttemptAt)) {
      return { source, fetched: false, reason: 'waited' };
    }
  }
  return { source, fetched: false, reason: 'wait_timeout' };
}

async function runRefresh(
  source: string,
  fetcher: () => Promise<unknown>,
  force: boolean,
): Promise<RefreshOutcome> {
  const h = await getSignalStore().fetchHistory(source);
  if (!force) {
    const d = decideRefresh(h, nowMs(), refreshConfig());
    if (d.kind === 'fresh') return { source, fetched: false, reason: 'fresh' };
    if (d.kind === 'backoff') {
      logger.debug({ source, untilMs: d.untilMs }, 'Signal refresh backing off after failures');
      return { source, fetched: false, reason: 'backoff' };
    }
  }

  const key = `signals:refresh:${source}`;
  const token = randomUUID();
  let leased = false;
  try {
    const got = await getRedis().set(key, token, 'PX', config.SIGNAL_REFRESH_LEASE_MS, 'NX');
    if (got === null) return waitForLeader(source, h); // another process is fetching
    leased = true;
  } catch {
    logger.warn({ source }, 'Signal refresh lease unavailable (Redis); using in-process single-flight');
  }

  try {
    await fetcher();
    return { source, fetched: true };
  } finally {
    if (leased) await getRedis().eval(RELEASE_LOCK_SCRIPT, 1, key, token).catch(() => undefined);
  }
}

/**
 * Refreshes `source` when it is due. `fetcher` is the provider call; it is
 * passed in so this module does not depend on the ingestion service.
 */
export function refreshSource(
  source: string,
  fetcher: () => Promise<unknown>,
  opts: { signal?: AbortSignal; force?: boolean } = {},
): Promise<RefreshOutcome> {
  const existing = inflight.get(source);
  if (existing && !opts.force) return raceAbort(existing, opts.signal);
  const p = runRefresh(source, fetcher, opts.force === true).finally(() => {
    if (inflight.get(source) === p) inflight.delete(source);
  });
  inflight.set(source, p);
  return raceAbort(p, opts.signal);
}
