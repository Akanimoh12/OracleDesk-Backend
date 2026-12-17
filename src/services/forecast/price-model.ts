/**
 * Price-model forecaster (#458).
 *
 * Markets whose resolution spec is a Reflector price threshold settle
 * mechanically from one number: the feed price at close against the
 * threshold. This forecaster prices that as a digital option under a
 * driftless lognormal model on the feed's own grid:
 *
 *   P(S_T >= m) = Phi((ln(S/K) - s^2/2) / s),  s = sigma * sqrt(tau)
 *
 * with S the feed's last price, K the boundary less a half-tick continuity
 * correction, sigma an EWMA of per-slot log returns and tau the slots left
 * until close. Stale or missing feed data, or too few returns, yields no
 * forecast (null) with a logged reason code, never a guess.
 */
import { logger } from '../../lib/logger';
import { canonicalJson, sha256Hex } from '../../utils/hash.util';
import type { PriceDirectionName } from '../../lib/resolution-spec';
import type { ForecastInput, Forecaster, ModelForecast } from '../../types';
import type { OracleAsset, ReflectorReader } from '../price-resolution.service';

export const PRICE_MODEL_NAME = 'price-model';
/** Minimum log returns before sigma is trusted. */
export const VOL_MIN_SAMPLES = 20;
export const DEFAULT_LAMBDA = 0.94;
/** Grid slots read per forecast. */
export const HISTORY_SLOTS = 64;
/** Floor on the model's own uncertainty, in probability units (100 bps). */
export const UNCERTAINTY_FLOOR = 0.01;
const FETCH_CHUNK = 8;

const P_LO = 0.02;
const P_HI = 0.98;

export function normPdf(x: number): number {
  return Math.exp(-0.5 * x * x) / Math.sqrt(2 * Math.PI);
}

/** Standard normal CDF via a Chebyshev erfc fit (relative error < 1.2e-7). */
export function normCdf(x: number): number {
  const z = Math.abs(x) / Math.SQRT2;
  const t = 1 / (1 + 0.5 * z);
  const erfc =
    t *
    Math.exp(
      -z * z -
        1.26551223 +
        t * (1.00002368 + t * (0.37409196 + t * (0.09678418 + t * (-0.18628806 + t * (0.27886807 + t * (-1.13520398 + t * (1.48851587 + t * (-0.82215223 + t * 0.17087277))))))))),
    );
  return x >= 0 ? 1 - 0.5 * erfc : 0.5 * erfc;
}

/**
 * The boundary in feed units and which side is YES. The feed price is an
 * integer, so `AtOrBelow` is YES iff S < threshold + 1.
 */
export function boundaryFeedUnits(threshold: bigint, direction: PriceDirectionName): { m: bigint; yesIfAtLeast: boolean } {
  switch (direction) {
    case 'AtOrAbove':
      return { m: threshold, yesIfAtLeast: true };
    case 'Above':
      return { m: threshold + 1n, yesIfAtLeast: true };
    case 'AtOrBelow':
      return { m: threshold + 1n, yesIfAtLeast: false };
    case 'Below':
      return { m: threshold, yesIfAtLeast: false };
  }
}

/** P(S_T >= k) for a driftless lognormal with per-slot sigma over tau slots. */
export function probAtLeast(spot: number, k: number, sigma: number, tau: number): number {
  if (k <= 0) return 1;
  if (tau <= 0 || sigma <= 0) return spot >= k ? 1 : 0;
  const s = sigma * Math.sqrt(tau);
  return normCdf((Math.log(spot / k) - (s * s) / 2) / s);
}

export function logReturns(prices: number[]): number[] {
  const out: number[] = [];
  for (let i = 1; i < prices.length; i++) {
    if (prices[i] > 0 && prices[i - 1] > 0) out.push(Math.log(prices[i] / prices[i - 1]));
  }
  return out;
}

/** EWMA variance of returns (oldest first), seeded with the mean square of the first few. */
export function ewmaVariance(returns: number[], lambda = DEFAULT_LAMBDA): number {
  if (returns.length === 0) return 0;
  const seedN = Math.min(5, returns.length);
  let variance = returns.slice(0, seedN).reduce((a, r) => a + r * r, 0) / seedN;
  for (let i = seedN; i < returns.length; i++) variance = lambda * variance + (1 - lambda) * returns[i] * returns[i];
  return variance;
}

export function ewmaEffectiveSamples(samples: number, lambda = DEFAULT_LAMBDA): number {
  return Math.min(samples, (1 + lambda) / (1 - lambda));
}

/** Threshold in the feed's units; null when a scaled spec is finer than the feed. */
export function thresholdInFeedUnits(
  spec: NonNullable<ForecastInput['priceSpec']>,
  feedDecimals: number,
): bigint | null {
  const raw = BigInt(spec.threshold);
  if (spec.kind === 'price') return raw;
  const td = spec.thresholdDecimals ?? 0;
  if (feedDecimals < td) return null;
  return raw * 10n ** BigInt(feedDecimals - td);
}

export interface PriceModelOptions {
  historySlots?: number;
  lambda?: number;
}

export function priceModelForecaster(reader: ReflectorReader, opts: PriceModelOptions = {}): Forecaster {
  const slots = opts.historySlots ?? HISTORY_SLOTS;
  const lambda = opts.lambda ?? DEFAULT_LAMBDA;
  return {
    name: PRICE_MODEL_NAME,
    async forecast(input: ForecastInput): Promise<ModelForecast | null> {
      const spec = input.priceSpec;
      if (!spec) return null;
      const unavailable = (reason: string): null => {
        logger.info({ marketId: input.marketId, reason }, 'PRICE_MODEL_UNAVAILABLE');
        return null;
      };
      const asset = spec.asset as OracleAsset;
      try {
        const [decimals, step] = await Promise.all([reader.decimals(spec.reflector), reader.resolution(spec.reflector)]);
        if (!(step > 0)) return unavailable('BAD_RESOLUTION');
        const last = await reader.lastPrice(spec.reflector, asset);
        if (!last || last.price <= 0n) return unavailable('NO_FEED_PRICE');
        const ledger = await reader.latestLedger();
        if (ledger.closeTime - last.timestamp > BigInt(spec.maxStaleness)) return unavailable('STALE_FEED');

        const threshold = thresholdInFeedUnits(spec, decimals);
        if (threshold === null) return unavailable('UNSUPPORTED_THRESHOLD_SCALE');
        const { m, yesIfAtLeast } = boundaryFeedUnits(threshold, spec.direction);

        // Walk the grid back from the latest slot; a return needs two adjacent slots.
        const stepBig = BigInt(step);
        const latestGrid = (last.timestamp / stepBig) * stepBig;
        const slotTimes: bigint[] = [];
        for (let i = 0; i < slots; i++) {
          const ts = latestGrid - BigInt(i) * stepBig;
          if (ts <= 0n) break;
          slotTimes.push(ts);
        }
        const prices: Array<number | null> = [];
        for (let i = 0; i < slotTimes.length; i += FETCH_CHUNK) {
          const chunk = await Promise.all(
            slotTimes.slice(i, i + FETCH_CHUNK).map(async (ts) => {
              try {
                const rec = await reader.price(spec.reflector, asset, ts);
                return rec && rec.price > 0n && rec.timestamp >= ts - stepBig ? Number(rec.price) : null;
              } catch {
                return null;
              }
            }),
          );
          prices.push(...chunk);
        }
        const ordered = prices.reverse();
        const returns: number[] = [];
        for (let i = 1; i < ordered.length; i++) {
          const a = ordered[i - 1];
          const b = ordered[i];
          if (a !== null && b !== null) returns.push(Math.log(b / a));
        }
        if (returns.length < VOL_MIN_SAMPLES) return unavailable('TOO_FEW_RETURNS');

        const sigma = Math.sqrt(ewmaVariance(returns, lambda));
        const closeSecs = BigInt(Math.floor(input.closeTime.getTime() / 1000));
        const tau = Math.max(0, Number(closeSecs - ledger.closeTime)) / step;
        const spot = Number(last.price);
        // Half-tick continuity correction: the feed price is an integer.
        const k = Number(m) - 0.5;
        const atLeast = probAtLeast(spot, k, sigma, tau);
        const raw = yesIfAtLeast ? atLeast : 1 - atLeast;
        const p = Math.min(P_HI, Math.max(P_LO, raw));

        // Delta-method uncertainty from the sigma estimate (relative se ~ 1/sqrt(2 n_eff)).
        let sigmaP = UNCERTAINTY_FLOOR;
        if (tau > 0 && sigma > 0) {
          const s = sigma * Math.sqrt(tau);
          const a = Math.log(spot / k);
          const d = (a - (s * s) / 2) / s;
          const dPdSigma = Math.abs(normPdf(d) * (-a / (s * s) - 0.5) * Math.sqrt(tau));
          sigmaP = Math.max(UNCERTAINTY_FLOOR, dPdSigma * sigma / Math.sqrt(2 * ewmaEffectiveSamples(returns.length, lambda)));
        }

        const detail = {
          spot: last.price.toString(),
          decimals,
          sigmaPerSlot: sigma,
          tauSlots: tau,
          boundary: m.toString(),
          yesIfAtLeast,
          samples: returns.length,
          ledger: ledger.sequence,
          asOf: ledger.closeTime.toString(),
          resolutionSecs: step,
          lambda,
        };
        return {
          model: PRICE_MODEL_NAME,
          p,
          sigma: sigmaP,
          rationale: `Reflector spot vs ${spec.direction} boundary under EWMA volatility (${returns.length} returns, ${tau.toFixed(1)} slots to close)`,
          inputsDigest: sha256Hex(canonicalJson(detail)),
          detail,
        };
      } catch (err) {
        logger.warn({ marketId: input.marketId, err: (err as Error)?.message }, 'PRICE_MODEL_FAILED');
        return null;
      }
    },
  };
}
