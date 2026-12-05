// The price list of credits (`credit_rates`, milestone 32): finds the rate of a use and prices it in micro-USD.
// Self-contained (only `./db`): the same file is in runner and resource-broker; change both together. The rules match
// `findCreditRate` and `computeMicroUsd` of the app (`lib/credits/utils/`).

import type { Sql } from "./db";

export const MICRO_USD_PER_USD = 1_000_000;
const ANY = "*";
/** How long an isolate keeps the price list before reading it again. */
export const RATES_TTL_MS = 5 * 60_000;

export type CreditRate = { meter: string; provider: string; model: string; category: string; microUsdPerUnit: number; effectiveFrom: number };

/**
 * The rate of one use: `provider` + `model` first, then `provider` + `*`, then `*` + `*`; among rows of a match the
 * latest already in effect.
 */
export function findCreditRate(rates: readonly CreditRate[], use: { meter: string; provider?: string; model?: string }, at = Date.now()): CreditRate | null {
  const provider = use.provider || ANY;
  const model = use.model || ANY;
  for (const [p, m] of [
    [provider, model],
    [provider, ANY],
    [ANY, ANY],
  ]) {
    let best: CreditRate | null = null;
    for (const rate of rates) {
      if (rate.meter !== use.meter || rate.provider !== p || rate.model !== m || rate.effectiveFrom > at) continue;
      if (!best || rate.effectiveFrom > best.effectiveFrom) best = rate;
    }
    if (best) return best;
  }
  return null;
}

/** Whole micro-USD of `quantity` units, rounded up; float noise below one part in a billion is not rounded up. Same as the app. */
export function computeMicroUsd(quantity: number, microUsdPerUnit: number): number {
  if (!(quantity > 0) || !(microUsdPerUnit > 0)) return 0;
  const exact = quantity * microUsdPerUnit;
  // Within float noise of a whole number: that number (0.05 × 33 800 000 000 is 1 689 999 999.9999998, not one less).
  const whole = Math.round(exact);
  if (Math.abs(exact - whole) <= 1e-9 * Math.max(1, exact)) return whole;
  return Math.ceil(exact);
}

let cached: { at: number; rates: CreditRate[] } | null = null;

/** The price list, kept in the isolate for `RATES_TTL_MS`. */
export async function loadRates(sql: Sql, now = Date.now()): Promise<CreditRate[]> {
  if (cached && now - cached.at < RATES_TTL_MS) return cached.rates;
  const rows = await sql`select meter, provider, model, category, cost_usd_per_unit * markup * 1000000 as micro_usd_per_unit, effective_from from credit_rates`;
  const rates = rows.map((row) => ({
    meter: row.meter as string,
    provider: row.provider as string,
    model: row.model as string,
    category: row.category as string,
    microUsdPerUnit: Number(row.micro_usd_per_unit),
    effectiveFrom: new Date(row.effective_from).getTime(),
  }));
  cached = { at: now, rates };
  return rates;
}
