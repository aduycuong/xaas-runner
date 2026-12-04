// What nodes used, in credits (milestone 32.3): prices the `usage` a node reports with `credit_rates`, writes it to
// `usage_events` in the transaction that ends the attempt, and settles the credits in Redis (`credit-store.ts`).
// Postgres is the source of truth: when Redis cannot be reached the use is still written, and the reconcile sweep
// brings the balance in line.

import { computeMicroCredits, findCreditRate, type CreditRate } from "./credit-rates";
import { createCreditStore, type CreditRedis } from "./credit-store";
import type { Query, Sql } from "./db";
import { type NodeUsage, uuidv7 } from "./logic";

/** A line of usage with its price: what goes into `usage_events`. */
export type PricedUsage = NodeUsage & { seq: number; category: string; microCredits: number; priced: boolean };

export { computeMicroCredits, findCreditRate, loadRates, type CreditRate } from "./credit-rates";

/**
 * Prices each line. The workspace's own secret costs 0 credits (the provider bills the workspace); the category still
 * comes from the rate, so the Usage tab can show it. A meter without a rate goes to `other` at 0 credits
 * (`priced: false`): the caller reports it.
 */
export function priceUsage(rates: readonly CreditRate[], lines: readonly NodeUsage[], at = Date.now()): PricedUsage[] {
  return lines.map((line, seq) => {
    const rate = findCreditRate(rates, line, at);
    const microCredits = rate && line.key_source === "builtin" ? computeMicroCredits(line.quantity, rate.microCreditsPerUnit) : 0;
    return { ...line, seq, category: rate?.category ?? "other", microCredits, priced: rate !== null };
  });
}

/** Where the use happened. `test`: a run started from the editor. */
export type UsagePlace = { workspaceId: string; workflowId: string; runId: string; nodeRunId: string; attempt: number; test: boolean };

/**
 * One insert of every line, for the transaction that ends the attempt. `dedupe_key` = `<attemptId>:<seq>`: the same
 * answer written twice (a step that runs again) is kept once.
 */
export function insertUsage(sql: Sql, place: UsagePlace, lines: readonly PricedUsage[]): Query {
  return sql`
    insert into usage_events (id, workspace_id, category, meter, provider, model, quantity, micro_credits, key_source, workflow_id, run_id, node_run_id, attempt_id, test, dedupe_key)
    select u.id, ${place.workspaceId}::uuid, u.category, u.meter, u.provider, u.model, u.quantity, u.micro_credits, u.key_source,
      ${place.workflowId}::uuid, ${place.runId}::uuid, ${place.nodeRunId}::uuid, a.id, ${place.test}::boolean, a.id::text || ':' || u.seq
    from attempts a
    cross join unnest(${lines.map(() => uuidv7())}::uuid[], ${lines.map((l) => l.category)}::text[], ${lines.map((l) => l.meter)}::text[],
      ${lines.map((l) => l.provider)}::text[], ${lines.map((l) => l.model)}::text[], ${lines.map((l) => l.quantity)}::float8[],
      ${lines.map((l) => l.microCredits)}::bigint[], ${lines.map((l) => l.key_source)}::text[], ${lines.map((l) => l.seq)}::int[])
      as u(id, category, meter, provider, model, quantity, micro_credits, key_source, seq)
    where a.node_run_id = ${place.nodeRunId}::uuid and a.attempt = ${place.attempt}::int
    on conflict (dedupe_key) do nothing`;
}

/** Credits added − credits used, from Postgres: the balance Redis starts from. */
async function ledgerBalance(sql: Sql, workspaceId: string): Promise<number> {
  const [row] = await sql`
    select coalesce((select sum(micro_credits) from credit_entries where workspace_id = ${workspaceId}::uuid), 0)
         - coalesce((select sum(micro_credits) from usage_events where workspace_id = ${workspaceId}::uuid), 0) as balance`;
  return Number(row?.balance ?? 0);
}

/**
 * Takes the credits of what was just written from the Redis balance: a line with a hold settles it at the actual cost,
 * a line without one is charged at once (forced: the call already happened). Never throws: what fails here is only
 * logged, the reconcile sweep fixes the balance from `usage_events`.
 */
export async function settleCredits(sql: Sql, redis: CreditRedis | null, place: UsagePlace, lines: readonly PricedUsage[]): Promise<void> {
  for (const line of lines) if (!line.priced) console.error(`[usage] no credit rate for meter "${line.meter}" (${line.provider || "*"} / ${line.model || "*"}): recorded at 0 credits`);
  const billed = lines.filter((line) => line.key_source === "builtin" && (line.microCredits > 0 || line.hold_id));
  if (!billed.length) return;
  if (!redis) {
    console.error("[usage] UPSTASH_REDIS_REST_URL / TOKEN are not set: the balance is settled by the reconcile sweep");
    return;
  }
  const store = createCreditStore(redis, { loadBalance: (workspaceId) => ledgerBalance(sql, workspaceId) });
  for (const line of billed) {
    const result = line.hold_id
      ? await store.commit(place.workspaceId, line.hold_id, line.microCredits)
      : await store.charge(place.workspaceId, `${place.nodeRunId}:${place.attempt}:${line.seq}`, line.microCredits, { force: true });
    if (result.status === "unavailable") console.error("[usage] Redis did not answer: the balance is settled by the reconcile sweep", result.error);
  }
}
