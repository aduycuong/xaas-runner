// What nodes used, in credits (milestone 32.3): prices the `usage` a node reports with `credit_rates`, writes it to
// `usage_events` in the transaction that ends the attempt, and settles the credits in Redis (`credit-store.ts`).
// Postgres is the source of truth: when Redis cannot be reached the use is still written, and the reconcile sweep
// brings the balance in line.

import { computeMicroUsd, findCreditRate, loadRates, type CreditRate } from "./credit-rates";
import { createCreditStore, type CreditRedis } from "./credit-store";
import type { Query, Sql } from "./db";
import { type NodeUsage, uuidv7 } from "./logic";

/** A line of usage with its price: what goes into `usage_events`. */
export type PricedUsage = NodeUsage & { seq: number; category: string; microUsd: number; priced: boolean };

export { computeMicroUsd, findCreditRate, loadRates, type CreditRate } from "./credit-rates";

/**
 * Prices each line. The workspace's own secret costs 0 credits (the provider bills the workspace); the category still
 * comes from the rate, so the Usage tab can show it. A meter without a rate goes to `other` at 0 credits
 * (`priced: false`): the caller reports it.
 */
export function priceUsage(rates: readonly CreditRate[], lines: readonly NodeUsage[], at = Date.now()): PricedUsage[] {
  return lines.map((line, seq) => {
    const rate = findCreditRate(rates, line, at);
    const microUsd = rate && line.key_source === "builtin" ? computeMicroUsd(line.quantity, rate.microUsdPerUnit) : 0;
    return { ...line, seq, category: rate?.category ?? "other", microUsd, priced: rate !== null };
  });
}

/** Where the use happened. `test`: a run started from the editor. */
export type UsagePlace = { workspaceId: string; workflowId: string; runId: string; nodeRunId: string; attempt: number; test: boolean };

/**
 * One insert of every line, for the transaction that ends the attempt. `dedupe_key` = `<attemptId>:<seq>`: the same
 * answer written twice (a step that runs again) is kept once. The rows inserted are added to `node_runs.micro_usd`,
 * which outlives the pruning of `usage_events`: rows skipped by `on conflict` are not returned, so a step that runs
 * again adds nothing. The broker does the same (`credits.ts`).
 */
export function insertUsage(sql: Sql, place: UsagePlace, lines: readonly PricedUsage[]): Query {
  return sql`
    with inserted as (
    insert into usage_events (id, workspace_id, category, meter, provider, model, quantity, micro_usd, key_source, workflow_id, run_id, node_run_id, attempt_id, test, dedupe_key)
    select u.id, ${place.workspaceId}::uuid, u.category, u.meter, u.provider, u.model, u.quantity, u.micro_usd, u.key_source,
      ${place.workflowId}::uuid, ${place.runId}::uuid, ${place.nodeRunId}::uuid, a.id, ${place.test}::boolean, a.id::text || ':' || u.seq
    from attempts a
    cross join unnest(${lines.map(() => uuidv7())}::uuid[], ${lines.map((l) => l.category)}::text[], ${lines.map((l) => l.meter)}::text[],
      ${lines.map((l) => l.provider)}::text[], ${lines.map((l) => l.model)}::text[], ${lines.map((l) => l.quantity)}::float8[],
      ${lines.map((l) => l.microUsd)}::bigint[], ${lines.map((l) => l.key_source)}::text[], ${lines.map((l) => l.seq)}::int[])
      as u(id, category, meter, provider, model, quantity, micro_usd, key_source, seq)
    where a.node_run_id = ${place.nodeRunId}::uuid and a.attempt = ${place.attempt}::int
    on conflict (dedupe_key) do nothing
    returning micro_usd)
    update node_runs set micro_usd = micro_usd + (select sum(micro_usd) from inserted)
    where id = ${place.nodeRunId}::uuid and exists (select 1 from inserted)`;
}

/**
 * Credits added − credits used, from Postgres: the balance Redis starts from. Read as the app's `getCreditBalance`
 * does: the closed sums of `credit_balances` plus the `credit_entries` and `usage_events` rows after its `through_id`.
 */
async function ledgerBalance(sql: Sql, workspaceId: string): Promise<number> {
  const [row] = await sql`
    select coalesce(b.added_micro_usd, 0) - coalesce(b.used_micro_usd, 0)
      + coalesce((select sum(c.micro_usd) from credit_entries c
          where c.workspace_id = w.id and c.id >= coalesce(b.through_id, '00000000-0000-0000-0000-000000000000'::uuid)), 0)
      - coalesce((select sum(u.micro_usd) from usage_events u
          where u.workspace_id = w.id and u.id >= coalesce(b.through_id, '00000000-0000-0000-0000-000000000000'::uuid)), 0) as balance
    from (select ${workspaceId}::uuid as id) w
    left join credit_balances b on b.workspace_id = w.id`;
  return Number(row?.balance ?? 0);
}

/** What one answer takes from the Redis balance: a hold settled at its lines' cost, or a charge without a hold. */
export type CreditSettlement = { kind: "commit"; holdId: string; microUsd: number } | { kind: "charge"; key: string; microUsd: number };

/**
 * The settlements of an answer's built-in-key lines. Lines of one hold (`llm.tokens_in` and `llm.tokens_out` of a
 * call) are summed into one commit: a hold settles once, a second commit would find it gone. A hold whose lines cost
 * 0 is still committed, which gives its credits back. A line without a hold is a forced charge of its own.
 */
export function creditSettlements(place: Pick<UsagePlace, "nodeRunId" | "attempt">, lines: readonly PricedUsage[]): CreditSettlement[] {
  const holds = new Map<string, number>();
  const charges: CreditSettlement[] = [];
  for (const line of lines) {
    if (line.key_source !== "builtin") continue;
    if (line.hold_id) holds.set(line.hold_id, (holds.get(line.hold_id) ?? 0) + line.microUsd);
    else if (line.microUsd > 0) charges.push({ kind: "charge", key: `${place.nodeRunId}:${place.attempt}:${line.seq}`, microUsd: line.microUsd });
  }
  return [...[...holds].map(([holdId, microUsd]) => ({ kind: "commit" as const, holdId, microUsd })), ...charges];
}

/**
 * Takes the credits of what was just written from the Redis balance (`creditSettlements`): a hold is settled at the
 * actual cost, a line without one is charged at once (forced: the call already happened). Never throws: what fails
 * here is only logged, the reconcile sweep fixes the balance from `usage_events`.
 */
export async function settleCredits(sql: Sql, redis: CreditRedis | null, place: UsagePlace, lines: readonly PricedUsage[]): Promise<void> {
  for (const line of lines) if (!line.priced) console.error(`[usage] no credit rate for meter "${line.meter}" (${line.provider || "*"} / ${line.model || "*"}): recorded at 0 credits`);
  const settlements = creditSettlements(place, lines);
  if (!settlements.length) return;
  if (!redis) {
    console.error("[usage] UPSTASH_REDIS_REST_URL / TOKEN are not set: the balance is settled by the reconcile sweep");
    return;
  }
  const store = createCreditStore(redis, { loadBalance: (workspaceId) => ledgerBalance(sql, workspaceId) });
  for (const settlement of settlements) {
    let result =
      settlement.kind === "commit"
        ? await store.commit(place.workspaceId, settlement.holdId, settlement.microUsd)
        : await store.charge(place.workspaceId, settlement.key, settlement.microUsd, { force: true });
    // The hold expired (a call longer than its 30 minutes) and its credits went back: charge the use at once, once
    // (`hold:<id>` is a duplicate when the hold was committed before, by a step that runs again).
    if (settlement.kind === "commit" && result.status === "no_hold" && settlement.microUsd > 0) {
      result = await store.charge(place.workspaceId, `hold:${settlement.holdId}`, settlement.microUsd, { force: true });
    }
    if (result.status === "unavailable") console.error("[usage] Redis did not answer: the balance is settled by the reconcile sweep", result.error);
  }
}

// ---------------------------------------------------------------------------
// Node run fee (milestone 32.4)
// ---------------------------------------------------------------------------

/** The meter of the fee every action node run pays when the node is called (not on a cache hit, never in an editor test). */
export const NODE_RUN_METER = "node_run";

/** The fee of one node run in micro-USD and its category; 0 (and logged) when `credit_rates` has no `node_run` row. */
export function nodeRunFee(rates: readonly CreditRate[], at = Date.now()): { microUsd: number; category: string } {
  const rate = findCreditRate(rates, { meter: NODE_RUN_METER }, at);
  if (!rate) {
    console.error(`[usage] no credit rate for meter "${NODE_RUN_METER}": node runs are free until one is added`);
    return { microUsd: 0, category: NODE_RUN_METER };
  }
  return { microUsd: computeMicroUsd(1, rate.microUsdPerUnit), category: rate.category };
}

/**
 * Takes the node run fee from the Redis balance before the node is called: once per node run (`node_run:<id>`, so
 * retries and steps that run again do not pay twice). `exhausted`: the balance is below the fee, do not call the node.
 * Redis out of reach or not set up lets the node run: the fee is still written with the attempt, the sweep settles it.
 */
export async function chargeNodeRunFee(sql: Sql, redis: CreditRedis | null, place: Pick<UsagePlace, "workspaceId" | "nodeRunId" | "test">): Promise<"free" | "charged" | "exhausted"> {
  if (place.test) return "free";
  const fee = nodeRunFee(await loadRates(sql));
  if (!redis || fee.microUsd === 0) return "charged";
  const store = createCreditStore(redis, { loadBalance: (workspaceId) => ledgerBalance(sql, workspaceId) });
  const result = await store.charge(place.workspaceId, `node_run:${place.nodeRunId}`, fee.microUsd);
  if (result.status === "insufficient") return "exhausted";
  if (result.status === "unavailable") console.error("[usage] Redis did not answer: the node runs, the sweep settles the balance", result.error);
  return "charged";
}

/** The fee's row of `usage_events` (`dedupe_key` = `node_run:<nodeRunId>`), written with the attempt that called the node; added to `node_runs.micro_usd` once, as in `insertUsage`. */
export function insertNodeRunFee(sql: Sql, place: UsagePlace, fee: { microUsd: number; category: string }): Query {
  return sql`
    with inserted as (
    insert into usage_events (id, workspace_id, category, meter, provider, model, quantity, micro_usd, key_source, workflow_id, run_id, node_run_id, test, dedupe_key)
    values (${uuidv7()}::uuid, ${place.workspaceId}::uuid, ${fee.category}, ${NODE_RUN_METER}, '', '', 1, ${fee.microUsd}::bigint, null,
      ${place.workflowId}::uuid, ${place.runId}::uuid, ${place.nodeRunId}::uuid, false, ${`node_run:${place.nodeRunId}`})
    on conflict (dedupe_key) do nothing
    returning micro_usd)
    update node_runs set micro_usd = micro_usd + (select sum(micro_usd) from inserted)
    where id = ${place.nodeRunId}::uuid and exists (select 1 from inserted)`;
}
