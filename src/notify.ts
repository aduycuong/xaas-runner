import { Client } from "@upstash/qstash";
import { connect, databaseUrl } from "./db";
import { hashCacheKey } from "./logic";

type NotifyEnv = { QSTASH_TOKEN?: string; QSTASH_URL?: string; INGRESS_URL?: string };

/**
 * Tells the ingress a run has ended, through QStash (signed, retried): it then starts the next run
 * waiting for the trigger's slot and fires `event` triggers. Best effort; the app's sweep catches
 * a queue this message did not move.
 */
/** One `run.node` report per run in each window of this length; it carries the state at the end of the window. */
export const RUN_NODE_WINDOW_MS = 5_000;

/**
 * The window a report made at `now` falls in, and how long QStash waits before delivering it (at the window's end).
 * Reports in the same window share one deduplication id, so QStash delivers one. Pure.
 */
export function runNodeSlot(now: number): { slot: number; delaySeconds: number } {
  const slot = Math.floor(now / RUN_NODE_WINDOW_MS) + 1;
  return { slot, delaySeconds: Math.max(1, Math.ceil((slot * RUN_NODE_WINDOW_MS - now) / 1000)) };
}

/**
 * Tells the ingress the run reached another node (or started waiting), for the `run.node` event of its status
 * callbacks: at most one message per run every 5 s; the ingress reads where the run is when it arrives. Best effort.
 */
export async function publishRunNode(env: NotifyEnv, runId: string, now = Date.now()): Promise<void> {
  if (!env.QSTASH_TOKEN || !env.INGRESS_URL) return;
  const { slot, delaySeconds } = runNodeSlot(now);
  try {
    await new Client({ token: env.QSTASH_TOKEN, baseUrl: env.QSTASH_URL || undefined }).publishJSON({
      url: `${env.INGRESS_URL.replace(/\/$/, "")}/internal/events/run-node`,
      body: { runId },
      retries: 2,
      delay: delaySeconds,
      deduplicationId: `run-node-${runId}-${slot}`,
    });
  } catch (error) {
    console.warn("[notify] could not report the node of a run", error instanceof Error ? error.message : error);
  }
}

export async function publishRunFinished(env: NotifyEnv, runId: string): Promise<void> {
  if (!env.QSTASH_TOKEN || !env.INGRESS_URL) return;
  try {
    await new Client({ token: env.QSTASH_TOKEN, baseUrl: env.QSTASH_URL || undefined }).publishJSON({
      url: `${env.INGRESS_URL.replace(/\/$/, "")}/internal/events/run-finished`,
      body: { runId },
      retries: 3,
    });
  } catch (error) {
    console.warn("[notify] could not announce the end of a run", error instanceof Error ? error.message : error);
  }
}

type WakeEnv = { HYPERDRIVE?: { connectionString: string }; DATABASE_URL?: string; RUN_ENGINE: Pick<Workflow, "get"> };

/** The event node runs waiting on a cache key wait for (`waitForEvent`); at most 100 letters, digits, `-` and `_`. */
export async function cacheEventId(of: { workspaceId: string; nodeKey: string; version: string; env: string; cacheKey: string }): Promise<string> {
  return `cache-${await hashCacheKey(`${of.workspaceId}|${of.nodeKey}|${of.version}|${of.env}|${of.cacheKey}`)}`;
}

/**
 * Wakes the node runs waiting on a cache key (`waitForEvent` on `eventId`): the node run that held the claim stored its
 * output. One event for each: an event wakes one wait, also when several items of a run wait for the same key. Best
 * effort: a waiting node run also looks again on its own (CACHE_WAIT_MAX_MS).
 */
export async function notifyCacheWaiters(env: WakeEnv, eventId: string): Promise<void> {
  const sql = connect(databaseUrl(env));
  try {
    const waiting = await sql`
      select r.id as run_id, r.workspace_id, r.env, n.key, nv.version, nr.cache_key
      from runs r join node_runs nr on nr.run_id = r.id join attempts a on a.node_run_id = nr.id
        join node_versions nv on nv.id = nr.node_version_id join nodes n on n.id = nv.node_id
      where r.status = 'running' and nr.status = 'running' and nr.cache_key is not null
        and a.attempt = 1 and a.waiting_since is not null and a.finished_at is null`;
    for (const row of waiting) {
      if ((await cacheEventId({ workspaceId: row.workspace_id, nodeKey: row.key, version: row.version, env: row.env, cacheKey: row.cache_key })) !== eventId) continue;
      // A run of a call (`/run/call`) has no instance: it asks again by itself.
      await env.RUN_ENGINE.get(String(row.run_id)).then((instance) => instance.sendEvent({ type: eventId, payload: {} })).catch(() => undefined);
    }
  } catch (error) {
    console.warn("[notify] could not wake the node runs waiting on a cache key", error instanceof Error ? error.message : error);
  } finally {
    await sql.end();
  }
}
