// What a run does in its steps, whatever runs them: how a node is called, what each step does with the database and the
// realtime updates. Used by the Workflow (`cf-engine.ts`) and by `/run/call` (index.ts).

import { Redis } from "@upstash/redis/cloudflare";
import type { Sql } from "./db";
import {
  completeAsyncAttempt,
  checkRound,
  endForEach,
  endLoop,
  executeAction,
  startForEach,
  startLoop,
  finishWithSkips,
  pollAsyncAttempt,
  runBuiltIns,
  startAsyncAttempt,
  isCacheWait,
  type ActionEnv,
  type AsyncEnv,
  type AsyncStep,
  type CallNode,
  type RunPlan,
} from "./engine";
import { emitEvent } from "./emit-event";
import { bindingName } from "./logic";
import { notifyCacheWaiters, publishRunFinished, publishRunNode } from "./notify";
import type { Deps } from "./orchestrate";
import { RUN_WORKFLOW_KEY, RUN_WORKFLOW_SCRIPT, runWorkflowNode } from "./run-workflow";
import { runEvents, type Realtime, type RtdbEnv } from "./rtdb";

/** Secrets and vars. The service bindings to node Workers are read by name in `createCallNode`. */
export type Bindings = RtdbEnv & {
  /** QStash carries what the runner tells the ingress (notify.ts); the URL only when it is not the default endpoint. */
  QSTASH_TOKEN?: string;
  QSTASH_URL?: string;
  /** Public URL of the ingress Worker; the runner tells it when a run ends. Optional. */
  INGRESS_URL?: string;
  /** Direct database URL; not needed when the HYPERDRIVE binding is set. */
  DATABASE_URL?: string;
  /** Optional Hyperdrive in front of the database: warm connections near the Worker. */
  HYPERDRIVE?: Hyperdrive;
  /** Bearer token of `GET /nodes/:script/health`. The route answers 503 while it is not set. */
  RUNNER_ADMIN_TOKEN?: string;
  /** Signs the callback URLs of async nodes; the same value as the ingress (which checks them). */
  CALLBACK_SIGNING_KEY?: string;
  /** Signs the run tokens nodes show to xaas-resource-broker (resource-token.ts): the same value as the broker's. */
  RESOURCE_TOKEN_SECRET?: string;
  /** Upstash Redis of the credit balance (milestone 32). Without them usage is still written; the reconcile sweep settles the balance. */
  UPSTASH_REDIS_REST_URL?: string;
  UPSTASH_REDIS_REST_TOKEN?: string;
  /** The Workflow that runs the runs (`RunEngine` in cf-engine.ts); an instance has the id of its run. */
  RUN_ENGINE: Workflow<{ runId: string }>;
};

/** One Redis client per isolate (REST: nothing to keep open). */
let redis: Redis | null | undefined;
function creditRedis(env: Bindings): Redis | null {
  if (redis === undefined) redis = env.UPSTASH_REDIS_REST_URL && env.UPSTASH_REDIS_REST_TOKEN ? new Redis({ url: env.UPSTASH_REDIS_REST_URL, token: env.UPSTASH_REDIS_REST_TOKEN }) : null;
  return redis;
}

/** What every action node needs; a run that reaches one without it fails with a clear message. */
function actionEnv(env: Bindings, waitUntil: (promise: Promise<unknown>) => void): ActionEnv {
  if (!env.RESOURCE_TOKEN_SECRET) throw new Error("Action nodes need RESOURCE_TOKEN_SECRET on the runner.");
  return { resourceTokenSecret: env.RESOURCE_TOKEN_SECRET, notifyCache: (eventId) => waitUntil(notifyCacheWaiters(env, eventId)), redis: creditRedis(env) };
}

/** What async nodes need on top. */
function asyncEnv(env: Bindings, waitUntil: (promise: Promise<unknown>) => void): AsyncEnv {
  if (!env.INGRESS_URL || !env.CALLBACK_SIGNING_KEY) throw new Error("Async nodes need INGRESS_URL and CALLBACK_SIGNING_KEY on the runner.");
  return { ...actionEnv(env, waitUntil), ingressUrl: env.INGRESS_URL, callbackSigningKey: env.CALLBACK_SIGNING_KEY };
}

export type NodeFetcher = { fetch: (input: string, init?: RequestInit) => Promise<Response> };

/**
 * The one place that decides how a node Worker is reached. Moving to a dispatch namespace
 * (Workers for Platforms) only changes this function. A node of transport `runner` has no Worker:
 * the runner does its work here (`emit-event.ts`, `run-workflow.ts`).
 */
export function createCallNode(env: Record<string, unknown>, sql: Sql): CallNode {
  return async (call) => {
    if (call.transport === "runner") {
      if (call.scriptName === "runner-core-emit-event-v1-0-0" && (call.path ?? "/") === "/") return emitEvent(env as Bindings, call);
      if (call.scriptName === RUN_WORKFLOW_SCRIPT) return runWorkflowNode(env as Bindings, sql, call);
      return { kind: "unavailable", message: `The runner does not know node "${call.scriptName}".` };
    }
    const binding = call.transport === "service_binding" ? env[bindingName(call.scriptName)] : undefined;
    if (!binding || typeof (binding as NodeFetcher).fetch !== "function") {
      return { kind: "unavailable", message: `The runner has no ${call.transport} for node Worker "${call.scriptName}".` };
    }

    let response: Response;
    try {
      // The host is ignored: a service binding always reaches the bound Worker.
      response = await (binding as NodeFetcher).fetch(`https://node.internal${call.path ?? "/"}`, {
        method: call.method ?? "POST",
        headers: call.headers,
        body: call.body,
        signal: AbortSignal.timeout(call.timeoutMs),
      });
    } catch (error) {
      const name = error instanceof Error ? error.name : "";
      if (name === "TimeoutError" || name === "AbortError") return { kind: "timeout" };
      return { kind: "network", message: error instanceof Error ? error.message : "The node could not be reached." };
    }
    return { kind: "response", status: response.status, body: await response.json().catch(() => null) };
  };
}

type RunParts = { sql: Sql; rt: Realtime; runId: string; plan: RunPlan; callNode: CallNode; waitUntil: (promise: Promise<unknown>) => void };

/** What a run does in its steps, the same on Upstash XX (`/run/call`); `steps` is how a step is run. */
export function runDeps(env: Bindings, { sql, rt, runId, plan, callNode, waitUntil }: RunParts, steps: Pick<Deps, "step" | "sleep" | "waitForEvent">): { deps: Deps; endRun: (status: "succeeded" | "failed") => void } {
  const events = plan.ok ? runEvents(rt, { runId, ...plan.info }) : null;
  const endRun = (status: "succeeded" | "failed") => {
    events?.runEnded(status);
    // A test run starts nothing else: no queue to advance, no event trigger to fire. Only the real runs its Run workflow
    // nodes may still wait for must hear that it ended.
    const callsWorkflows = plan.ok && plan.graph.nodes.some((node) => node.type === "action" && node.data.nodeKey === RUN_WORKFLOW_KEY);
    if (!plan.ok || !plan.info.test || callsWorkflows) waitUntil(publishRunFinished(env, runId));
  };
  // A node starts (or an async node starts waiting): the status callbacks that follow nodes hear of it, at most every 5 s.
  const nodeStarted = () => {
    if (plan.ok && plan.info.reportsNodes) waitUntil(publishRunNode(env, runId));
  };
  const skipped = (ids: string[]) => ids.forEach((id) => events?.nodeEnded(id, "skipped"));
  const ended = (ends: { id: string; status: string }[]) => ends.forEach((end) => events?.nodeEnded(end.id, end.status));
  /** Realtime updates once an async node's step ended it. Inside a For each loop only the end of the run: `each-end` sets the node's status. */
  const asyncEnded = (step: AsyncStep, inLoop = false): AsyncStep => {
    if (step.kind !== "ended") return step;
    if (!inLoop) ended(step.result.ends);
    if (step.result.failed) endRun("failed");
    else if (step.result.finished && !step.result.ends.some((end) => end.status === "cancelled")) endRun("succeeded");
    return step;
  };

  const deps: Deps = {
    step: steps.step,
    sleep: steps.sleep,
    waitForEvent: steps.waitForEvent,
    executeAction: async (nodeId, options) => {
      events?.nodeRunning(nodeId);
      nodeStarted();
      if (!options.at) skipped(options.skips);
      const result = await executeAction(sql, actionEnv(env, waitUntil), runId, nodeId, callNode, options);
      // Attempt 1 waits for another node run with the same cache key: nothing ended yet.
      if (isCacheWait(result)) return result;
      if (!options.at) ended(result.ends);
      if (result.failed) endRun("failed");
      else if (result.finished && !result.ends.some((end) => end.status === "cancelled")) endRun("succeeded");
      return result;
    },
    runBuiltIns: async (wire, skips, at) => {
      // Inside a For each loop a node has one realtime status for all its items, set by `each-end`.
      if (!at) skipped(skips);
      const result = await runBuiltIns(sql, runId, wire, skips, at);
      if (!at) ended(result.ends);
      return result;
    },
    startForEach: async (nodeId, skips) => {
      events?.nodeRunning(nodeId);
      nodeStarted();
      skipped(skips);
      const started = await startForEach(sql, runId, nodeId, skips);
      if (started.kind === "ended") {
        ended(started.result.ends);
        if (started.result.failed) endRun("failed");
      }
      return started;
    },
    endForEach: async (nodeId) => {
      const result = await endForEach(sql, runId, nodeId);
      ended(result.ends);
      return result;
    },
    // A Loop and the nodes of its round have one realtime status for all rounds: running from `loop:`, set by `loop-end:`.
    startLoop: async (nodeId, skips) => {
      events?.nodeRunning(nodeId);
      nodeStarted();
      skipped(skips);
      const started = await startLoop(sql, runId, nodeId, skips);
      if (started.kind === "ended") ended(started.result.ends);
      return started;
    },
    checkRound: async (loopId, iteration) => {
      const check = await checkRound(sql, runId, loopId, iteration);
      if (check.failed) endRun("failed");
      return check;
    },
    endLoop: async (nodeId) => {
      const result = await endLoop(sql, runId, nodeId);
      ended(result.ends);
      return result;
    },
    finish: async (status, skips, error) => {
      skipped(skips);
      await finishWithSkips(sql, runId, status, skips, error);
      endRun(status);
    },
    startAsync: async (nodeId, attempt, asyncPlan, options) => {
      if (attempt === 1) {
        events?.nodeRunning(nodeId);
        nodeStarted();
        if (!options.at) skipped(options.skips);
      }
      return asyncEnded(await startAsyncAttempt(sql, asyncEnv(env, waitUntil), runId, nodeId, attempt, asyncPlan, callNode, options), Boolean(options.at));
    },
    completeAsync: async (nodeId, attempt, asyncPlan, timedOut, options) =>
      asyncEnded(await completeAsyncAttempt(sql, asyncEnv(env, waitUntil), runId, nodeId, attempt, asyncPlan, callNode, timedOut, options), Boolean(options.at)),
    pollAsync: async (nodeId, attempt, poll, errors, asyncPlan, options) =>
      asyncEnded(await pollAsyncAttempt(sql, asyncEnv(env, waitUntil), runId, nodeId, attempt, poll, errors, asyncPlan, callNode, options), Boolean(options.at)),
  };
  return { deps, endRun };
}
