import { serve, type WorkflowBindings } from "@upstash/workflow/hono";
import { Hono } from "hono";
import { Redis } from "@upstash/redis/cloudflare";
import { callSignatureValid, callSteps, MAX_CALL_MS, raceDeadline } from "./call";
import { connect, databaseUrl, type Sql } from "./db";
import {
  claimCall,
  completeAsyncAttempt,
  checkRound,
  endForEach,
  endLoop,
  executeAction,
  startForEach,
  startLoop,
  failRun,
  finishWithSkips,
  loadRun,
  pollAsyncAttempt,
  readCallResult,
  runBuiltIns,
  startAsyncAttempt,
  isCacheWait,
  type ActionEnv,
  type AsyncEnv,
  type AsyncStep,
  type CallNode,
  type RunPlan,
} from "./engine";
import { emitEvent, RUNNER_NODES } from "./emit-event";
import { bindingName } from "./logic";
import { notifyCacheWaiters, publishRunFinished, publishRunNode } from "./notify";
import { orchestrate, type Deps } from "./orchestrate";
import { RUN_WORKFLOW_KEY, RUN_WORKFLOW_SCRIPT, runWorkflowNode } from "./run-workflow";
import { createRealtime, runEvents, type Realtime, type RtdbEnv } from "./rtdb";
import { createTiming } from "./timing";

/** Secrets and vars. The service bindings to node Workers are read by name in `createCallNode`. */
type Bindings = WorkflowBindings & RtdbEnv & {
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

type NodeFetcher = { fetch: (input: string, init?: RequestInit) => Promise<Response> };

/**
 * The one place that decides how a node Worker is reached. Moving to a dispatch namespace
 * (Workers for Platforms) only changes this function. A node of transport `runner` has no Worker:
 * the runner does its work here (`emit-event.ts`, `run-workflow.ts`).
 */
function createCallNode(env: Record<string, unknown>, sql: Sql): CallNode {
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

/** What a run does in its steps, the same on Upstash (`/run/v4`) and in a call (`/run/call`); `steps` is how a step is run. */
function runDeps(env: Bindings, { sql, rt, runId, plan, callNode, waitUntil }: RunParts, steps: Pick<Deps, "step" | "sleep" | "waitForEvent">): { deps: Deps; endRun: (status: "succeeded" | "failed") => void } {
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
    checkRound: (loopId, iteration) => checkRound(sql, runId, loopId, iteration),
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

const app = new Hono<{ Bindings: Bindings; Variables: object }>();

app.get("/health", (c) => c.json({ ok: true }));

/**
 * Health of a node Worker, asked through its binding: a node has no URL of its own. Used by the
 * deploy script to confirm that a node is deployed and bound. Needs the admin bearer token.
 */
app.get("/nodes/:script/health", async (c) => {
  const token = c.env.RUNNER_ADMIN_TOKEN;
  if (!token) return c.json({ error: "admin_token_not_configured" }, 503);
  if (c.req.header("authorization") !== `Bearer ${token}`) return c.json({ error: "unauthorized" }, 401);

  const script = c.req.param("script");
  // A node the runner does itself is healthy when the runner is.
  if (RUNNER_NODES.has(script)) return c.json({ script, status: 200, health: { ok: true, runner: true } });
  const binding = (c.env as unknown as Record<string, unknown>)[bindingName(script)] as NodeFetcher | undefined;
  if (!binding || typeof binding.fetch !== "function") return c.json({ error: "node_not_bound", script }, 404);

  try {
    const response = await binding.fetch("https://node.internal/health", { signal: AbortSignal.timeout(10_000) });
    const body: unknown = await response.json().catch(() => null);
    return c.json({ script, status: response.status, health: body }, response.ok ? 200 : 502);
  } catch (error) {
    return c.json({ script, error: error instanceof Error ? error.message : "The node could not be reached." }, 502);
  }
});

/**
 * Runs one workflow run. Upstash calls this route once per step and the function below runs
 * again from the top each time (see `orchestrate`).
 *
 * Step names and their order are a contract with runs in flight. A change to either needs a
 * new route (`/run/v5`), with this one kept until its runs have ended.
 *
 * v4 runs the workflow graph: `load`, then waves of node steps (parallel inside a wave), `flow:<n>`
 * for if / switch / merge that need a step of their own, and `finish` when no node step ended the run.
 * A sync node is one step `node:<id>`. An async node runs attempts: `node:<id>:<n>`, then `wait:<id>:<n>`
 * + `done:<id>:<n>` (callback) or `poll:<id>:<n>:<k>` + `check:<id>:<n>:<k>` (polling), and
 * `backoff:<id>:<n>` before a retry. (v3 was the same without async nodes.)
 *
 * A cached node whose attempt 1 finds its key claimed by another node run waits for it: `cachewait:<id>:<k>` and
 * `cache:<id>:<k>` (async: `cachewait:<id>:1:<k>`, `cache:<id>:1:<k>`) until the node ends. These steps follow only a
 * step result that did not exist before (`cacheWait`), so runs in flight replay the same steps and this route stays v4.
 *
 * A For each (milestone 23) adds `each:<id>`, the steps of its items with the item in the name (`node:<id>#<i>`,
 * `node:<id>#<i>:<n>`, `wait:<id>#<i>:<n>`, `flow:<forEach>#<i>:<n>`, …) and `each-end:<id>`. A graph without For
 * each runs exactly the steps it ran before, so this route stays v4.
 */
app.post("/run/v4", async (c, next) => {
  // The Upstash SDK answers an unsigned call with a 500 and a stack trace; refuse it plainly first.
  if (!c.req.header("upstash-signature")) return c.json({ error: "missing_signature" }, 401);
  await next();
});

app.post("/run/v4", async (c) => {
  const timing = createTiming();
  const sql = timing.sql(connect(databaseUrl(c.env)));
  const callNode = timing.callNode(createCallNode(c.env as unknown as Record<string, unknown>, sql));
  // Realtime writes happen in the background; they never slow a step or fail it.
  const rt = createRealtime(c.env, (promise) => c.executionCtx.waitUntil(promise));
  const waitUntil = (promise: Promise<unknown>) => c.executionCtx.waitUntil(promise);

  const handler = serve<{ runId: string }, Bindings>(
    async (context) => {
      timing.functionStarted();
      const { runId } = context.requestPayload;
      const plan = await context.run("load", () => timing.step("load", async () => {
        const loaded = await loadRun(sql, runId);
        if (loaded.ok) runEvents(rt, { runId, ...loaded.info }).started();
        return loaded;
      }));
      const { deps } = runDeps(c.env, { sql, rt, runId, plan, callNode, waitUntil }, {
        step: (name, fn, settings) => context.run(name, () => timing.step(name, fn), settings),
        sleep: (name, ms) => context.sleep(name, Math.max(1, Math.ceil(ms / 1000))),
        waitForEvent: async (name, eventId, timeoutMs) => {
          const event = await context.waitForEvent(name, eventId, { timeout: Math.max(1, Math.ceil(timeoutMs / 1000)) });
          return { timeout: event.timeout };
        },
      });
      await orchestrate(plan, deps);
    },
    {
      // Reached only when Upstash runs out of retries, i.e. for failures around the nodes.
      failureFunction: async ({ context, failStatus, failResponse }) => {
        const message = `${failStatus}: ${failResponse}`.slice(0, 500);
        await failRun(sql, context.requestPayload.runId, { code: "ENGINE_FAILURE", message });
        await publishRunFinished(c.env, context.requestPayload.runId);
      },
    },
  );

  let status: number | null = null;
  try {
    const response = await handler(c);
    status = response.status;
    return response;
  } finally {
    const cf = c.req.raw.cf as { colo?: string } | undefined;
    timing.done({ status, colo: cf?.colo ?? null, messageId: c.req.header("upstash-message-id") ?? null, retried: c.req.header("upstash-retried") ?? null });
    // A Worker cannot reuse a socket across requests: close this step's connections once it is answered.
    c.executionCtx.waitUntil(sql.end());
  }
});

/**
 * Runs one run inside this request and answers with its result (milestone 29 of the app). Only the ingress calls it, through
 * its service binding, with a signature; a run is taken once. The answer comes at the deadline at the latest; a node still
 * running then may finish in the background, but nothing follows it.
 */
app.post("/run/call", async (c) => {
  if (!c.env.CALLBACK_SIGNING_KEY) return c.json({ error: "call_not_configured" }, 503);
  const raw = await c.req.text();
  if (!(await callSignatureValid(c.env.CALLBACK_SIGNING_KEY, c.req.header("x-xaas-timestamp"), c.req.header("x-xaas-signature"), raw))) return c.json({ error: "invalid_signature" }, 401);
  const { runId, budgetMs } = JSON.parse(raw) as { runId: string; budgetMs: number };
  const deadline = Date.now() + Math.min(MAX_CALL_MS, Math.max(0, Number(budgetMs) || 0));

  const timing = createTiming();
  const sql = timing.sql(connect(databaseUrl(c.env)));
  const waitUntil = (promise: Promise<unknown>) => c.executionCtx.waitUntil(promise);
  const steps = callSteps(deadline);
  try {
    if (!(await claimCall(sql, runId))) return c.json({ error: "run_not_startable" }, 409);
    timing.functionStarted();
    const rt = createRealtime(c.env, waitUntil);
    const callNode = timing.callNode(createCallNode(c.env as unknown as Record<string, unknown>, sql));
    const run: { end?: (status: "succeeded" | "failed") => void } = {};
    const work = (async () => {
      const plan = await steps.step("load", () => timing.step("load", () => loadRun(sql, runId)));
      if (plan.ok) runEvents(rt, { runId, ...plan.info }).started();
      const { deps, endRun } = runDeps(c.env, { sql, rt, runId, plan, callNode, waitUntil }, { ...steps, step: (name, fn) => steps.step(name, () => timing.step(name, fn)) });
      run.end = endRun;
      // The ingress refuses these before it makes a run; a version published meanwhile could still bring one.
      const waits = plan.ok && Object.values(plan.nodes).some((node) => node.async);
      await orchestrate(waits ? { ok: false, error: { code: "WORKFLOW_NOT_CALLABLE", message: "The workflow has a node that waits for an outside result." } } : plan, deps);
    })();
    const end = await raceDeadline(work, steps, deadline - Date.now());
    // Kept alive until a node still running has ended: its step writes to the database.
    waitUntil(work.catch(() => {}));
    const now = end.kind === "ended" ? null : await readCallResult(sql, runId);
    // It may have ended at the very moment the time was up.
    if (end.kind !== "ended" && (now?.status === "queued" || now?.status === "running")) {
      await failRun(sql, runId, end.kind === "timeout" ? { code: "CALL_TIMEOUT", message: "The run did not finish in the time of a call." } : { code: "ENGINE_FAILURE", message: end.message.slice(0, 500) });
      if (run.end) run.end("failed");
      else waitUntil(publishRunFinished(c.env, runId));
    }
    const result = await readCallResult(sql, runId);
    return result ? c.json(result) : c.json({ error: "run_not_found" }, 404);
  } finally {
    timing.done({ call: true });
    waitUntil(steps.settled().then(() => sql.end()));
  }
});

export default app;
