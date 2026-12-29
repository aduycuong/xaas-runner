import { serve } from "@upstash/workflow/hono";
import { Hono } from "hono";
import { sendRunEvent, startRun, stopRun, sweepRuns } from "./cf-engine";
import { callSignatureValid, callSteps, MAX_CALL_MS, raceDeadline } from "./call";
import { connect, databaseUrl } from "./db";
import { claimCall, failRun, loadRun, readCallResult } from "./engine";
import { RUNNER_NODES } from "./emit-event";
import { bindingName } from "./logic";
import { publishRunFinished } from "./notify";
import { orchestrate } from "./orchestrate";
import { createCallNode, runDeps, type Bindings, type NodeFetcher } from "./run-deps";
import { createRealtime, runEvents } from "./rtdb";
import { createTiming } from "./timing";

export { RunEngine } from "./cf-engine";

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

const RUN_ID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

/**
 * What the ingress asks of the engine of a run (`cf-engine.ts`), signed like `/run/call` but for another purpose:
 *   /engine/start { runId }          starts it; asked again it changes nothing
 *   /engine/event { runId, type }    wakes a step that waits for `type`
 *   /engine/stop  { runId }          no further step starts
 *   /engine/sweep {}                 ends live runs whose engine is gone
 * An instance runs near the Worker that made it: the ingress asks here because the runner is placed next to the database.
 */
app.post("/engine/:action", async (c) => {
  if (!c.env.CALLBACK_SIGNING_KEY) return c.json({ error: "engine_not_configured" }, 503);
  const raw = await c.req.text();
  if (!(await callSignatureValid(c.env.CALLBACK_SIGNING_KEY, c.req.header("x-xaas-timestamp"), c.req.header("x-xaas-signature"), raw, Date.now(), "run-engine"))) return c.json({ error: "invalid_signature" }, 401);
  const { runId, type } = JSON.parse(raw) as { runId?: string; type?: string };
  const action = c.req.param("action");
  if (action === "sweep") {
    const sql = connect(databaseUrl(c.env));
    const waitUntil = (promise: Promise<unknown>) => c.executionCtx.waitUntil(promise);
    try {
      return c.json({ ended: await sweepRuns(c.env, sql, waitUntil) });
    } finally {
      waitUntil(sql.end());
    }
  }
  if (typeof runId !== "string" || !RUN_ID.test(runId)) return c.json({ error: "runId_must_be_a_uuid" }, 400);
  if (action === "start") await startRun(c.env, runId);
  else if (action === "stop") await stopRun(c.env, runId);
  else if (action === "event" && typeof type === "string" && type.length > 0 && type.length <= 100) await sendRunEvent(c.env, runId, type);
  else return c.json({ error: "unknown_action" }, 404);
  return c.json({ ok: true });
});

/**
 * The engine before Cloudflare Workflows (milestone 71). No new run comes here; kept for a while so that rolling back the
 * ingress is enough to go back.
 *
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
