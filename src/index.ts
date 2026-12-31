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
