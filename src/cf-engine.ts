// Runs on Cloudflare Workflows. One instance runs one run and has its id, so a run cannot be started twice.
//   - `RunEngine`: the instance. It loads the run and lets `orchestrate` go through the graph; each step is a `step.do`.
//   - `startRun`, `sendRunEvent`, `stopRun`, `sweepRuns`: what the ingress asks for (`POST /engine/*`, index.ts).
//
// Step names and their order are a contract with runs in flight: an instance that waited goes through the function again
// from the top, and finds the results of its steps by name. After a long wait it does so with the newest
// code (seen after 25 hours), so a change to a name or the order must keep working for runs that wait.

import { WorkflowEntrypoint, type WorkflowEvent, type WorkflowStep } from "cloudflare:workers";
import { engineFailure, engineSteps, isAlreadyStarted, isEngineAbort, isOver, isUnknownInstance, type EngineStep } from "./cf-steps";
import { connect, databaseUrl, type Sql } from "./db";
import { failRun, loadRun, type RunPlan } from "./engine";
import { publishRunFinished } from "./notify";
import { orchestrate, type Deps } from "./orchestrate";
import { createCallNode, runDeps, type Bindings } from "./run-deps";
import { createRealtime, runEvents } from "./rtdb";
import { createTiming } from "./timing";

type WaitUntil = (promise: Promise<unknown>) => void;
/** The parts of `Deps` that do the work of a step; the others are the engine's own. */
type Work = Exclude<keyof Deps, "step" | "sleep" | "waitForEvent">;
const WORK: Work[] = ["executeAction", "runBuiltIns", "startForEach", "endForEach", "startLoop", "checkRound", "endLoop", "finish", "startAsync", "completeAsync", "pollAsync"];

/**
 * Does the work of one step and logs where its time went. With a database handle of its own: steps in parallel would
 * wait for each other on a shared one, and an instance may sleep for days between two steps.
 */
async function work(env: Bindings, waitUntil: WaitUntil, runId: string, plan: RunPlan, key: Work, args: unknown[]): Promise<unknown> {
  const timing = createTiming();
  const sql = connect(databaseUrl(env));
  const timed = timing.sql(sql);
  const callNode = timing.callNode(createCallNode(env as unknown as Record<string, unknown>, timed));
  const notUsed = async (): Promise<never> => {
    throw new Error("A step cannot start another step.");
  };
  const { deps } = runDeps(env, { sql: timed, rt: createRealtime(env, waitUntil), runId, plan, callNode, waitUntil }, { step: notUsed, sleep: notUsed, waitForEvent: notUsed });
  try {
    return await timing.step(key, () => (deps[key] as (...args: unknown[]) => Promise<unknown>)(...args));
  } finally {
    timing.done({ engine: "cloudflare", runId, node: typeof args[0] === "string" ? args[0] : null });
    waitUntil(sql.end());
  }
}

export class RunEngine extends WorkflowEntrypoint<Bindings, { runId: string }> {
  async run(event: Readonly<WorkflowEvent<{ runId: string }>>, step: WorkflowStep): Promise<void> {
    const { runId } = event.payload;
    const waitUntil: WaitUntil = (promise) => this.ctx.waitUntil(promise);
    const steps = engineSteps(step as unknown as EngineStep);
    let plan: RunPlan | undefined;
    try {
      const loaded = await steps.step("load", async () => {
        const sql = connect(databaseUrl(this.env));
        try {
          const read = await loadRun(sql, runId);
          if (read.ok) runEvents(createRealtime(this.env, waitUntil), { runId, ...read.info }).started();
          return read;
        } finally {
          waitUntil(sql.end());
        }
      });
      plan = loaded;
      const doing = Object.fromEntries(WORK.map((key) => [key, (...args: unknown[]) => work(this.env, waitUntil, runId, loaded, key, args)]));
      await orchestrate(loaded, { ...steps, ...doing } as unknown as Deps);
    } catch (error) {
      // Not in a step: the reason may be that no step is left.
      if (!isEngineAbort(error)) await endFailed(this.env, waitUntil, runId, plan, error);
      throw error;
    }
  }
}

/** Ends a run its engine gave up on, for failures around the nodes; a run that ended on its own is left as it is. */
async function endFailed(env: Bindings, waitUntil: WaitUntil, runId: string, plan: RunPlan | undefined, error: unknown): Promise<void> {
  const sql = connect(databaseUrl(env));
  try {
    await failRun(sql, runId, engineFailure(error));
    if (plan?.ok) runEvents(createRealtime(env, waitUntil), { runId, ...plan.info }).runEnded("failed");
    await publishRunFinished(env, runId);
  } finally {
    await sql.end();
  }
}

/** Starts the run. Asked again for the same run, it changes nothing: an instance has the id of its run. */
export async function startRun(env: Bindings, runId: string): Promise<void> {
  try {
    await env.RUN_ENGINE.create({ id: runId, params: { runId } });
  } catch (error) {
    if (!isAlreadyStarted(error)) throw error;
  }
}

/** Wakes a step of the run that waits for `type`; kept for it when it does not wait yet. */
export async function sendRunEvent(env: Bindings, runId: string, type: string): Promise<void> {
  await (await env.RUN_ENGINE.get(runId)).sendEvent({ type, payload: {} });
}

/** Stops the run: no further step starts; one already running finishes. A run that is over or unknown counts as stopped. */
export async function stopRun(env: Bindings, runId: string): Promise<void> {
  try {
    const instance = await env.RUN_ENGINE.get(runId);
    if (isOver((await instance.status()).status)) return;
    await instance.terminate();
  } catch (error) {
    if (isUnknownInstance(error)) return;
    // It may have ended between the two calls.
    const now = await env.RUN_ENGINE.get(runId).then((instance) => instance.status(), () => null);
    if (!now || !isOver(now.status)) throw error;
  }
}

/** How long a run must have been with its engine before the sweep asks about it. */
const SWEEP_AFTER_SECONDS = 300;
const SWEEP_LIMIT = 50;

/**
 * Live runs whose instance is over (it ran out of memory, or was stopped and the app did not get to end the run) are
 * ended as failed. A few at a time, picked at random: runs that wait for days must not hide the others.
 */
export async function sweepRuns(env: Bindings, sql: Sql, waitUntil: WaitUntil): Promise<number> {
  const rows = await sql`
    select id from runs where status in ('queued', 'running') and mode = 'background' and engine_run_id = id::text
      and dispatched_at < now() - make_interval(secs => ${SWEEP_AFTER_SECONDS})
    order by random() limit ${SWEEP_LIMIT}`;
  const over = async (runId: string) => {
    try {
      return isOver((await (await env.RUN_ENGINE.get(runId)).status()).status);
    } catch (error) {
      return isUnknownInstance(error);
    }
  };
  const suspects: string[] = [];
  for (const { id } of rows) if (await over(String(id))) suspects.push(String(id));
  if (!suspects.length) return 0;
  // An instance ends a moment before the app has written the end of a run it cancels.
  await new Promise((resolve) => setTimeout(resolve, 5_000));
  const live = await sql`select id from runs where id = any(${suspects}::uuid[]) and status in ('queued', 'running')`;
  for (const { id } of live) await endFailed(env, waitUntil, String(id), undefined, new Error("The engine stopped before the run ended."));
  return live.length;
}
