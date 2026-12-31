// The function body of a run, with the engine and database parts passed in so it can be tested
// without either. An instance that waited runs this body again from the top, so everything here
// must give the same answer each time: no clock, no database, only what the steps returned.

import { itemStartState, loopGraph, outerGraph, planNext, roundGraph, startState, untilOf, type Graph, type NodeStatus, type RunState, type StoredError } from "./graph";
import {
  ASYNC_STEP,
  isCacheWait,
  toWire,
  type ActionStep,
  type At,
  type AsyncPlan,
  type AsyncStep,
  type ForEachStart,
  type LoopStart,
  type NodeEnd,
  type PlanNode,
  type RoundCheck,
  type RunPlan,
  type StepResult,
  type WireState,
} from "./engine";
import { nextPollWait } from "./limits";

export type StepOptions = { wire: WireState; solo: boolean; skips: string[]; at?: At };

export type Deps = {
  /** `step.do` of Cloudflare Workflows: runs `fn` once and remembers its result under `name`. */
  step<T>(name: string, fn: () => Promise<T>, settings?: PlanNode): Promise<T>;
  /** A sync node: its result, or `cacheWait` while attempt 1 waits for another node run with the same cache key. */
  executeAction(nodeId: string, options: StepOptions): Promise<ActionStep>;
  runBuiltIns(wire: WireState, skips: string[], at?: At): Promise<StepResult>;
  /** `each:<id>`: resolves the items of a For each. */
  startForEach(nodeId: string, skips: string[]): Promise<ForEachStart>;
  /** `each-end:<id>`: ends a For each once every item is done. */
  endForEach(nodeId: string): Promise<StepResult>;
  /** `loop:<id>`: starts a Loop and its first round. */
  startLoop(nodeId: string, skips: string[]): Promise<LoopStart>;
  /** `until:<until>#<i>`: the Until checks round `i + 1` of the Loop `loopId`. */
  checkRound(loopId: string, iteration: number): Promise<RoundCheck>;
  /** `loop-end:<id>`: ends a Loop once its last round is checked. */
  endLoop(nodeId: string): Promise<StepResult>;
  finish(status: "succeeded" | "failed", skips: string[], error?: StoredError): Promise<void>;
  /** `step.sleep` of Cloudflare Workflows: no Worker runs while it waits. */
  sleep(name: string, ms: number): Promise<void>;
  /** `step.waitForEvent` of Cloudflare Workflows: resolves when the event comes (`timeout: false`) or after `timeoutMs`. */
  waitForEvent(name: string, eventId: string, timeoutMs: number): Promise<{ timeout: boolean }>;
  /** Steps of an async node (engine.ts): send the job, read the callback, poll the job. */
  startAsync(nodeId: string, attempt: number, plan: AsyncPlan, options: StepOptions): Promise<AsyncStep>;
  completeAsync(nodeId: string, attempt: number, plan: AsyncPlan, timedOut: boolean, options: StepOptions): Promise<AsyncStep>;
  pollAsync(nodeId: string, attempt: number, poll: number, errors: number, plan: AsyncPlan, options: StepOptions): Promise<AsyncStep>;
};

/**
 * The attempts of one async node. Each attempt sends the job (`node:<id>:<n>`), then either waits for the callback
 * (`wait:<id>:<n>`) and reads it (`done:<id>:<n>`), or sleeps and polls (`poll:<id>:<n>:<k>` + `check:<id>:<n>:<k>`).
 * A failure that may be retried sleeps (`backoff:<id>:<n>`) before the next attempt.
 */
async function runAsyncNode(deps: Deps, id: string, plan: AsyncPlan, first: StepOptions): Promise<StepResult> {
  // Inside a For each loop (a round of a Loop) every step name carries the item (round − 1): `node:<id>#<i>:<n>`.
  const name = first.at ? `${id}#${first.at.iteration}` : id;
  for (let attempt = 1; ; attempt++) {
    // Skipped nodes are recorded by the first step only.
    const options = attempt === 1 ? first : { ...first, skips: [] };
    let result: AsyncStep = await deps.step(`node:${name}:${attempt}`, () => deps.startAsync(id, attempt, plan, options), ASYNC_STEP);
    // Attempt 1 waits while another node run computes the same cache key, then asks again (`cache:<id>:1:<k>`).
    for (let k = 1; result.kind === "cache-wait"; k++) {
      await deps.waitForEvent(`cachewait:${name}:${attempt}:${k}`, result.eventId, result.waitMs);
      const again = { ...options, skips: [] };
      result = await deps.step(`cache:${name}:${attempt}:${k}`, () => deps.startAsync(id, attempt, plan, again), ASYNC_STEP);
    }
    if (result.kind === "accepted") {
      if (plan.completion === "callback") {
        const event = await deps.waitForEvent(`wait:${name}:${attempt}`, `callback-${result.nodeRunId}-${attempt}`, plan.maxWaitMs);
        result = await deps.step(`done:${name}:${attempt}`, () => deps.completeAsync(id, attempt, plan, event.timeout, options), ASYNC_STEP);
      } else {
        const poll = plan.poll ?? { intervalMs: 5_000, maxIntervalMs: 60_000, maxPolls: 200 };
        let wait = poll.intervalMs;
        let errors = 0;
        for (let k = 1; ; k++) {
          await deps.sleep(`poll:${name}:${attempt}:${k}`, wait);
          const pollErrors = errors;
          result = await deps.step(`check:${name}:${attempt}:${k}`, () => deps.pollAsync(id, attempt, k, pollErrors, plan, options), ASYNC_STEP);
          if (result.kind !== "running") break;
          errors = result.errors;
          wait = nextPollWait(wait, poll.maxIntervalMs, result.retryAfterMs);
        }
      }
    }
    if (result.kind === "ended") return result.result;
    if (result.kind === "retry") {
      await deps.sleep(`backoff:${name}:${attempt}`, result.delayMs);
      continue;
    }
    throw new Error(`Unexpected step result "${result.kind}" for async node "${id}".`);
  }
}

function apply(state: RunState, ends: NodeEnd[]) {
  for (const end of ends) {
    state.status.set(end.id, end.status as NodeStatus);
    if (end.taken !== undefined) state.taken.set(end.id, end.taken);
  }
}

type RunPlanOk = Extract<RunPlan, { ok: true }>;

/**
 * One action node of a wave: a `node:<id>` step, or the steps of an async node. While attempt 1 of a sync node waits for
 * another node run with the same cache key, the wait (`cachewait:<id>:<k>`) and the step that asks again (`cache:<id>:<k>`)
 * follow, until the node ends.
 */
async function runAction(deps: Deps, plan: RunPlanOk, id: string, options: StepOptions): Promise<StepResult> {
  const asyncPlan = plan.nodes[id]?.async;
  if (asyncPlan) return runAsyncNode(deps, id, asyncPlan, options);
  const name = options.at ? `${id}#${options.at.iteration}` : id;
  let result: ActionStep = await deps.step(`node:${name}`, () => deps.executeAction(id, options), plan.nodes[id]);
  for (let k = 1; isCacheWait(result); k++) {
    await deps.waitForEvent(`cachewait:${name}:${k}`, result.cacheWait.eventId, result.cacheWait.waitMs);
    const again = { ...options, skips: [] };
    result = await deps.step(`cache:${name}:${k}`, () => deps.executeAction(id, again), plan.nodes[id]);
  }
  return result;
}

/**
 * One item of a For each, or one round of a Loop (`loopId`): the waves of its loop, with steps named for the item
 * (`node:<id>#<i>`, `flow:<loop>#<i>:<n>`). Ends when nothing more is ready for the item, or when a step ended the run.
 */
async function runItem(deps: Deps, plan: RunPlanOk, inner: Graph, loopId: string, iteration: number): Promise<StepResult> {
  const at: At = { loopId, iteration };
  const byId = new Map(inner.nodes.map((node) => [node.id, node]));
  const state = itemStartState(loopId);
  let pendingSkips: string[] = [];
  let flows = 0;
  for (;;) {
    const next = planNext(inner, state);
    pendingSkips.push(...next.skipped);
    const builtIns = next.ready.filter((id) => byId.get(id)?.type !== "action");
    // Built-ins, and the skipped nodes left at the end of the item, are recorded by a flow step.
    if (builtIns.length || (next.ready.length === 0 && pendingSkips.length)) {
      const skips = pendingSkips;
      pendingSkips = [];
      const result = await deps.step(`flow:${loopId}#${iteration}:${flows++}`, () => deps.runBuiltIns(toWire(state), skips, at));
      apply(state, result.ends);
      if (result.finished) return result;
      continue;
    }
    if (next.ready.length === 0) return { ends: [], finished: false };
    const wire = toWire(state);
    const skips = pendingSkips;
    pendingSkips = [];
    const results = await Promise.all(next.ready.map((id, index) => runAction(deps, plan, id, { wire, solo: false, skips: index === 0 ? skips : [], at })));
    for (const result of results) {
      apply(state, result.ends);
      if (result.finished || result.failed) return { ends: [], finished: true, failed: result.failed };
    }
  }
}

/**
 * A For each: `each:<id>` resolves its items, then the items run `concurrency` at a time, batch after batch (so a replay
 * asks for the same steps), and `each-end:<id>` ends it.
 */
async function runForEach(deps: Deps, plan: RunPlanOk, id: string, skips: string[]): Promise<StepResult> {
  const node = plan.graph.nodes.find((candidate) => candidate.id === id);
  if (node?.type !== "for_each") throw new Error(`Node "${id}" is not a For each.`);
  const started = await deps.step(`each:${id}`, () => deps.startForEach(id, skips));
  if (started.kind === "ended") return started.result;
  const inner = loopGraph(plan.graph, id);
  const size = node.data.concurrency;
  for (let first = 0; first < started.count; first += size) {
    const batch = Array.from({ length: Math.min(size, started.count - first) }, (_, k) => first + k);
    const results = await Promise.all(batch.map((iteration) => runItem(deps, plan, inner, id, iteration)));
    const stop = results.find((result) => result.finished || result.failed);
    if (stop) return { ends: [], finished: true, failed: stop.failed };
  }
  return deps.step(`each-end:${id}`, () => deps.endForEach(id));
}

/**
 * A Loop: `loop:<id>` starts it, then its rounds run one after another (`node:<id>#<i>` …, as an item of a For each),
 * each checked by `until:<until>#<i>`, until a round is met or `maxRounds` is reached; `loop-end:<id>` ends it.
 */
async function runLoop(deps: Deps, plan: RunPlanOk, id: string, skips: string[]): Promise<StepResult> {
  const node = plan.graph.nodes.find((candidate) => candidate.id === id);
  if (node?.type !== "loop") throw new Error(`Node "${id}" is not a Loop.`);
  const until = untilOf(plan.graph, id);
  if (!until) throw new Error(`Loop "${id}" has no Until.`);
  const started = await deps.step(`loop:${id}`, () => deps.startLoop(id, skips));
  if (started.kind === "ended") return started.result;
  const inner = roundGraph(plan.graph, id);
  for (let iteration = 0; iteration < node.data.maxRounds; iteration++) {
    const result = await runItem(deps, plan, inner, id, iteration);
    if (result.finished || result.failed) return { ends: [], finished: true, failed: result.failed };
    const check = await deps.step(`until:${until}#${iteration}`, () => deps.checkRound(id, iteration));
    if (check.failed) return { ends: [], finished: true, failed: check.failed };
    if (!check.next) break;
  }
  return deps.step(`loop-end:${id}`, () => deps.endLoop(id));
}

/** Walks the graph wave by wave. Returns the names of the steps it ran (handy in tests). */
export async function orchestrate(plan: RunPlanOk | { ok: false; error: StoredError }, deps: Deps): Promise<void> {
  if (!plan.ok) {
    await deps.step("finish", () => deps.finish("failed", [], plan.error));
    return;
  }

  // Outside loops the run walks the outer graph: a For each (a Loop) stands for its whole loop (all its rounds).
  const graph: Graph = outerGraph(plan.graph);
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const state = startState(graph);
  let pendingSkips: string[] = [];
  let flows = 0;
  let finished = false;
  let failed: StoredError | undefined;
  const runsItself = (id: string) => ["action", "for_each", "loop"].includes(byId.get(id)?.type ?? "");

  while (!finished) {
    const next = planNext(graph, state);
    pendingSkips.push(...next.skipped);

    const builtIns = next.ready.filter((id) => !runsItself(id));
    if (builtIns.length) {
      const skips = pendingSkips;
      pendingSkips = [];
      const wire = toWire(state);
      const result = await deps.step(`flow:${flows++}`, () => deps.runBuiltIns(wire, skips));
      apply(state, result.ends);
      continue;
    }

    const actions = next.ready;
    if (actions.length === 0) break;

    const solo = actions.length === 1;
    const wire = toWire(state);
    const skips = pendingSkips;
    pendingSkips = [];
    const results = await Promise.all(
      actions.map((id, index) => {
        const mine = index === 0 ? skips : [];
        if (byId.get(id)?.type === "for_each") return runForEach(deps, plan, id, mine);
        if (byId.get(id)?.type === "loop") return runLoop(deps, plan, id, mine);
        return runAction(deps, plan, id, { wire, solo, skips: mine });
      }),
    );
    for (const result of results) {
      apply(state, result.ends);
      if (result.finished) finished = true;
      if (result.failed) failed = result.failed;
    }
    // A failure ends the run inside the failing step; the others only report.
    if (failed) finished = true;
  }

  if (!finished) await deps.step("finish", () => deps.finish("succeeded", pendingSkips));
}
