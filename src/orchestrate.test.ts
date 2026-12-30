import assert from "node:assert/strict";
import { test } from "node:test";
import { decideBuiltIns, fromWire, type RunPlan, type StepResult } from "./engine";
import { outerGraph, validateGraph, type Graph } from "./graph";
import { orchestrate, type Deps } from "./orchestrate";

const action = (id: string, extra: Record<string, unknown> = {}) => ({
  id,
  type: "action",
  data: { nodeKey: "core.echo", version: "1.0.0", inputs: {}, ...extra },
});
const trigger = { id: "t", type: "trigger", data: {} };
const edge = (source: string, target: string, sourceHandle = "out") => ({ source, sourceHandle, target });

function planOf(raw: unknown): Extract<RunPlan, { ok: true }> {
  const { graph, issues } = validateGraph(raw);
  assert.deepEqual(issues, []);
  const nodes = Object.fromEntries((graph as Graph).nodes.map((n) => [n.id, { retries: 2, retryDelay: "1000", backoff: "none", baseDelayMs: 1_000 }]));
  return { ok: true, graph: graph as Graph, nodes, info: { workspaceId: "w", workflowId: "f", no: 1, test: false } };
}

/**
 * Fake steps: records their names, and lets a test decide which actions fail. Inside a For each loop an action is named
 * `<id>#<item>`; `failItems` fail only that item (the loop goes on), `fail` fails the run.
 */
function harness(options: { fail?: string[]; failItems?: string[]; items?: number; metAt?: number; maxRounds?: number; tooLargeAt?: number } = {}) {
  const log: string[] = [];
  const finished: { status: string; skips: string[] }[] = [];
  const itemSkips: string[] = [];
  const deps: Deps = {
    async step(name, fn) {
      log.push(name);
      return fn();
    },
    async executeAction(id, stepOptions): Promise<StepResult> {
      const key = stepOptions.at ? `${id}#${stepOptions.at.iteration}` : id;
      if (options.fail?.includes(key)) return { ends: [{ id, status: "failed" }], finished: true, failed: { code: "X", message: "boom" } };
      if (options.failItems?.includes(key)) return { ends: [{ id, status: "failed" }], finished: false };
      return { ends: [{ id, status: "succeeded" }], finished: false };
    },
    async runBuiltIns(wire, skips, at) {
      // Item flows only record skipped nodes here; the graph is not available, so tests give other decisions through `decide`.
      if (at) {
        itemSkips.push(...skips.map((id) => `${id}#${at.iteration}`));
        return { ends: [], finished: false };
      }
      return decide ? decide(wire) : { ends: [], finished: false };
    },
    async startForEach() {
      return { kind: "items", count: options.items ?? 0 };
    },
    async endForEach(id) {
      return { ends: [{ id, status: options.failItems?.length ? "warning" : "succeeded" }], finished: false };
    },
    async startLoop() {
      return { kind: "rounds" };
    },
    async checkRound(_loopId, iteration) {
      if (iteration === options.tooLargeAt) return { met: false, next: false, failed: { code: "ROUND_TOO_LARGE", message: "too large" } };
      const met = iteration === options.metAt && !options.failItems?.some((key) => key.endsWith(`#${iteration}`));
      return { met, next: !met && iteration + 1 < (options.maxRounds ?? 3) };
    },
    async endLoop(id) {
      return { ends: [{ id, status: "succeeded" }], finished: false };
    },
    async finish(status, skips) {
      finished.push({ status, skips });
    },
    async sleep(name) {
      log.push(name);
    },
    async waitForEvent(name) {
      log.push(name);
      return { timeout: false };
    },
    async startAsync(id) {
      return { kind: "ended", result: { ends: [{ id, status: "succeeded" }], finished: false } };
    },
    async completeAsync(id) {
      return { kind: "ended", result: { ends: [{ id, status: "succeeded" }], finished: false } };
    },
    async pollAsync(id) {
      return { kind: "ended", result: { ends: [{ id, status: "succeeded" }], finished: false } };
    },
  };
  let decide: ((wire: Parameters<Deps["runBuiltIns"]>[0]) => StepResult | Promise<StepResult>) | null = null;
  return { log, finished, itemSkips, deps, setDecide: (fn: typeof decide) => (decide = fn) };
}

test("orchestrate: a chain is one step per node, then finish", async () => {
  const h = harness();
  await orchestrate(planOf({ nodes: [trigger, action("a"), action("b"), action("c")], edges: [edge("t", "a"), edge("a", "b"), edge("b", "c")] }), h.deps);
  assert.deepEqual(h.log, ["node:a", "node:b", "node:c", "finish"]);
  assert.deepEqual(h.finished, [{ status: "succeeded", skips: [] }]);
});

test("orchestrate: nodes of one wave are separate steps started together", async () => {
  const h = harness();
  const started: string[] = [];
  const order: string[] = [];
  h.deps.step = async (name, fn) => {
    started.push(name);
    await Promise.resolve();
    order.push(name);
    return fn();
  };
  const plan = planOf({ nodes: [trigger, action("a"), action("b"), action("c")], edges: [edge("t", "a"), edge("t", "b"), edge("t", "c")] });
  await orchestrate(plan, h.deps);
  assert.deepEqual(started.slice(0, 3), ["node:a", "node:b", "node:c"]);
});

test("orchestrate: an if is decided in a flow step and the skipped branch is recorded by the next step", async () => {
  const raw = {
    nodes: [trigger, { id: "i", type: "if", data: { join: "and", conditions: [{ left: 1, op: "equals", right: 1 }] } }, action("yes"), action("no")],
    edges: [edge("t", "i"), edge("i", "yes", "true"), edge("i", "no", "false")],
  };
  const plan = planOf(raw);
  const h = harness();
  const scope = { input: {}, trigger: {}, run: { id: "r", no: 1, env: "production" }, nodes: {}, vars: {} };
  h.setDecide(async (wire) => {
    const decided = await decideBuiltIns(plan.graph, fromWire(wire), scope, {});
    return { ends: decided.ends, finished: false };
  });
  await orchestrate(plan, h.deps);
  assert.deepEqual(h.log, ["flow:0", "node:yes", "finish"]);
  // "no" was found skipped after the flow step; the next node step records it, so finish has nothing left.
  assert.deepEqual(h.finished[0].skips, []);
});

test("orchestrate: a failed node ends the run without a finish step", async () => {
  const h = harness({ fail: ["b"] });
  await orchestrate(planOf({ nodes: [trigger, action("a"), action("b"), action("c")], edges: [edge("t", "a"), edge("a", "b"), edge("b", "c")] }), h.deps);
  assert.deepEqual(h.log, ["node:a", "node:b"]);
  assert.deepEqual(h.finished, []);
});

test("orchestrate: a plan that failed to load is finished as failed", async () => {
  const h = harness();
  await orchestrate({ ok: false, error: { code: "INVALID_DEFINITION", message: "bad" } }, h.deps);
  assert.deepEqual(h.log, ["finish"]);
  assert.equal(h.finished[0].status, "failed");
});

// ---------------------------------------------------------------------------
// Async nodes
// ---------------------------------------------------------------------------

const callbackPlan = { completion: "callback" as const, maxAttempts: 3, timeoutMs: 30_000, maxWaitMs: 600_000, backoff: "none", baseDelayMs: 2_000, callbackHandler: false };
const pollingPlan = { ...callbackPlan, completion: "polling" as const, poll: { intervalMs: 1_000, maxIntervalMs: 2_000, maxPolls: 10 } };

function asyncPlanOf(raw: unknown, asyncNodes: Record<string, typeof callbackPlan | typeof pollingPlan>) {
  const plan = planOf(raw);
  for (const [id, config] of Object.entries(asyncNodes)) plan.nodes[id] = { ...plan.nodes[id], async: config };
  return plan;
}

const ok = (id: string): StepResult => ({ ends: [{ id, status: "succeeded" }], finished: false });

test("orchestrate: an async callback node sends, waits for its event, then reads the callback", async () => {
  const h = harness();
  const waited: string[] = [];
  h.deps.startAsync = async () => ({ kind: "accepted", nodeRunId: "nr1" });
  h.deps.waitForEvent = async (name, eventId) => {
    h.log.push(name);
    waited.push(eventId);
    return { timeout: false };
  };
  h.deps.completeAsync = async (id) => ({ kind: "ended", result: ok(id) });
  await orchestrate(asyncPlanOf({ nodes: [trigger, action("a"), action("b")], edges: [edge("t", "a"), edge("a", "b")] }, { a: callbackPlan }), h.deps);
  assert.deepEqual(h.log, ["node:a:1", "wait:a:1", "done:a:1", "node:b", "finish"]);
  assert.deepEqual(waited, ["callback-nr1-1"]);
});

test("orchestrate: a polling node sleeps longer each time, and follows retry_after_ms", async () => {
  const h = harness();
  const sleeps: [string, number][] = [];
  h.deps.sleep = async (name, ms) => {
    h.log.push(name);
    sleeps.push([name, ms]);
  };
  h.deps.startAsync = async () => ({ kind: "accepted", nodeRunId: "nr1" });
  let polls = 0;
  h.deps.pollAsync = async (id) => {
    polls++;
    if (polls === 1) return { kind: "running", errors: 0 };
    if (polls === 2) return { kind: "running", errors: 0 };
    if (polls === 3) return { kind: "running", errors: 1, retryAfterMs: 5_000 };
    return { kind: "ended", result: ok(id) };
  };
  await orchestrate(asyncPlanOf({ nodes: [trigger, action("a")], edges: [edge("t", "a")] }, { a: pollingPlan }), h.deps);
  assert.deepEqual(h.log, ["node:a:1", "poll:a:1:1", "check:a:1:1", "poll:a:1:2", "check:a:1:2", "poll:a:1:3", "check:a:1:3", "poll:a:1:4", "check:a:1:4", "finish"]);
  assert.deepEqual(sleeps.map(([, ms]) => ms), [1_000, 1_500, 2_000, 5_000]);
});

test("orchestrate: a retryable async failure sleeps, then the next attempt has its own steps", async () => {
  const h = harness();
  const attempts: number[] = [];
  h.deps.startAsync = async (_id, attempt) => {
    attempts.push(attempt);
    return attempt === 1 ? { kind: "accepted", nodeRunId: "nr1" } : { kind: "accepted", nodeRunId: "nr1" };
  };
  h.deps.completeAsync = async (id, attempt) => (attempt === 1 ? { kind: "retry", delayMs: 2_000 } : { kind: "ended", result: ok(id) });
  await orchestrate(asyncPlanOf({ nodes: [trigger, action("a")], edges: [edge("t", "a")] }, { a: callbackPlan }), h.deps);
  assert.deepEqual(h.log, ["node:a:1", "wait:a:1", "done:a:1", "backoff:a:1", "node:a:2", "wait:a:2", "done:a:2", "finish"]);
  assert.deepEqual(attempts, [1, 2]);
});

test("orchestrate: an async node runs alongside a sync node of the same wave, and only the first step records skips", async () => {
  const h = harness();
  const skipsSeen: string[][] = [];
  h.deps.startAsync = async (_id, attempt, _plan, options) => {
    skipsSeen.push(options.skips);
    return attempt === 1 ? { kind: "retry", delayMs: 1_000 } : { kind: "accepted", nodeRunId: "nr1" };
  };
  h.deps.completeAsync = async (id) => ({ kind: "ended", result: ok(id) });
  await orchestrate(
    asyncPlanOf({ nodes: [trigger, action("a"), action("b"), action("c")], edges: [edge("t", "a"), edge("t", "b"), edge("a", "c"), edge("b", "c")] }, { a: callbackPlan }),
    h.deps,
  );
  assert.ok(h.log.includes("node:b"));
  assert.deepEqual(h.log.filter((name) => name.endsWith(":a:1") || name.endsWith(":a:2")), ["node:a:1", "backoff:a:1", "node:a:2", "wait:a:2", "done:a:2"]);
  assert.equal(h.log.at(-2), "node:c");
  assert.deepEqual(skipsSeen.slice(1), [[]]);
});

// ---------------------------------------------------------------------------
// For each
// ---------------------------------------------------------------------------

/** trigger → list → each (concurrency 2) → fetch → diff → gather → alert */
const looping = () =>
  planOf({
    nodes: [
      trigger, action("list"),
      { id: "each", type: "for_each", data: { items: "{{ nodes.list.output.rows }}", concurrency: 2, onItemError: "continue" } },
      action("fetch"), action("diff"),
      { id: "gather", type: "merge", data: { mode: "gather" } },
      action("alert"),
    ],
    edges: [edge("t", "list"), edge("list", "each"), edge("each", "fetch", "each"), edge("fetch", "diff"), edge("diff", "gather"), edge("gather", "alert")],
  });

test("for each: items run in batches of `concurrency`, each item's steps carry its index, then the gather and the rest", async () => {
  const h = harness({ items: 3 });
  h.setDecide((wire) => ({ ends: fromWire(wire).status.get("each") ? [{ id: "gather", status: "succeeded" }] : [], finished: false }));
  await orchestrate(looping(), h.deps);
  assert.deepEqual(h.log, [
    "node:list",
    "each:each",
    "node:fetch#0", "node:fetch#1", "node:diff#0", "node:diff#1",
    "node:fetch#2", "node:diff#2",
    "each-end:each",
    "flow:0",
    "node:alert",
    "finish",
  ]);
  assert.equal(h.finished[0].status, "succeeded");
});

test("for each: a failed item stops there and the others go on (onItemError: continue)", async () => {
  const h = harness({ items: 2, failItems: ["fetch#1"] });
  h.setDecide(() => ({ ends: [{ id: "gather", status: "succeeded" }], finished: false }));
  await orchestrate(looping(), h.deps);
  assert.ok(!h.log.includes("node:diff#1"), "diff does not run for the failed item");
  assert.deepEqual(h.itemSkips, ["diff#1"]);
  assert.ok(h.log.includes("flow:each#1:0"), "a flow step of the item records the skipped node");
  assert.ok(h.log.includes("each-end:each") && h.log.includes("node:alert"));
});

test("for each: a failure that ends the run stops the loop (onItemError: stop)", async () => {
  const h = harness({ items: 4, fail: ["fetch#1"] });
  await orchestrate(looping(), h.deps);
  assert.ok(!h.log.includes("node:fetch#2"), "the next batch does not start");
  assert.ok(!h.log.includes("each-end:each") && !h.log.includes("finish"));
});

test("for each: no items goes straight to each-end", async () => {
  const h = harness({ items: 0 });
  h.setDecide(() => ({ ends: [{ id: "gather", status: "succeeded" }], finished: false }));
  await orchestrate(looping(), h.deps);
  assert.deepEqual(h.log.slice(0, 3), ["node:list", "each:each", "each-end:each"]);
});

test("for each: an item runs a built-in in a flow step named for the item; a graph without loops keeps its step names", async () => {
  const plan = planOf({
    nodes: [trigger, { id: "each", type: "for_each", data: { items: [1, 2] } }, { id: "check", type: "if", data: { conditions: [{ left: "{{ nodes.each.output.item }}", op: "equals", right: 1 }] } }, action("a")],
    edges: [edge("t", "each"), edge("each", "check", "each"), edge("check", "a", "true")],
  });
  const h = harness({ items: 2 });
  const deps: Deps = { ...h.deps, runBuiltIns: async (_wire, _skips, at) => ({ ends: at ? [{ id: "check", status: "succeeded", taken: at.iteration === 0 ? "true" : "false" }] : [], finished: false }) };
  await orchestrate(plan, deps);
  assert.deepEqual(h.log, ["each:each", "flow:each#0:0", "flow:each#1:0", "node:a#0", "flow:each#1:1", "each-end:each", "finish"]);
});

// ---------------------------------------------------------------------------
// Loop until
// ---------------------------------------------------------------------------

/** trigger → loop (3 rounds) → write → review → until → done: publish / exhausted: notify */
const posting = (onRoundError: "stop" | "next" = "stop") =>
  planOf({
    nodes: [
      trigger,
      { id: "loop", type: "loop", data: { maxRounds: 3, onRoundError } },
      action("write"), action("review"),
      { id: "until", type: "until", data: { until: "{{ nodes.review.output.ok }}", reason: "{{ nodes.review.output.notes }}" } },
      action("publish"), action("notify"),
    ],
    edges: [edge("t", "loop"), edge("loop", "write", "round"), edge("write", "review"), edge("review", "until"), edge("until", "publish", "done"), edge("until", "notify", "exhausted")],
  });

/** The Until, decided in the outer flow once the Loop has ended: `done` when met, else `exhausted`. */
const untilDecides = (met: boolean) => (wire: Parameters<Deps["runBuiltIns"]>[0]): StepResult =>
  fromWire(wire).status.get("loop") && !fromWire(wire).status.get("until")
    ? { ends: [{ id: "until", status: met ? "succeeded" : "warning", taken: met ? "done" : "exhausted" }], finished: false }
    : { ends: [], finished: false };

test("loop until: rounds run one after another, each checked by the Until, and stop at the first met round", async () => {
  const h = harness({ metAt: 1 });
  h.setDecide(untilDecides(true));
  await orchestrate(posting(), h.deps);
  assert.deepEqual(h.log, [
    "loop:loop",
    "node:write#0", "node:review#0", "until:until#0",
    "node:write#1", "node:review#1", "until:until#1",
    "loop-end:loop",
    "flow:0",
    "node:publish",
    "finish",
  ]);
  assert.equal(h.finished[0].status, "succeeded");
});

test("loop until: no round met runs maxRounds rounds, then the Until leaves by exhausted", async () => {
  const h = harness();
  h.setDecide(untilDecides(false));
  await orchestrate(posting(), h.deps);
  assert.deepEqual(h.log.filter((name) => name.startsWith("until:")), ["until:until#0", "until:until#1", "until:until#2"]);
  assert.ok(h.log.includes("node:notify") && !h.log.includes("node:publish"));
  assert.equal(h.finished[0].status, "succeeded");
});

test("loop until: a failed node with onRoundError stop ends the run in that round", async () => {
  const h = harness({ fail: ["write#1"], metAt: 2 });
  await orchestrate(posting("stop"), h.deps);
  assert.deepEqual(h.log, ["loop:loop", "node:write#0", "node:review#0", "until:until#0", "node:write#1"]);
  assert.deepEqual(h.finished, []);
});

test("loop until: a round too large to keep ends the run, also with onRoundError next", async () => {
  for (const onRoundError of ["stop", "next"] as const) {
    const h = harness({ tooLargeAt: 1 });
    await orchestrate(posting(onRoundError), h.deps);
    assert.deepEqual(h.log.slice(-3), ["node:write#1", "node:review#1", "until:until#1"], "no loop-end, no node after the Loop");
    assert.deepEqual(h.finished, []);
  }
});

test("loop until: a failed node with onRoundError next skips the rest of the round and the next round runs", async () => {
  const h = harness({ failItems: ["write#0"], metAt: 1 });
  h.setDecide(untilDecides(true));
  await orchestrate(posting("next"), h.deps);
  assert.ok(!h.log.includes("node:review#0"));
  assert.deepEqual(h.itemSkips, ["review#0"]);
  assert.ok(h.log.includes("flow:loop#0:0"), "a flow step of the round records the skipped node");
  assert.deepEqual(h.log.slice(-6), ["node:review#1", "until:until#1", "loop-end:loop", "flow:0", "node:publish", "finish"]);
});

test("loop until: the Until is a built-in that takes done or exhausted from the rounds; exhausted ends as warning", async () => {
  const plan = posting();
  const scope = { input: {}, trigger: {}, run: { id: "r", no: 1, env: "production" }, nodes: {}, vars: {} };
  const state = fromWire({ status: [["t", "succeeded"], ["loop", "succeeded"]], taken: [] });
  const rounds = [
    { round: 1, met: false, result: "a", reason: "short" },
    { round: 2, met: false, result: "b", reason: "dull" },
  ];
  const outer = outerGraph(plan.graph);
  const decided = await decideBuiltIns(outer, state, scope, {}, () => null, null, () => rounds);
  assert.deepEqual(decided.ends, [{ id: "until", status: "warning", taken: "exhausted" }]);
  assert.deepEqual(decided.writes[0].output, { met: false, rounds: 2, result: "b", history: rounds });
  const met = await decideBuiltIns(outer, fromWire({ status: [["t", "succeeded"], ["loop", "succeeded"]], taken: [] }), scope, {}, () => null, null, () => [{ round: 1, met: true, result: "a", reason: null }]);
  assert.deepEqual(met.ends, [{ id: "until", status: "succeeded", taken: "done" }]);
});

// ---------------------------------------------------------------------------
// Cache claims
// ---------------------------------------------------------------------------

test("cache: a sync node waiting on another node run's claim waits for the event, then its step runs again without skips", async () => {
  const h = harness();
  const waits: [string, string, number][] = [];
  const calls: string[][] = [];
  h.deps.waitForEvent = async (name, eventId, timeoutMs) => {
    h.log.push(name);
    waits.push([name, eventId, timeoutMs]);
    return { timeout: true };
  };
  h.deps.executeAction = async (id, options) => {
    calls.push(options.skips);
    return calls.length < 3 ? { cacheWait: { eventId: "cache-abc", waitMs: 60_000 } } : ok(id);
  };
  await orchestrate(planOf({ nodes: [trigger, action("a"), action("b")], edges: [edge("t", "a"), edge("a", "b")] }), h.deps);
  assert.deepEqual(h.log, ["node:a", "cachewait:a:1", "cache:a:1", "cachewait:a:2", "cache:a:2", "node:b", "finish"]);
  assert.deepEqual(waits[0], ["cachewait:a:1", "cache-abc", 60_000]);
  assert.deepEqual(calls.slice(1), [[], [], []]);
});

test("cache: inside a For each the wait steps carry the item", async () => {
  const plan = planOf({ nodes: [trigger, { id: "each", type: "for_each", data: { items: [1] } }, action("a")], edges: [edge("t", "each"), edge("each", "a", "each")] });
  const h = harness({ items: 1 });
  let first = true;
  h.deps.executeAction = async (id) => {
    if (first) {
      first = false;
      return { cacheWait: { eventId: "cache-abc", waitMs: 5_000 } };
    }
    return ok(id);
  };
  await orchestrate(plan, h.deps);
  assert.deepEqual(h.log, ["each:each", "node:a#0", "cachewait:a#0:1", "cache:a#0:1", "each-end:each", "finish"]);
});

test("cache: an async node waits in attempt 1, then sends the job and waits for its callback as usual", async () => {
  const h = harness();
  const starts: [number, string[]][] = [];
  h.deps.startAsync = async (_id, attempt, _plan, options) => {
    starts.push([attempt, options.skips]);
    return starts.length === 1 ? { kind: "cache-wait", eventId: "cache-abc", waitMs: 30_000 } : { kind: "accepted", nodeRunId: "nr1" };
  };
  h.deps.completeAsync = async (id) => ({ kind: "ended", result: ok(id) });
  await orchestrate(asyncPlanOf({ nodes: [trigger, action("a")], edges: [edge("t", "a")] }, { a: callbackPlan }), h.deps);
  assert.deepEqual(h.log, ["node:a:1", "cachewait:a:1:1", "cache:a:1:1", "wait:a:1", "done:a:1", "finish"]);
  assert.deepEqual(starts.map(([attempt]) => attempt), [1, 1]);
});

test("cache: a waiting async node can end from the cache without sending a job", async () => {
  const h = harness();
  let calls = 0;
  h.deps.startAsync = async (id) => (++calls === 1 ? { kind: "cache-wait", eventId: "cache-abc", waitMs: 30_000 } : { kind: "ended", result: ok(id) });
  await orchestrate(asyncPlanOf({ nodes: [trigger, action("a")], edges: [edge("t", "a")] }, { a: callbackPlan }), h.deps);
  assert.deepEqual(h.log, ["node:a:1", "cachewait:a:1:1", "cache:a:1:1", "finish"]);
});
