import assert from "node:assert/strict";
import { test } from "node:test";
import type { Query, Row, Sql } from "./db";
import { checkRound, decideBuiltIns, endLoop, runBuiltIns, startForEach } from "./engine";
import { outerGraph, validateGraph, type Graph, type RoundRecord, type RunState } from "./graph";
import { builtInNeeds, outputIdsIn, readsOutput } from "./reads";

const ids = (value: unknown) => {
  const found = outputIdsIn(value);
  return found === "all" ? "all" : [...found].sort();
};

test("outputs read: every path from the scope counts, wherever it is in the expression", () => {
  assert.deepEqual(ids("{{ input.a }} and {{ run.no }}"), []);
  assert.deepEqual(ids("plain text nodes.a.output"), []);
  assert.deepEqual(ids({ x: ["{{ nodes.a.output.x }}", "Hi {{ nodes.b.output }}, {{ $count(nodes.c.output.items) }}"] }), ["a", "b", "c"]);
  assert.deepEqual(ids("{{ nodes.a.output.items[id = $$.nodes.b.output.id].name }}"), ["a", "b"]);
  assert.deepEqual(ids("{{ nodes.a.output.items.{ \"x\": $$.nodes.b.output.y } }}"), ["a", "b"]);
  assert.deepEqual(ids("{{ ($f := function($x) { $x + nodes.a.output.n }; $map(input.list, $f)) }}"), ["a"]);
  assert.deepEqual(ids("{{ nodes.a.output.ok ? nodes.b.output : nodes.c.output }}"), ["a", "b", "c"]);
  assert.deepEqual(ids("{{ nodes.`my-node`.output }}"), ["my-node"]);
  assert.deepEqual(ids("{{ $.nodes.a.output }}"), ["a"]);
  assert.deepEqual(ids("{{ nodes.a.output.items^(>$$.nodes.b.output.rank).id }}"), ["a", "b"]);
  assert.deepEqual(ids("{{ nodes.a.output.items{ kind: $$.nodes.b.output.n } }}"), ["a", "b"]);
  // `nodes` and `$` inside a step are fields of the item, not the scope.
  assert.deepEqual(ids("{{ nodes.a.output.items.nodes.x }}"), ["a"]);
  assert.deepEqual(ids("{{ nodes.a.output.items.$string($) }}"), ["a"]);
});

test("outputs read: an expression that may read any node reads all", () => {
  for (const text of ["$string($$)", "$keys($)", "$lookup($$.nodes, input.id)", "$lookup($.nodes, input.id)", "$$.nodes[0]", "$$.*", "*.a", "**.x", "$eval('nodes.a.output')", "($s := $$; $s.nodes.a.output)", "input.list.($$.nodes.*.output)", "nodes.a.output[", "input.x[$$.(nodes).a]"]) {
    assert.equal(ids(`{{ ${text} }}`), "all", text);
  }
});

const edge = (source: string, target: string, sourceHandle = "out") => ({ source, target, sourceHandle, targetHandle: "in" });
const action = (id: string, value?: string) => ({ id, type: "action", data: { nodeKey: "core.echo", version: "1.0.0", inputs: value ? { value: { mode: "expr", value } } : {} } });
const graphOf = (nodes: unknown[], edges: unknown[]): Graph => {
  const { graph, issues } = validateGraph({ nodes: [{ id: "t", type: "trigger", data: {} }, ...nodes], edges });
  assert.deepEqual(issues, []);
  return graph as Graph;
};

const wide = graphOf(
  [
    action("a"),
    action("b"),
    { id: "check", type: "if", data: { join: "and", conditions: [{ left: "{{ nodes.a.output.n }}", op: "gt", right: 1 }] } },
    action("yes"),
    action("no"),
    { id: "one", type: "merge", data: {} },
    { id: "each", type: "for_each", data: { items: "{{ nodes.b.output.list }}", maxItems: 10, concurrency: 2, onItemError: "continue" } },
    action("work", "{{ nodes.each.output.item }}"),
    { id: "all", type: "merge", data: { mode: "gather" } },
    action("last", "{{ nodes.all.output.results }}"),
    { id: "pages", type: "loop", data: { maxRounds: 3, onRoundError: "stop" } },
    action("find"),
    { id: "listed", type: "until", data: { until: "{{ nodes.find.output.last }}", reason: "more", result: "{{ nodes.find.output.files }}" } },
    action("after", "{{ nodes.listed.output.history }}"),
  ],
  [
    edge("t", "a"), edge("a", "b"), edge("b", "check"), edge("check", "yes", "true"), edge("check", "no", "false"), edge("yes", "one"), edge("no", "one"),
    edge("one", "each"), edge("each", "work", "each"), edge("work", "all"), edge("all", "last"),
    edge("last", "pages"), edge("pages", "find", "round"), edge("find", "listed"), edge("listed", "after", "done"), edge("listed", "after", "exhausted"),
  ],
);

test("built-ins: whatever deciding them reads was asked for, at every point of a run", async () => {
  const outer = outerGraph(wide);
  const values: Record<string, unknown> = { a: { n: 2 }, b: { list: [1] }, yes: "y", no: "n", last: 1, after: 2 };
  for (const n of [0, 2]) {
    values.a = { n };
    const state: RunState = { status: new Map([["t", "succeeded" as const]]), taken: new Map() };
    let steps = 0;
    const reads: string[] = [];
    for (; steps < 20; steps++) {
      const asked = builtInNeeds(wide, outer, state);
      const decidedHere = new Set<string>();
      const missing: string[] = [];
      const read = (id: string) => {
        reads.push(id);
        if (!decidedHere.has(id) && !readsOutput(asked.outputs, id)) missing.push(id);
        return { output: values[id] };
      };
      // Writing what a built-in gave makes it known to this step; any other read has to be asked for.
      const watched = (pick: (id: string) => unknown) =>
        Object.defineProperties({}, Object.fromEntries(wide.nodes.map(({ id }) => [id, { enumerable: true, get: () => pick(id), set: () => void decidedHere.add(id) }])));
      const decided = await decideBuiltIns(outer, state, { input: {}, trigger: {}, run: {}, vars: {}, nodes: watched(read) } as never, watched((id) => read(id).output) as Record<string, unknown>,
        (id) => (assert.ok(asked.allRows && asked.every.has("work") && asked.items.has("each"), id), reads.push("work#"), { results: [] }),
        null,
        (id): RoundRecord[] => (assert.ok(asked.allRows && asked.every.has(id), id), reads.push("listed#"), [{ round: 1, met: true, result: [], reason: null }]));
      assert.deepEqual(missing, []);
      if (decided.readyActions.length === 0) break;
      for (const id of decided.readyActions) state.status.set(id, "succeeded");
    }
    assert.equal(state.status.get("after"), "succeeded");
    assert.deepEqual([...new Set(reads)].sort(), ["a", n > 1 ? "yes" : "no", "listed#", "work#"].sort());
  }
});

test("built-ins: outputs of steps far ahead or behind are not asked for", () => {
  const outer = outerGraph(wide);
  const state = (ended: string[]): RunState => ({ status: new Map(ended.map((id) => [id, "succeeded" as const])), taken: new Map() });
  const first = builtInNeeds(wide, outer, state(["t", "a"]));
  assert.deepEqual([first.outputs, first.allRows], [new Set(), false]);
  // The gather is asked for once its For each has ended, not at the steps after it.
  assert.deepEqual([...builtInNeeds(wide, outer, state(["t", "a", "b", "check", "yes", "no", "one", "each"])).every], ["work"]);
  assert.equal(builtInNeeds(wide, outer, state(["t", "a", "b", "check", "yes", "no", "one", "each", "all", "last"])).allRows, false);
});

/** Node runs as Postgres would return them: outputs and inputs the step did not ask for are null. */
function fakeSql(rows: { node_id: string; iteration: number | null; output?: unknown; input?: { items: unknown[] }; status?: string; error?: unknown }[]) {
  const writes: unknown[][] = [];
  const loaded: string[] = [];
  const answer = (query: Query): Row[] => {
    if (/^\s*select r\.workspace_id/.test(query.text)) return [{ workspace_id: "w", workflow_id: "f", input: {}, trigger_data: null, no: 1, env: "production", status: "running", test: null, pins: {}, definition: wide }];
    if (/^\s*select node_id/.test(query.text)) {
      const [all, outputs, own, every, items, , , at, , allRows] = query.values as [boolean, string[], number | null, string[], string[], boolean, string[], number | null, string, boolean];
      return rows
        .filter((row) => allRows || row.iteration === null || row.iteration === own)
        .map((row) => {
          const wanted = ((all || outputs.includes(row.node_id)) && (row.iteration === null || row.iteration === own)) || every.includes(row.node_id);
          if (wanted) loaded.push(row.iteration === null ? row.node_id : `${row.node_id}#${row.iteration}`);
          return { status: "succeeded", error: null, ...row, output: wanted ? (row.output ?? null) : null, input: items.includes(row.node_id) ? (row.input ?? null) : null, item: at === null ? null : (row.input?.items[at] ?? null) };
        });
    }
    writes.push(query.values);
    return [];
  };
  const sql = ((strings: TemplateStringsArray, ...values: unknown[]) => {
    const query = { text: strings.join("?"), values } as unknown as Query;
    return Object.assign(query, { then: (ok: (rows: Row[]) => unknown) => Promise.resolve(answer(query)).then(ok) });
  }) as unknown as Sql;
  sql.transaction = async (queries) => queries.map(answer);
  return { sql, writes, loaded };
}

const before = ["t", "a", "b", "check", "yes", "no", "one"].map((id) => [id, "succeeded"]);

test("a gather loads the output of the node before it for every item, and nothing else", async () => {
  const { sql, writes, loaded } = fakeSql([
    { node_id: "a", iteration: null, output: "big" },
    { node_id: "each", iteration: null, output: { count: 3 }, input: { items: ["x", "y", "z"] }, status: "warning" },
    { node_id: "work", iteration: 0, output: "X" },
    { node_id: "work", iteration: 1, status: "failed", error: { code: "E", message: "no" } },
    { node_id: "work", iteration: 2, output: "Z" },
  ]);
  await runBuiltIns(sql, "run", { status: [...before, ["each", "warning"]], taken: [] } as never, []);
  assert.deepEqual(loaded, ["work#0", "work#1", "work#2"]);
  const output = JSON.parse(writes.flat().find((value) => typeof value === "string" && value.includes("results")) as string);
  assert.deepEqual(output, { results: ["X", null, "Z"], errors: [{ index: 1, item: "y", node: "work", error: { code: "E", message: "no" } }], count: 3 });
});

test("a For each loads what its items read; the end of a Loop loads the records of its Until", async () => {
  const start = fakeSql([{ node_id: "a", iteration: null, output: "big" }, { node_id: "b", iteration: null, output: { list: [1, 2] } }]);
  assert.deepEqual(await startForEach(start.sql, "run", "each", []), { kind: "items", count: 2 });
  assert.deepEqual(start.loaded, ["b"]);

  const end = fakeSql([
    { node_id: "find", iteration: 0, output: "big" },
    { node_id: "listed", iteration: 0, output: { round: 1, met: false, result: 1, reason: "more" } },
    { node_id: "listed", iteration: 1, output: { round: 2, met: true, result: 2, reason: null } },
  ]);
  const result = await endLoop(end.sql, "run", "pages");
  assert.deepEqual(end.loaded, ["listed#0", "listed#1"]);
  assert.deepEqual(result.ends.slice(0, 2), [{ id: "pages", status: "succeeded" }, { id: "find", status: "succeeded" }]);
});

test("a round loads its own outputs and the records before it", async () => {
  const { sql, loaded, writes } = fakeSql([
    { node_id: "a", iteration: null, output: "big" },
    { node_id: "find", iteration: 0, output: { last: false, files: ["old"] } },
    { node_id: "listed", iteration: 0, output: { round: 1, met: false, result: ["old"], reason: "more" } },
    { node_id: "find", iteration: 1, output: { last: false, files: ["new"] } },
  ]);
  assert.deepEqual(await checkRound(sql, "run", "pages", 1), { met: false, next: true });
  assert.deepEqual(loaded, ["listed#0", "find#1"]);
  assert.ok(writes.flat().some((value) => typeof value === "string" && value.includes('"history":[{"round":1') && value.includes('"new"')));
});
