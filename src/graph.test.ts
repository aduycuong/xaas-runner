// Shared with xaas-workflows/lib/workflows/graph.test.ts: keep both copies identical.

import assert from "node:assert/strict";
import { test } from "node:test";
import {
  collectExpressions,
  compare,
  emptyState,
  evaluateIf,
  evaluateSwitch,
  evaluateUntil,
  ExpressionError,
  gatherOutput,
  isItemToken,
  itemStartState,
  loopGraph,
  loopOf,
  mergeOutput,
  outerGraph,
  parseExpression,
  planNext,
  resolveInputs,
  resolveValue,
  roundGraph,
  roundOf,
  roundOutput,
  roundStartState,
  startState,
  templateParts,
  unclosedExpression,
  untilOf,
  untilOutput,
  validateGraph,
  variableNames,
  variableValue,
  type Graph,
  type NodeStatus,
  type RoundRecord,
  type Scope,
} from "./graph";

const action = (id: string, inputs: Record<string, { mode: "fixed" | "expr"; value: unknown }> = {}) => ({
  id,
  type: "action" as const,
  position: { x: 0, y: 0 },
  data: { nodeKey: "core.echo", version: "1.0.0", inputs },
});
const trigger = (id = "t") => ({ id, type: "trigger" as const, data: {} });
const edge = (source: string, target: string, sourceHandle = "out") => ({ source, sourceHandle, target, targetHandle: "in" });

/** trigger → check(if) → true: a, false: b → join(merge) → done */
const branching = (): unknown => ({
  nodes: [
    trigger(),
    { id: "check", type: "if", data: { join: "and", conditions: [{ left: "{{ input.vip }}", op: "equals", right: true }] } },
    action("a", { text: { mode: "expr", value: "{{ input.name }}" } }),
    action("b"),
    { id: "join", type: "merge", data: { mode: "all" } },
    action("done", { first: { mode: "expr", value: "{{ $exists(nodes.join.output.a.echo) ? nodes.join.output.a.echo : \"none\" }}" } }),
  ],
  edges: [edge("t", "check"), edge("check", "a", "true"), edge("check", "b", "false"), edge("a", "join"), edge("b", "join"), edge("join", "done")],
});

const scope: Scope = {
  input: { name: "An", vip: true, tags: ["x", "y"], n: 5 },
  trigger: { body: { who: "hook" }, headers: { "x-event": "push" }, query: {} },
  run: { id: "run_1", no: 7, env: "production" },
  nodes: { a: { output: { items: [{ price: 10 }, { price: 20 }], total: 2 } } },
  vars: { API_BASE: "https://api.example.com", LIMIT: 3, CONFIG: { region: "sg" } },
};

test("validateGraph accepts a good graph and ignores positions", () => {
  const { graph, issues } = validateGraph(branching());
  assert.deepEqual(issues, []);
  assert.equal(graph?.nodes.length, 6);
});

test("validateGraph reports every kind of mistake", () => {
  const messages = (g: unknown) => validateGraph(g).issues.map((i) => i.message);
  const g = branching() as { nodes: unknown[]; edges: unknown[] };

  assert.match(messages({ nodes: [action("a")], edges: [] }).join("|"), /needs a trigger/);
  assert.match(messages({ ...g, nodes: [...g.nodes, action("a")] }).join("|"), /Duplicate node id "a"/);
  assert.match(messages({ ...g, edges: [...g.edges, edge("a", "ghost")] }).join("|"), /unknown node "ghost"/);
  assert.match(messages({ ...g, edges: [...g.edges, edge("check", "done", "maybe")] }).join("|"), /no output "maybe"/);
  assert.match(messages({ ...g, edges: [...g.edges, edge("a", "t")] }).join("|"), /trigger cannot have incoming/);
  assert.match(messages({ ...g, nodes: [...g.nodes, action("lonely")] }).join("|"), /cannot be reached from a trigger/);
  assert.match(messages({ ...g, edges: [...g.edges, edge("done", "a")] }).join("|"), /loop/);
  assert.match(messages({ ...g, edges: g.edges.filter((e) => (e as { source: string }).source !== "b") }).join("|"), /Merge "join" needs at least two/);
});

test("validateGraph checks expressions: syntax, upstream only, vars but no secrets", () => {
  const withInput = (value: string) => ({
    nodes: [trigger(), action("a", { x: { mode: "expr", value } }), action("b")],
    edges: [edge("t", "a"), edge("a", "b")],
  });
  assert.deepEqual(validateGraph(withInput("{{ input.x }}")).issues, []);
  assert.match(validateGraph(withInput("{{ nodes.b.output.y }}")).issues[0].message, /does not come before/);
  assert.match(validateGraph(withInput("{{ nodes.ghost.output.y }}")).issues[0].message, /unknown node "ghost"/);
  assert.match(validateGraph(withInput("{{ secrets.KEY }}")).issues[0].message, /is not an expression/);
  assert.deepEqual(validateGraph(withInput("{{ vars.API_BASE & input.path }}")).issues, []);
  assert.match(validateGraph(withInput("{{ vars }}")).issues[0].message, /vars.<NAME>/);
  assert.match(validateGraph(withInput("{{ nodes.b.y }}")).issues[0].message, /nodes.<id>.output/);
  assert.match(validateGraph(withInput("{{ foo.bar }}")).issues[0].message, /Unknown source/);
  // An expression that does not close (here a regex with no end) would be used as text: reported, not passed.
  assert.match(validateGraph(withInput("{{ $match(input.x, /it's }}")).issues[0].message, /not a complete expression/);
  assert.match(validateGraph(withInput("Total: {{ input.x ")).issues[0].message, /not a complete expression/);
  assert.deepEqual(validateGraph(withInput("{{ $match(input.x, /[\"'\\{]/) }}")).issues, []);
});

test("item tokens ($item, $index) stay as written: not evaluated, not checked", async () => {
  assert.equal(isItemToken(" $item.name "), true);
  assert.equal(isItemToken("$index"), true);
  assert.equal(isItemToken("$item"), true);
  assert.equal(isItemToken("$items.x"), false);
  assert.equal(isItemToken("$indexOf(x)"), false);
  assert.equal(isItemToken("input.item"), false);
  assert.equal(isItemToken("$count($item)"), false);
  assert.equal(await resolveValue("{{ $item.name }}", scope), "{{ $item.name }}");
  assert.equal(await resolveValue(" {{$index}} ", scope), " {{$index}} ");
  assert.equal(await resolveValue("Row {{ $index }}: {{ $item.sku }} for {{ input.name }}", scope), "Row {{ $index }}: {{ $item.sku }} for An");
  assert.deepEqual(await resolveValue({ blocks: [{ text: "{{ $item.x }}", n: "{{ input.n }}" }] }, scope), { blocks: [{ text: "{{ $item.x }}", n: 5 }] });
  assert.deepEqual(collectExpressions(["{{ $item.a }} {{ input.x }}", "{{ $index }}"]), [" input.x "]);
  const withInput = (value: string) => ({
    nodes: [trigger(), action("a", { x: { mode: "expr", value } })],
    edges: [edge("t", "a")],
  });
  assert.deepEqual(validateGraph(withInput("{{ $item.name }} / {{ $index }}")).issues, []);
  assert.deepEqual(variableNames("{{ $item.vars }} {{ vars.A }}"), ["A"]);
});

test("validateGraph: schema errors and the unsupported merge mode", () => {
  assert.equal(validateGraph({ nodes: [] }).graph, null);
  assert.equal(validateGraph({ nodes: [{ id: "bad id", type: "trigger", data: {} }] }).graph, null);
  const first = { nodes: [trigger(), action("a"), action("b"), { id: "m", type: "merge", data: { mode: "first" } }], edges: [edge("t", "a"), edge("t", "b"), edge("a", "m"), edge("b", "m")] };
  assert.match(validateGraph(first).issues[0].message, /not supported yet/);
});

test("validateGraph: a disabled node cannot be published", () => {
  const node = { ...action("a"), data: { ...action("a").data, disabled: true } };
  assert.match(validateGraph({ nodes: [trigger(), node], edges: [edge("t", "a")] }).issues[0].message, /is disabled/);
});

test("expressions: paths, arrays, whole vs part", async () => {
  assert.equal(await resolveValue("{{ input.name }}", scope), "An");
  assert.equal(await resolveValue("{{ trigger.body.who }}", scope), "hook");
  assert.equal(await resolveValue("{{ trigger.headers.`x-event` }}", scope), "push");
  assert.equal(await resolveValue("{{ trigger.name }}", scope, "lenient"), undefined); // the raw call is not the input
  assert.equal(await resolveValue("{{ nodes.a.output.items[1].price }}", scope), 20);
  assert.deepEqual(await resolveValue("{{ input.tags }}", scope), ["x", "y"]);
  assert.equal(await resolveValue("{{ run.no }}", scope), 7);
  assert.equal(await resolveValue("Hi {{ input.name }}, #{{ run.no }}", scope), "Hi An, #7");
  assert.deepEqual(await resolveValue({ a: ["{{ input.n }}"], b: 1 }, scope), { a: [5], b: 1 });
});

test("expressions: workspace variables", async () => {
  assert.equal(await resolveValue("{{ vars.API_BASE }}/users", scope), "https://api.example.com/users");
  assert.equal(await resolveValue("{{ vars.LIMIT * 2 }}", scope), 6);
  assert.equal(await resolveValue("{{ vars.CONFIG.region }}", scope), "sg");
  await assert.rejects(resolveValue("{{ vars.MISSING }}", scope), /has no value/);
  assert.equal(await resolveValue("{{ vars.MISSING }}", scope, "optional"), undefined);
  assert.deepEqual(variableNames({ a: "{{ vars.B & vars.A }}", b: ["{{ vars.A.x }}", "{{ input.x }}", "{{ bad &"], c: 1 }), ["A", "B"]);
  assert.equal(variableValue("number", "30"), 30);
  assert.equal(variableValue("number", "x"), undefined);
  assert.equal(variableValue("boolean", "false"), false);
  assert.deepEqual(variableValue("json", '{"a":1}'), { a: 1 });
  assert.equal(variableValue("string", "30"), "30");
});

test("expressions are JSONata: concatenation, conditions, functions, constructors", async () => {
  assert.equal(await resolveValue('{{ "Hi " & input.name & (input.n > 3 ? "!" : ".") }}', scope), "Hi An!");
  assert.equal(await resolveValue("{{ $count(nodes.a.output.items) }}", scope), 2);
  assert.equal(await resolveValue("{{ $sum(nodes.a.output.items.price) }}", scope), 30);
  assert.equal(await resolveValue('{{ $number("42") + 1 }}', scope), 43);
  assert.equal(await resolveValue('{{ $exists(input.nope) ? input.nope : "n/a" }}', scope), "n/a");
  assert.deepEqual(await resolveValue('{{ {"who": input.name, "tags": $join(input.tags, ",")} }}', scope), { who: "An", tags: "x,y" });
  assert.deepEqual(await resolveValue("{{ nodes.a.output.items[price > 15].price }}", scope), 20);
  assert.equal(await resolveValue('Total: {{ $string($sum(nodes.a.output.items.price)) & " VND" }}', scope), "Total: 30 VND");
});

test("expressions: a group of many keys is not mistaken for deep nesting; deep recursion still stops", async () => {
  // JSONata evaluates group values in parallel: 1,000 keys keep about 1,000 steps open side by side.
  const items = Array.from({ length: 1_000 }, (_, i) => ({ id: `k${i}`, n: i }));
  const index = (await resolveValue("{{ input.items{id: n} }}", { ...scope, input: { items } })) as Record<string, number>;
  assert.equal(Object.keys(index).length, 1_000);
  assert.equal(index.k999, 999);
  await assert.rejects(resolveValue("{{ ($f := function($n) { $f($n + 1) + 1 }; $f(0)) }}", scope), /open at once/);
});

test("expressions: syntax and evaluation errors, and what an expression reads", async () => {
  assert.throws(() => parseExpression("input.name &"), /cannot be read/);
  assert.throws(() => parseExpression('input.nope | default("n/a")'), /cannot be read/);
  assert.throws(() => parseExpression("trigger.headers.x-event"), /Unknown source "event"/);
  await assert.rejects(resolveValue('{{ $number("abc") }}', scope), /failed/);
  await assert.rejects(resolveValue('{{ ($f := function($x) { $f($x) }; $f(1)) }}', scope), /steps|open at once|failed/);
  assert.deepEqual(parseExpression('$join(nodes.a.output.items[price > 1].name, ", ") & input.who'), [
    { root: "nodes", segments: ["a", "output", "items"] },
    { root: "input", segments: ["who"] },
  ]);
  assert.deepEqual(parseExpression("nodes.`my-node`.output.items[0].id"), [{ root: "nodes", segments: ["my-node", "output", "items", 0, "id"] }]);
  assert.deepEqual(templateParts('a {{ {"x": {"y": 1}} }} b {{ "}}" }}'), [
    { kind: "text", text: "a " },
    { kind: "expr", source: ' {"x": {"y": 1}} ' },
    { kind: "text", text: " b " },
    { kind: "expr", source: ' "}}" ' },
  ]);
});

test("templateParts: regex literals, comments and division", async () => {
  const exprs = (text: string) => templateParts(text).filter((p) => p.kind === "expr").map((p) => (p as { source: string }).source.trim());
  // Quotes and braces inside a regex are pattern characters, not strings or blocks.
  assert.deepEqual(exprs("{{ $match(input.message, /https?:\\/\\/[^\\s<>\"']+/).match }}"), ["$match(input.message, /https?:\\/\\/[^\\s<>\"']+/).match"]);
  assert.deepEqual(templateParts("{{ $match(x, /it's/) }} and {{ y }}"), [
    { kind: "expr", source: " $match(x, /it's/) " },
    { kind: "text", text: " and " },
    { kind: "expr", source: " y " },
  ]);
  assert.deepEqual(exprs("{{ $contains(x, /[\\{]/) }} {{ y }}"), ["$contains(x, /[\\{]/)", "y"]);
  assert.deepEqual(exprs("{{ $contains(x, /[/]/) }}"), ["$contains(x, /[/]/)"]);
  // Like JSONata, an unescaped "(", "[" or "{" in a regex needs its closer: "/[{]/" does not end (JSONata: S0302).
  assert.equal(unclosedExpression("{{ $contains(x, /[{]/) }} {{ y }}"), "{{ $contains(x, /[{]/) }} {{ y }}");
  assert.deepEqual(exprs("{{ $replace(x, /\\}\\}/i, '') }}"), ["$replace(x, /\\}\\}/i, '')"]);
  assert.deepEqual(exprs("{{ x ~> $match(/a\\/'b/m) }}"), ["x ~> $match(/a\\/'b/m)"]);
  assert.deepEqual(exprs("{{ a and /'/ }}"), ["a and /'/"]);
  // After an operand a slash divides.
  assert.deepEqual(exprs("{{ a / b }}"), ["a / b"]);
  assert.deepEqual(templateParts("{{ x / 2 }} and {{ y }}"), [
    { kind: "expr", source: " x / 2 " },
    { kind: "text", text: " and " },
    { kind: "expr", source: " y " },
  ]);
  assert.deepEqual(exprs("{{ (a + 1) / 2 }} {{ $sum(xs) / $count(xs) }} {{ a[0] / \"x\".length }} {{ y }}"), ["(a + 1) / 2", "$sum(xs) / $count(xs)", 'a[0] / "x".length', "y"]);
  // Comments are skipped, quotes in them included.
  assert.deepEqual(exprs("{{ /* it's */ x }} {{ y }}"), ["/* it's */ x", "y"]);
  const mail = { ...scope, input: { message: 'see https://a.test/inv.pdf" now' } };
  assert.equal(await resolveValue("{{ $match(input.message, /https?:\\/\\/[^\\s<>\"']+/).match }}", mail), "https://a.test/inv.pdf");
  assert.equal(await resolveValue("{{ 10 / 4 }} and {{ $uppercase('x') }}", mail), "2.5 and X");
  // A `{{` that does not close stays text, and is found.
  assert.deepEqual(templateParts("{{ $match(x, /it's }}"), [{ kind: "text", text: "{{ $match(x, /it's }}" }]);
  assert.equal(unclosedExpression({ a: ["ok {{ x }}", "{{ 'open }}"] }), "{{ 'open }}");
  assert.equal(unclosedExpression("{{ x }} and {{ y }}"), null);
  assert.equal(unclosedExpression(42), null);
});

test("expressions: a missing value is an error in required inputs, undefined in optional ones and in conditions", async () => {
  await assert.rejects(resolveValue("{{ input.nope }}", scope), ExpressionError);
  await assert.rejects(resolveValue("{{ nodes.zzz.output.x }}", scope), ExpressionError);
  await assert.rejects(resolveValue("{{ secrets.K }}", scope), /is not an expression/);
  assert.equal(await resolveValue("{{ input.nope }}", scope, "lenient"), undefined);
  assert.equal(await resolveValue('{{ $number("abc") }}', scope, "lenient"), undefined);
  // Optional: a path that finds nothing is undefined, anywhere; a failed evaluation is still an error.
  assert.equal(await resolveValue("{{ input.nope }}", scope, "optional"), undefined);
  assert.equal(await resolveValue("{{ nodes.skipped.output.x }}", scope, "optional"), undefined);
  assert.equal(await resolveValue("Re: {{ input.nope }}", scope, "optional"), "Re: ");
  assert.deepEqual(await resolveValue({ a: "{{ input.nope }}", b: ["{{ input.nope }}", 1] }, scope, "optional"), { a: undefined, b: [undefined, 1] });
  await assert.rejects(resolveValue('{{ $number("abc") }}', scope, "optional"), /failed/);
  await assert.rejects(resolveValue("{{ secrets.K }}", scope, "optional"), /is not an expression/);
  await assert.rejects(resolveInputs({ x: { mode: "expr", value: "{{ input.nope }}" } }, scope), /Input "x"/);
  await assert.rejects(resolveInputs({ x: { mode: "expr", value: "Re: {{ input.nope }}" } }, scope, ["x"]), /Input "x"/);
  assert.deepEqual(await resolveInputs({ x: { mode: "expr", value: "{{ input.nope }}" }, y: { mode: "expr", value: "{{ input.name }}" } }, scope, ["y"]), { x: undefined, y: "An" });
  assert.deepEqual(await resolveInputs({ x: { mode: "fixed", value: "{{ not an expression }}" } }, scope), { x: "{{ not an expression }}" });
  assert.deepEqual(collectExpressions({ a: "{{ input.a }} {{ run.id }}", b: [1, "{{ nodes.x.output.y }}"] }), [" input.a ", " run.id ", " nodes.x.output.y "]);
});

test("compare: every operator", () => {
  assert.equal(compare("equals", { a: 1 }, { a: 1 }), true);
  assert.equal(compare("not_equals", 1, 2), true);
  assert.equal(compare("gt", 5, 3), true);
  assert.equal(compare("gte", 3, 3), true);
  assert.equal(compare("lt", "a", "b"), true);
  assert.equal(compare("lte", 4, 3), false);
  assert.equal(compare("gt", "5", 3), false);
  assert.equal(compare("contains", "hello", "ell"), true);
  assert.equal(compare("contains", ["a", { k: 1 }], { k: 1 }), true);
  assert.equal(compare("starts_with", "mailinator.com", "mail"), true);
  assert.equal(compare("ends_with", "a@mailinator.com", "@mailinator.com"), true);
  assert.equal(compare("is_empty", undefined, undefined), true);
  assert.equal(compare("is_empty", [], undefined), true);
  assert.equal(compare("is_not_empty", "x", undefined), true);
  assert.equal(compare("equals", undefined, 1), false);
});

test("evaluateIf: and / or, and a missing value counts as empty", async () => {
  const node = (join: "and" | "or") => ({
    id: "i", type: "if" as const,
    data: { join, conditions: [{ left: "{{ input.n }}", op: "gt" as const, right: 3 }, { left: "{{ input.name }}", op: "equals" as const, right: "Bo" }] },
  });
  assert.equal(await evaluateIf(node("and"), scope), "false");
  assert.equal(await evaluateIf(node("or"), scope), "true");
  const empty = { id: "i", type: "if" as const, data: { join: "and" as const, conditions: [{ left: "{{ input.nope }}", op: "is_empty" as const }] } };
  assert.equal(await evaluateIf(empty, scope), "true");
});

test("evaluateSwitch: first match, default, or nothing", async () => {
  const node = (fallback: boolean) => ({
    id: "s", type: "switch" as const,
    data: { value: "{{ input.n }}", cases: [{ id: "hot", op: "gte" as const, right: 80 }, { id: "warm", op: "gte" as const, right: 5 }, { id: "also", op: "gte" as const, right: 1 }], fallback },
  });
  assert.equal(await evaluateSwitch(node(true), scope), "warm");
  assert.equal(await evaluateSwitch(node(true), { ...scope, input: { n: 0 } }), "default");
  assert.equal(await evaluateSwitch(node(false), { ...scope, input: { n: 0 } }), null);
});

/** Runs a graph with a fake executor: every action succeeds unless listed in `fail`. Returns statuses in order. */
async function simulate(raw: unknown, trig: unknown, options: { fail?: string[] } = {}) {
  const { graph, issues } = validateGraph(raw);
  assert.deepEqual(issues, []);
  const g = graph as Graph;
  const state = startState(g);
  const outputs: Record<string, unknown> = {};
  const ran: string[] = [];
  const waves: string[][] = [];
  const scopeNow = (): Scope => ({ input: trig, trigger: {}, run: { id: "r", no: 1, env: "production" }, nodes: Object.fromEntries(Object.entries(outputs).map(([k, v]) => [k, { output: v }])), vars: {} });
  for (let guard = 0; guard < 50; guard++) {
    const { ready } = planNext(g, state);
    if (ready.length === 0) break;
    waves.push([...ready].sort());
    for (const id of ready) {
      const node = g.nodes.find((n) => n.id === id)!;
      let status: NodeStatus = "succeeded";
      if (node.type === "if") state.taken.set(id, await evaluateIf(node, scopeNow()));
      else if (node.type === "switch") state.taken.set(id, await evaluateSwitch(node, scopeNow()));
      else if (node.type === "merge") outputs[id] = mergeOutput(id, g, state, outputs);
      else if (node.type === "action") {
        if (options.fail?.includes(id)) status = "failed";
        else outputs[id] = { echo: await resolveInputs(node.data.inputs, scopeNow()) };
      }
      state.status.set(id, status);
      ran.push(id);
    }
    if ([...state.status.values()].includes("failed")) break;
  }
  return { state, outputs, ran, waves, status: Object.fromEntries(state.status) };
}

test("run: the true branch runs, the false branch is skipped, merge still runs", async () => {
  const r = await simulate(branching(), { name: "An", vip: true });
  assert.deepEqual(r.status, { t: "succeeded", check: "succeeded", a: "succeeded", b: "skipped", join: "succeeded", done: "succeeded" });
  assert.deepEqual(r.outputs.join, { a: { echo: { text: "An" } } });
  assert.deepEqual((r.outputs.done as { echo: unknown }).echo, { first: { text: "An" } });
});

test("run: the false branch runs when the condition fails", async () => {
  const r = await simulate(branching(), { name: "An", vip: false });
  assert.equal(r.status.a, "skipped");
  assert.equal(r.status.b, "succeeded");
  assert.deepEqual(r.outputs.join, { b: { echo: {} } });
});

test("run: parallel branches are one wave and merge waits for both", async () => {
  const g = {
    nodes: [trigger(), action("a"), action("b"), action("c"), { id: "m", type: "merge", data: { mode: "all" } }, action("z")],
    edges: [edge("t", "a"), edge("a", "b"), edge("a", "c"), edge("b", "m"), edge("c", "m"), edge("m", "z")],
  };
  const r = await simulate(g, {});
  assert.deepEqual(r.waves, [["a"], ["b", "c"], ["m"], ["z"]]);
  assert.deepEqual(Object.keys(r.outputs.m as object).sort(), ["b", "c"]);
});

test("run: switch takes the matching case; nodes after other cases are skipped", async () => {
  const g = {
    nodes: [
      trigger(),
      { id: "tier", type: "switch", data: { value: "{{ input.score }}", cases: [{ id: "hot", op: "gte", right: 80 }, { id: "warm", op: "gte", right: 40 }], fallback: true } },
      action("hotNode"), action("warmNode"), action("coldNode"),
    ],
    edges: [edge("t", "tier"), edge("tier", "hotNode", "hot"), edge("tier", "warmNode", "warm"), edge("tier", "coldNode", "default")],
  };
  assert.deepEqual((await simulate(g, { score: 50 })).status, { t: "succeeded", tier: "succeeded", hotNode: "skipped", warmNode: "succeeded", coldNode: "skipped" });
  assert.equal((await simulate(g, { score: 5 })).status.coldNode, "succeeded");
});

test("run: a switch with no match and no default skips everything below it", async () => {
  const g = {
    nodes: [trigger(), { id: "s", type: "switch", data: { value: "{{ input.x }}", cases: [{ id: "one", op: "equals", right: 1 }], fallback: false } }, action("a"), action("after")],
    edges: [edge("t", "s"), edge("s", "a", "one"), edge("a", "after")],
  };
  const r = await simulate(g, { x: 2 });
  assert.deepEqual(r.status, { t: "succeeded", s: "succeeded", a: "skipped", after: "skipped" });
});

test("run: a failed node stops scheduling; every trigger node starts the run", async () => {
  const r = await simulate(branching(), { name: "An", vip: true }, { fail: ["a"] });
  assert.equal(r.status.a, "failed");
  assert.equal(r.status.done, undefined);

  const g = {
    // An older graph with two trigger nodes (one still carrying the dropped `triggerId`): both start.
    nodes: [{ id: "t1", type: "trigger", data: { triggerId: "11111111-1111-4111-8111-111111111111" } }, { id: "t2", type: "trigger", data: {} }, action("a"), action("b")],
    edges: [edge("t1", "a"), edge("t2", "b")],
  };
  assert.deepEqual((await simulate(g, {})).status, { t1: "succeeded", t2: "succeeded", a: "succeeded", b: "succeeded" });
});

test("planNext does nothing for a node that already ended", () => {
  const { graph } = validateGraph({ nodes: [trigger(), action("a")], edges: [edge("t", "a")] });
  const state = startState(graph as Graph);
  assert.deepEqual(planNext(graph as Graph, state).ready, ["a"]);
  state.status.set("a", "succeeded");
  assert.deepEqual(planNext(graph as Graph, state).ready, []);
  assert.equal(emptyState().status.size, 0);
});

// ---------------------------------------------------------------------------
// For each
// ---------------------------------------------------------------------------

/** trigger → list → each(for_each) → fetch → diff → gather(merge gather) → alert */
const looping = (extra: { items?: unknown; onItemError?: "stop" | "continue" } = {}): unknown => ({
  nodes: [
    trigger(),
    action("list"),
    { id: "each", type: "for_each", data: { items: extra.items ?? "{{ input.urls }}", concurrency: 2, onItemError: extra.onItemError ?? "continue" } },
    action("fetch", { url: { mode: "expr", value: "{{ nodes.each.output.item }}" }, i: { mode: "expr", value: "{{ nodes.each.output.index }}" } }),
    action("diff", { page: { mode: "expr", value: "{{ nodes.fetch.output.echo.url }}" } }),
    { id: "gather", type: "merge", data: { mode: "gather" } },
    action("alert", { all: { mode: "expr", value: "{{ nodes.gather.output.results }}" } }),
  ],
  edges: [edge("t", "list"), edge("list", "each"), edge("each", "fetch", "each"), edge("fetch", "diff"), edge("diff", "gather"), edge("gather", "alert")],
});

test("for each: the loop, the outer graph and the item graph", () => {
  const { graph, issues } = validateGraph(looping());
  assert.deepEqual(issues, []);
  const g = graph as Graph;
  assert.deepEqual(Object.fromEntries(loopOf(g)), { fetch: "each", diff: "each" });
  const outer = outerGraph(g);
  assert.deepEqual(outer.nodes.map((n) => n.id), ["t", "list", "each", "gather", "alert"]);
  assert.deepEqual(outer.edges.map((e) => `${e.source}:${e.sourceHandle}>${e.target}`), ["t:out>list", "list:out>each", "each:out>gather", "gather:out>alert"]);
  const inner = loopGraph(g, "each");
  assert.deepEqual(inner.nodes.map((n) => n.id), ["each", "fetch", "diff"]);
  assert.deepEqual(planNext(inner, itemStartState("each")).ready, ["fetch"]);
  assert.deepEqual(planNext(outer, startState(outer)).ready, ["list"]);
  // Without a gather the loop runs to the end.
  const open = { nodes: [trigger(), { id: "each", type: "for_each", data: { items: [1] } }, action("a"), action("b")], edges: [edge("t", "each"), edge("each", "a", "each"), edge("a", "b")] };
  assert.deepEqual(validateGraph(open).issues, []);
  assert.deepEqual(Object.fromEntries(loopOf(validateGraph(open).graph as Graph)), { a: "each", b: "each" });
});

test("for each: validation", () => {
  const messages = (raw: unknown) => validateGraph(raw).issues.map((i) => i.message).join("\n");
  const base = looping() as { nodes: { id: string; type: string; data: Record<string, unknown> }[]; edges: ReturnType<typeof edge>[] };
  // An edge into the loop from outside.
  assert.match(messages({ ...base, edges: [...base.edges, edge("list", "diff")] }), /can only get edges from that For each and its per-item branch/);
  // Reading a loop node after the gather.
  const late = { ...base, nodes: base.nodes.map((n) => (n.id === "alert" ? action("alert", { x: { mode: "expr", value: "{{ nodes.diff.output }}" } }) : n)) };
  assert.match(messages(late), /runs once per item: read its results from the Merge/);
  // A gather fed from outside a loop, or by two edges.
  const lone = { nodes: [trigger(), action("a"), { id: "g", type: "merge", data: { mode: "gather" } }], edges: [edge("t", "a"), edge("a", "g")] };
  assert.match(messages(lone), /gathers items/);
  assert.match(messages({ ...base, edges: [...base.edges, edge("fetch", "gather")] }), /gathers items/);
  // Nested loops.
  const nested = {
    nodes: [trigger(), { id: "outer", type: "for_each", data: { items: [1] } }, { id: "inner", type: "for_each", data: { items: [2] } }, action("a")],
    edges: [edge("t", "outer"), edge("outer", "inner", "each"), edge("inner", "a", "each")],
  };
  assert.match(messages(nested), /inside a For each is not supported/);
  // Settings are checked by the schema.
  assert.equal(validateGraph({ nodes: [trigger(), { id: "e", type: "for_each", data: { items: [], concurrency: 50 } }], edges: [edge("t", "e")] }).graph, null);
});

test("run: for each runs the loop once per item and the gather collects them in order", async () => {
  const { graph } = validateGraph(looping());
  const g = graph as Graph;
  const urls = ["u0", "u1", "u2"];
  const outer = outerGraph(g);
  const state = startState(outer);
  const outputs: Record<string, unknown> = {};
  const scopeOf = (nodes: Record<string, unknown>): Scope => ({ input: { urls }, trigger: {}, run: { id: "r", no: 1, env: "production" }, nodes: Object.fromEntries(Object.entries(nodes).map(([k, v]) => [k, { output: v }])), vars: {} });
  const perItem: Record<string, unknown>[] = [];
  for (let guard = 0; guard < 20; guard++) {
    const { ready } = planNext(outer, state);
    if (ready.length === 0) break;
    for (const id of ready) {
      const node = g.nodes.find((n) => n.id === id)!;
      if (node.type === "for_each") {
        const items = (await resolveValue(node.data.items, scopeOf(outputs), "strict")) as unknown[];
        for (const [index, item] of items.entries()) {
          const inner = loopGraph(g, id);
          const itemState = itemStartState(id);
          const mine: Record<string, unknown> = { [id]: { item, index } };
          perItem[index] = mine;
          for (let k = 0; k < 10; k++) {
            const next = planNext(inner, itemState).ready;
            if (!next.length) break;
            for (const n of next) {
              const a = g.nodes.find((x) => x.id === n)!;
              if (a.type === "action") mine[n] = { echo: await resolveInputs(a.data.inputs, scopeOf({ ...outputs, ...mine })) };
              itemState.status.set(n, item === "u1" && n === "fetch" ? "failed" : "succeeded");
            }
          }
        }
      } else if (node.type === "merge") {
        outputs[id] = gatherOutput(perItem.map((mine, index) => (index === 1 ? null : mine.diff)), [{ index: 1, item: "u1", node: "fetch", error: { code: "X", message: "x" } }]);
      } else if (node.type === "action") outputs[id] = { echo: await resolveInputs(node.data.inputs, scopeOf(outputs)) };
      state.status.set(id, "succeeded");
    }
  }
  assert.deepEqual((perItem[2].fetch as { echo: unknown }).echo, { url: "u2", i: 2 });
  assert.equal(perItem[1].diff, undefined, "the failed item stops at fetch");
  const gathered = outputs.gather as { results: unknown[]; count: number };
  assert.equal(gathered.count, 3);
  assert.deepEqual(gathered.results[0], { echo: { page: "u0" } });
  assert.equal(gathered.results[1], null);
  assert.deepEqual((outputs.alert as { echo: { all: unknown[] } }).echo.all.length, 3);
});

const posting = (extra: { onRoundError?: string; maxRounds?: number } = {}) => ({
  nodes: [
    trigger(),
    action("load"),
    { id: "loop", type: "loop", data: { maxRounds: extra.maxRounds ?? 3, onRoundError: extra.onRoundError ?? "stop" } },
    action("write", { why: { mode: "expr", value: '{{ nodes.loop.output.previous ? nodes.loop.output.previous.reason : "first" }}' }, round: { mode: "expr", value: "{{ nodes.loop.output.round }}" } }),
    action("review", { text: { mode: "expr", value: "{{ nodes.write.output.echo.round }}" } }),
    { id: "until", type: "until", data: { until: "{{ nodes.review.output.echo.text >= 2 }}", reason: '{{ "round " & nodes.loop.output.round & " too early" }}', result: "{{ nodes.write.output.echo.round }}" } },
    action("publish", { text: { mode: "expr", value: "{{ nodes.until.output.result }}" } }),
    action("editor", { all: { mode: "expr", value: "{{ nodes.until.output.history }}" } }),
  ],
  edges: [edge("t", "load"), edge("load", "loop"), edge("loop", "write", "round"), edge("write", "review"), edge("review", "until"), edge("until", "publish", "done"), edge("until", "editor", "exhausted")],
});

test("loop until: the round, the outer graph and the round graph", () => {
  const { graph, issues } = validateGraph(posting());
  assert.deepEqual(issues, []);
  const g = graph as Graph;
  assert.deepEqual(Object.fromEntries(roundOf(g)), { write: "loop", review: "loop" });
  assert.equal(untilOf(g, "loop"), "until");
  const outer = outerGraph(g);
  assert.deepEqual(outer.nodes.map((n) => n.id), ["t", "load", "loop", "until", "publish", "editor"]);
  assert.deepEqual(outer.edges.map((e) => `${e.source}:${e.sourceHandle}>${e.target}`), ["t:out>load", "load:out>loop", "loop:out>until", "until:done>publish", "until:exhausted>editor"]);
  const inner = roundGraph(g, "loop");
  assert.deepEqual(inner.nodes.map((n) => n.id), ["loop", "write", "review"]);
  assert.deepEqual(planNext(inner, roundStartState("loop")).ready, ["write"]);
  // The Until branches like an if: only the handle it took runs.
  const state = startState(outer);
  for (const id of ["load", "loop", "until"]) state.status.set(id, "succeeded");
  state.taken.set("until", "exhausted");
  assert.deepEqual(planNext(outer, state), { ready: ["editor"], skipped: ["publish"] });
});

test("loop until: validation", () => {
  const messages = (raw: unknown) => validateGraph(raw).issues.map((i) => i.message).join("\n");
  const base = posting() as { nodes: { id: string; type: string; data: Record<string, unknown> }[]; edges: ReturnType<typeof edge>[] };
  // A Loop without an Until.
  const open = { nodes: base.nodes.filter((n) => n.id !== "until" && n.id !== "publish" && n.id !== "editor"), edges: base.edges.slice(0, 4) };
  assert.match(messages(open), /needs an Until/);
  // An Until with no check, or fed from outside a round.
  assert.match(messages({ ...base, nodes: base.nodes.map((n) => (n.id === "until" ? { ...n, data: { ...n.data, until: "" } } : n)) }), /needs a check/);
  const lone = { nodes: [trigger(), action("a"), { id: "u", type: "until", data: { until: true } }], edges: [edge("t", "a"), edge("a", "u")] };
  assert.match(messages(lone), /exactly one incoming edge, from a node of the Loop's round/);
  // An edge into the round from outside.
  assert.match(messages({ ...base, edges: [...base.edges, edge("load", "review")] }), /once per round of "loop": it can only get edges/);
  // Reading a node of the round after the loop; the Until reads it.
  const late = { ...base, nodes: base.nodes.map((n) => (n.id === "publish" ? action("publish", { x: { mode: "expr", value: "{{ nodes.write.output }}" } }) : n)) };
  assert.match(messages(late), /runs once per round: read the last round from the Until/);
  // A Loop inside a round, and inside a For each.
  const nested = {
    nodes: [trigger(), { id: "outer", type: "loop", data: {} }, { id: "inner", type: "loop", data: {} }, action("a"), { id: "u1", type: "until", data: { until: true } }],
    edges: [edge("t", "outer"), edge("outer", "inner", "round"), edge("inner", "a", "round"), edge("a", "u1")],
  };
  assert.match(messages(nested), /a For each or Loop inside a Loop is not supported/);
  const inEach = {
    nodes: [trigger(), { id: "each", type: "for_each", data: { items: [1] } }, { id: "lp", type: "loop", data: {} }, action("a"), { id: "u", type: "until", data: { until: true } }],
    edges: [edge("t", "each"), edge("each", "lp", "each"), edge("lp", "a", "round"), edge("a", "u")],
  };
  assert.match(messages(inEach), /a Loop inside a For each is not supported/);
  // Settings are checked by the schema.
  assert.equal(validateGraph({ ...base, nodes: base.nodes.map((n) => (n.id === "loop" ? { ...n, data: { maxRounds: 50 } } : n)) }).graph, null);
});

test("run: loop until runs rounds one after another, each reading why the one before was not met", async () => {
  const { graph } = validateGraph(posting());
  const g = graph as Graph;
  const scopeOf = (nodes: Record<string, unknown>): Scope => ({ input: {}, trigger: {}, run: { id: "r", no: 1, env: "production" }, nodes: Object.fromEntries(Object.entries(nodes).map(([k, v]) => [k, { output: v }])), vars: {} });
  const until = g.nodes.find((n) => n.id === "until")! as Extract<Graph["nodes"][number], { type: "until" }>;
  const history: RoundRecord[] = [];
  const rounds: Record<string, unknown>[] = [];
  for (let r = 1; r <= 3; r++) {
    const mine: Record<string, unknown> = { loop: roundOutput(r, history) };
    const state = roundStartState("loop");
    const inner = roundGraph(g, "loop");
    for (let k = 0; k < 10; k++) {
      const next = planNext(inner, state).ready;
      if (!next.length) break;
      for (const id of next) {
        const a = g.nodes.find((x) => x.id === id)!;
        if (a.type === "action") mine[id] = { echo: await resolveInputs(a.data.inputs, scopeOf(mine)) };
        state.status.set(id, "succeeded");
      }
    }
    rounds.push(mine);
    const record = await evaluateUntil(until, r, scopeOf(mine));
    history.push(record);
    if (record.met) break;
  }
  assert.equal(history.length, 2, "met in round 2");
  assert.deepEqual(history[0], { round: 1, met: false, result: 1, reason: "round 1 too early" });
  assert.deepEqual(history[1], { round: 2, met: true, result: 2, reason: null });
  assert.deepEqual((rounds[1].write as { echo: unknown }).echo, { why: "round 1 too early", round: 2 }, "round 2 reads why round 1 was not met");
  assert.deepEqual(roundOutput(1, history), { round: 1, previous: null, history: [] });
  assert.deepEqual(untilOutput(history), { met: true, rounds: 2, result: 2, history });
  assert.deepEqual(untilOutput([]), { met: false, rounds: 0, result: null, history: [] });
});

test("validateGraph: a cycle points to Loop until", () => {
  const issues = validateGraph({ nodes: [trigger(), action("a"), action("b")], edges: [edge("t", "a"), edge("a", "b"), edge("b", "a")] }).issues;
  assert.ok(issues.some((issue) => /cycle through "a", "b".*Loop until/.test(issue.message)), JSON.stringify(issues));
});

test("a switch case may be named like the output of a For each or a Loop", async () => {
  const g = validateGraph({
    nodes: [
      trigger(),
      { id: "pick", type: "switch", data: { value: "{{ input.mode }}", cases: [{ id: "each", op: "equals", right: "each" }, { id: "round", op: "equals", right: "round" }], fallback: false } },
      action("a"), action("a2"), action("b"),
    ],
    edges: [edge("t", "pick"), edge("pick", "a", "each"), edge("a", "a2"), edge("pick", "b", "round")],
  });
  assert.deepEqual(g.issues, []);
  const graph = g.graph as Graph;
  assert.equal(loopOf(graph).size + roundOf(graph).size, 0);
  const outer = outerGraph(graph);
  assert.equal(outer.edges.length, 4);
  assert.deepEqual((await simulate(outer, { mode: "each" })).status, { t: "succeeded", pick: "succeeded", a: "succeeded", a2: "succeeded", b: "skipped" });
  assert.deepEqual((await simulate(outer, { mode: "round" })).status, { t: "succeeded", pick: "succeeded", a: "skipped", a2: "skipped", b: "succeeded" });
});
