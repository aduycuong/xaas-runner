import assert from "node:assert/strict";
import { test } from "node:test";
import type { Sql } from "./db";
import { graphOfRun, readTestOutputs } from "./engine";

const action = (id: string) => ({ id, type: "action", position: { x: 0, y: 0 }, data: { nodeKey: "core.echo", version: "1.0.0", inputs: {}, settings: {} } });
const draft = {
  nodes: [{ id: "t", type: "trigger", position: { x: 0, y: 0 }, data: {} }, action("a"), action("b"), action("loose")],
  edges: [
    { source: "t", target: "a" },
    { source: "a", target: "b" },
  ],
};

test("a whole-draft test runs the stored graph and refuses one with issues", () => {
  assert.equal(graphOfRun({ ...draft, nodes: draft.nodes.slice(0, 3), edges: draft.edges }, {}).graph?.nodes.length, 3);
  assert.equal(graphOfRun({ nodes: [{ id: "t", type: "trigger", position: { x: 0, y: 0 }, data: {} }, action("x")], edges: [] }, {}).graph, null);
});

test("a one-node test keeps only the trigger and that node, even when the rest of the draft is unfinished", () => {
  const { graph } = graphOfRun(draft, { nodeId: "b", outputs: { a: { x: 1 } } });
  assert.deepEqual(graph?.nodes.map((node) => node.id), ["t", "b"]);
  assert.deepEqual(graph?.edges.map((edge) => [edge.source, edge.target]), [["t", "b"]]);
  assert.equal(graphOfRun(draft, { nodeId: "missing" }).graph, null);
  assert.equal(graphOfRun(draft, { nodeId: "t" }).graph, null);
});

test("a one-node test reads its outputs from pins and earlier node runs", async () => {
  const asked: unknown[][] = [];
  const sql = (async (_strings: TemplateStringsArray, ...values: unknown[]) => {
    asked.push(values);
    return [{ id: "run-b", output: { big: "x".repeat(300_000) } }];
  }) as unknown as Sql;
  const refs = { a: { pin: true as const }, b: { nodeRunId: "run-b" }, gone: { nodeRunId: "run-gone" }, unpinned: { pin: true as const } };
  const outputs = await readTestOutputs(sql, "wf", { nodeId: "c", outputRefs: refs }, { a: { output: { x: 1 } } });
  assert.deepEqual(Object.keys(outputs).sort(), ["a", "b"]);
  assert.deepEqual(outputs.a, { x: 1 });
  assert.equal((outputs.b as { big: string }).big.length, 300_000);
  assert.deepEqual(asked, [[["run-b", "run-gone"], "wf"]]);
});

test("a one-node test without node runs to read asks the database nothing, and takes outputs sent whole", async () => {
  const sql = (() => {
    throw new Error("no query expected");
  }) as unknown as Sql;
  assert.deepEqual(await readTestOutputs(sql, "wf", { nodeId: "b", outputs: { a: 1 } }, {}), { a: 1 });
  assert.deepEqual(await readTestOutputs(sql, "wf", { nodeId: "b", outputRefs: { a: { pin: true } } }, { a: { output: null } }), { a: null });
});
