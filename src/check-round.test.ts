import assert from "node:assert/strict";
import { test } from "node:test";
import type { Query, Row, Sql } from "./db";
import { checkRound } from "./engine";

const edge = (source: string, target: string, sourceHandle = "out") => ({ source, target, sourceHandle, targetHandle: "in" });
const action = (id: string) => ({ id, type: "action", data: { nodeKey: "core.echo", version: "1.0.0", inputs: {} } });

const definition = (onRoundError: "stop" | "next") => ({
  nodes: [
    { id: "t", type: "trigger", data: {} },
    { id: "pages", type: "loop", data: { maxRounds: 3, onRoundError } },
    action("find"),
    { id: "listed", type: "until", data: { until: "{{ nodes.find.output.last }}", reason: "more", result: "{{ nodes.find.output.files }}" } },
    action("after"),
  ],
  edges: [edge("t", "pages"), edge("pages", "find", "round"), edge("find", "listed"), edge("listed", "after", "done"), edge("listed", "after", "exhausted")],
});

/** A database that answers the reads of a step and keeps what it writes. */
function fakeSql(onRoundError: "stop" | "next", nodeRuns: Row[]) {
  const writes: { text: string; values: unknown[] }[] = [];
  const answer = (query: Query): Row[] => {
    if (/^\s*select r\.workspace_id/.test(query.text)) return [{ workspace_id: "w", workflow_id: "f", input: {}, trigger_data: null, no: 1, env: "production", status: "running", test: null, pins: {}, definition: definition(onRoundError) }];
    if (/^\s*select node_id/.test(query.text)) return nodeRuns;
    writes.push({ text: query.text, values: query.values });
    return [];
  };
  const sql = ((strings: TemplateStringsArray, ...values: unknown[]) => {
    const query = { text: strings.join("?"), values } as unknown as Query;
    return Object.assign(query, { then: (ok: (rows: Row[]) => unknown) => Promise.resolve(answer(query)).then(ok) });
  }) as unknown as Sql;
  sql.transaction = async (queries) => queries.map(answer);
  return { sql, writes };
}

const found = (output: unknown): Row[] => [
  { node_id: "pages", iteration: 0, status: "succeeded", input: null, output: { round: 1, previous: null, history: [] }, error: null },
  { node_id: "find", iteration: 0, status: "succeeded", input: null, output, error: null },
];

test("checkRound: a round that fits is recorded and the loop goes on", async () => {
  const { sql, writes } = fakeSql("stop", found({ last: false, files: ["a"] }));
  assert.deepEqual(await checkRound(sql, "run", "pages", 0), { met: false, next: true });
  assert.ok(writes[0].values.includes(JSON.stringify({ round: 1, met: false, result: ["a"], reason: "more" })));
  assert.ok(!writes.some((write) => /update runs/.test(write.text)));
});

test("checkRound: a round too large to keep fails the Until of that round and the run, whatever onRoundError says", async () => {
  for (const onRoundError of ["stop", "next"] as const) {
    const { sql, writes } = fakeSql(onRoundError, found({ last: true, files: ["x".repeat(70_000)] }));
    const check = await checkRound(sql, "run", "pages", 0);
    assert.equal(check.next, false);
    assert.equal(check.failed?.code, "ROUND_TOO_LARGE");
    assert.ok(writes[0].values.includes("listed") && writes[0].values.includes("failed"));
    assert.ok(writes.some((write) => /update runs set status = 'failed'/.test(write.text)));
    assert.ok(writes.every((write) => JSON.stringify(write.values).length < 2_000), "the large result is not stored");
  }
});

test("checkRound: the step that failed the run and runs again gives the same answer and writes nothing", async () => {
  const error = { code: "ROUND_TOO_LARGE", message: "too large" };
  const { sql, writes } = fakeSql("stop", [...found({}), { node_id: "listed", iteration: 0, status: "failed", input: null, output: null, error }]);
  assert.deepEqual(await checkRound(sql, "run", "pages", 0), { met: false, next: false, failed: error });
  assert.deepEqual(writes, []);
});
