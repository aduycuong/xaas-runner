import assert from "node:assert/strict";
import { test } from "node:test";
import type { Sql } from "./db";
import { signEmit } from "./emit-event";
import { judgeNodeOutcome } from "./logic";
import { MAX_INPUT_BYTES, readRunWorkflowInput, refusal, resultOfRun, runWorkflowNode, type CalledRun } from "./run-workflow";

const env = { INGRESS_URL: "https://ingress.test/", CALLBACK_SIGNING_KEY: "k" };
const WORKFLOW = "0196f1c2-0000-7000-8000-000000000001";
const RUN: CalledRun = { id: "r2", no: 13, status: "succeeded", output: { total: 3 }, error: null, workflow_name: "Shared" };
const sqlWith = (run: CalledRun | null) => (async () => (run ? [run] : [])) as unknown as Sql;
const call = (path: string, input: unknown = null) => ({
  scriptName: "runner-core-run-workflow-v1-0-0",
  transport: "runner",
  timeoutMs: 1000,
  path,
  headers: { "X-XaaS-Run-Id": "r1", "X-XaaS-Node-Run-Id": "nr1", "X-XaaS-Attempt": "2" },
  body: JSON.stringify({ input }),
});
function ingress(status: number, body: unknown) {
  const sent: { url: string; init: RequestInit }[] = [];
  const fetcher = (async (url: string, init: RequestInit) => (sent.push({ url, init }), new Response(JSON.stringify(body), { status }))) as unknown as typeof fetch;
  return { sent, fetcher };
}
const errorOf = (outcome: ReturnType<typeof refusal>) => {
  const verdict = judgeNodeOutcome(outcome);
  return verdict.ok ? null : { code: verdict.error.code, retryable: verdict.retryable, message: verdict.error.message };
};

test("input: a workflow id, and an object that defaults to {}", () => {
  assert.deepEqual(readRunWorkflowInput({ workflow: WORKFLOW }), { ok: true, value: { workflowId: WORKFLOW, input: {} } });
  assert.deepEqual(readRunWorkflowInput({ workflow: WORKFLOW, input: { a: 1 }, output_schema: {} }), { ok: true, value: { workflowId: WORKFLOW, input: { a: 1 } } });
  for (const input of [null, {}, { workflow: "x" }, { workflow: WORKFLOW, input: [1] }, { workflow: WORKFLOW, input: { big: "é".repeat(MAX_INPUT_BYTES / 2) } }]) assert.equal(readRunWorkflowInput(input).ok, false);
});

test("start: asks the ingress for this attempt, signed; a started run is a 202", async () => {
  const { sent, fetcher } = ingress(200, { outcome: "started", run: { id: "r2", no: 13, queued: false }, workflow: { id: WORKFLOW, name: "Shared" } });
  const outcome = await runWorkflowNode(env, sqlWith(null), call("/", { workflow: WORKFLOW, input: { a: 1 } }), fetcher);
  assert.deepEqual(outcome, { kind: "response", status: 202, body: { job_id: "r2", run: { id: "r2", no: 13, queued: false } } });
  assert.equal(sent[0].url, "https://ingress.test/internal/runs/call-workflow");
  assert.deepEqual(JSON.parse(String(sent[0].init.body)), { runId: "r1", nodeRunId: "nr1", attempt: 2, workflowId: WORKFLOW, input: { a: 1 } });
  const headers = sent[0].init.headers as Record<string, string>;
  assert.equal(headers["X-Xaas-Signature"], await signEmit("k", Number(headers["X-Xaas-Timestamp"]), String(sent[0].init.body)));
});

test("start: each refusal has its code; only a full queue and a failed start are worth another attempt", () => {
  const retryable = (code: string) => errorOf(refusal({ outcome: "refused", code, workflow: { name: "Shared" } }))?.retryable;
  for (const code of ["WORKFLOW_NOT_FOUND", "WORKFLOW_NOT_ACTIVE", "LOOP_DETECTED", "CREDITS_EXHAUSTED"]) assert.equal(retryable(code), false, code);
  for (const code of ["QUEUE_FULL", "RUN_NOT_STARTED"]) assert.equal(retryable(code), true, code);
  const invalid = errorOf(refusal({ code: "INVALID_INPUT", workflow: { name: "Shared" }, problems: [{ path: "name", message: "is required" }] }));
  assert.equal(invalid?.message, 'The input does not fit the input schema of "Shared". name: is required');
});

test("start: a caller that ended is final, an ingress failure is not", async () => {
  const ask = async (status: number, error: string) => errorOf(await runWorkflowNode(env, sqlWith(null), call("/", { workflow: WORKFLOW }), ingress(status, { error }).fetcher));
  assert.equal((await ask(409, "not_waiting"))?.retryable, false);
  assert.equal((await ask(503, "down"))?.retryable, true);
});

test("result: the output with its run; failed and cancelled runs are errors", () => {
  assert.deepEqual(judgeNodeOutcome(resultOfRun(RUN)!), { ok: true, output: { run: { id: "r2", no: 13 }, output: { total: 3 } }, httpStatus: 200 });
  assert.deepEqual(errorOf(resultOfRun({ ...RUN, status: "failed", error: { code: "HTTP_500", message: "down" } })!), { code: "CHILD_RUN_FAILED", retryable: true, message: 'Run #13 of "Shared" failed: down (HTTP_500)' });
  assert.equal(errorOf(resultOfRun({ ...RUN, status: "cancelled" })!)?.retryable, false);
  assert.equal(resultOfRun({ ...RUN, status: "running" }), null);
});

test("callback: an output far over the callback limit is read from the database", async () => {
  const big = { text: "x".repeat(1_000_000) };
  const verdict = judgeNodeOutcome(await runWorkflowNode(env, sqlWith({ ...RUN, output: big }), call("/callback")));
  assert.ok(verdict.ok && (verdict.output.output as typeof big).text.length === 1_000_000);
});

test("timeout: a run that ended after all still counts; a live one is cancelled", async () => {
  const quiet = ingress(200, { ok: true });
  assert.equal(judgeNodeOutcome(await runWorkflowNode(env, sqlWith(RUN), call("/timeout"), quiet.fetcher)).ok, true);
  assert.equal(quiet.sent.length, 0);
  const cancelling = ingress(200, { ok: true });
  assert.equal(errorOf(await runWorkflowNode(env, sqlWith({ ...RUN, status: "running" }), call("/timeout"), cancelling.fetcher))?.code, "TIMEOUT");
  assert.equal(cancelling.sent[0].url, "https://ingress.test/internal/runs/cancel-called");
  assert.deepEqual(JSON.parse(String(cancelling.sent[0].init.body)), { nodeRunId: "nr1", attempt: 2 });
  assert.equal(errorOf(await runWorkflowNode(env, sqlWith({ ...RUN, status: "queued" }), call("/timeout"), ingress(500, {}).fetcher))?.code, "TIMEOUT");
});
