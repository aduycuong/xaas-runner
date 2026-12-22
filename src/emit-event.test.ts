import assert from "node:assert/strict";
import { test } from "node:test";
import { emitEvent, MAX_PAYLOAD_BYTES, readEmitInput, signEmit, undelivered } from "./emit-event";
import { judgeNodeOutcome } from "./logic";

const env = { INGRESS_URL: "https://ingress.test/", CALLBACK_SIGNING_KEY: "k" };
const call = (input: unknown) => ({
  scriptName: "runner-core-emit-event-v1-0-0",
  transport: "runner",
  timeoutMs: 1000,
  headers: { "X-XaaS-Node-Run-Id": "nr-1" },
  body: JSON.stringify({ input, run: { id: "run-1", env: "staging" } }),
});

test("input: a valid name and an object payload; payload defaults to {}", () => {
  assert.deepEqual(readEmitInput({ event: " task.created " }), { ok: true, value: { event: "task.created", payload: {} } });
  assert.deepEqual(readEmitInput({ event: "a:b-c_d", payload: { x: 1 } }), { ok: true, value: { event: "a:b-c_d", payload: { x: 1 } } });
  for (const input of [null, {}, { event: "" }, { event: ".x" }, { event: "a b" }, { event: "x".repeat(101) }, { event: "x", payload: [1] }, { event: "x", payload: "s" }]) {
    assert.equal(readEmitInput(input).ok, false, JSON.stringify(input));
  }
  assert.equal(readEmitInput({ event: "x", payload: { big: "y".repeat(MAX_PAYLOAD_BYTES) } }).ok, false);
});

test("signature: HMAC of <timestamp>.<body>, base64url, stable", async () => {
  // The same vector is in `ingress/src/emit.test.ts`: both sides sign alike.
  assert.equal(await signEmit("secret", 1764310000, '{"a":1}'), "bW-mNGI8Bdj6V8wJPlge65DTe9JZRcb_DpfB4MLXTGY");
  const a = await signEmit("k", 100, "{}");
  assert.equal(a, await signEmit("k", 100, "{}"));
  assert.notEqual(a, await signEmit("k", 101, "{}"));
  assert.match(a, /^[A-Za-z0-9_-]+$/);
});

test("emit: sends run, node run, name and payload, signed; the ingress answer is the output", async () => {
  let sent: { url: string; init: RequestInit } | null = null;
  const fetcher = (async (url: string, init: RequestInit) => {
    sent = { url, init };
    return new Response(JSON.stringify({ event: "task.created", started: 1, triggers: [] }), { status: 200 });
  }) as unknown as typeof fetch;
  const outcome = await emitEvent(env, call({ event: "task.created", payload: { a: 1 } }), fetcher);
  assert.deepEqual(judgeNodeOutcome(outcome), { ok: true, output: { event: "task.created", started: 1, triggers: [] }, httpStatus: 200 });
  assert.ok(sent);
  const { url, init } = sent as { url: string; init: RequestInit };
  assert.equal(url, "https://ingress.test/internal/events/emit");
  assert.deepEqual(JSON.parse(String(init.body)), { runId: "run-1", nodeRunId: "nr-1", event: "task.created", payload: { a: 1 } });
  const headers = init.headers as Record<string, string>;
  assert.equal(headers["X-Xaas-Signature"], await signEmit("k", Number(headers["X-Xaas-Timestamp"]), String(init.body)));
});

test("emit: a bad input or a refusal is final, an ingress failure is retried", async () => {
  const answering = (status: number) => (async () => new Response(JSON.stringify({ error: "nope" }), { status })) as unknown as typeof fetch;
  const bad = judgeNodeOutcome(await emitEvent(env, call({ event: "" }), answering(200)));
  assert.equal(bad.ok, false);
  assert.equal(!bad.ok && bad.retryable, false);
  assert.equal(!bad.ok && bad.error.code, "INVALID_INPUT");
  const refused = judgeNodeOutcome(await emitEvent(env, call({ event: "x" }), answering(401)));
  assert.equal(!refused.ok && refused.retryable, false);
  const down = judgeNodeOutcome(await emitEvent(env, call({ event: "x" }), answering(503)));
  assert.equal(!down.ok && down.retryable, true);
  const offline = await emitEvent(env, call({ event: "x" }), (async () => { throw new TypeError("fetch failed"); }) as unknown as typeof fetch);
  assert.equal(offline.kind, "network");
  assert.equal((await emitEvent({}, call({ event: "x" }))).kind, "unavailable");
});

test("emit: a trigger that lost the event fails the node; what its owner chose does not", async () => {
  const trigger = (outcome: string, reason: string | null, name = "Link") => ({ trigger: { id: "t", name: "on link" }, workflow: { id: "w", slug: "link", name }, outcome, reason, run: null });
  const answering = (triggers: unknown[]) => (async () => new Response(JSON.stringify({ event: "x", started: 0, triggers }), { status: 200 })) as unknown as typeof fetch;
  const run = async (triggers: unknown[]) => judgeNodeOutcome(await emitEvent(env, call({ event: "x" }), answering(triggers)));

  for (const fine of [trigger("fired", null), trigger("fired", "queued"), trigger("fired", "already_started"), trigger("rejected", "filter_not_matched"), trigger("skipped", "already_running"), trigger("skipped", "workflow_not_active"), trigger("skipped", "trigger_disabled")]) {
    assert.equal((await run([fine])).ok, true, String(fine.reason));
  }
  assert.equal((await run([])).ok, true);

  const loop = await run([trigger("fired", null, "Other"), trigger("skipped", "loop_detected")]);
  assert.ok(!loop.ok);
  assert.equal(loop.error.code, "EVENT_NOT_DELIVERED");
  assert.equal(loop.retryable, false);
  assert.match(loop.error.message, /did not start 1 of the 2 workflows.*"Link" \(trigger "on link"\).*loop_detected/);

  const full = await run([trigger("rejected", "queue_full")]);
  assert.equal(!full.ok && full.retryable, true);
  const invalid = undelivered("x", { triggers: [{ ...trigger("rejected", "invalid_input"), problems: [{ path: "job_file" }] }] });
  assert.match(invalid?.message ?? "", /invalid_input.*job_file/);
  assert.equal(invalid?.retryable, false);
});
