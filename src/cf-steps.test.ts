import assert from "node:assert/strict";
import { test } from "node:test";
import { engineFailure, engineSteps, isAlreadyStarted, isEngineAbort, isOver, isUnknownInstance, STEP_TIMEOUT, type EngineStep } from "./cf-steps";
import { ASYNC_CALL_TIMEOUT_MS, CACHE_KEY_TIMEOUT_MS, TIMEOUT_MS } from "./limits";

/** An engine that keeps what it was asked. `event`: what waiting for one does. */
function fakeStep(event: () => Promise<unknown> = async () => ({})) {
  const asked: { name: string; options: unknown }[] = [];
  const step: EngineStep = {
    async do(name, config, callback) {
      asked.push({ name, options: config });
      return callback();
    },
    async sleep(name, ms) {
      asked.push({ name, options: ms });
    },
    async waitForEvent(name, options) {
      asked.push({ name, options });
      return event();
    },
  };
  return { step, asked };
}

const delays = (options: unknown, attempts: number[]) => attempts.map((attempt) => (options as { retries: { delay: (input: { ctx: { attempt: number } }) => number } }).retries.delay({ ctx: { attempt } }));

test("a step gives its result and is tried again as often, and after as long, as its node says", async () => {
  const { step, asked } = fakeStep();
  const steps = engineSteps(step);
  assert.equal(await steps.step("node:a", async () => 7, { retries: 4, backoff: "exponential", baseDelayMs: 2_000 }), 7);
  await steps.step("node:b", async () => 7, { retries: 0, backoff: "none", baseDelayMs: 500 });
  await steps.step("load", async () => 7);
  assert.deepEqual(asked.map((one) => (one.options as { retries: { limit: number } }).retries.limit), [4, 0, 3]);
  assert.deepEqual(delays(asked[0]!.options, [1, 2, 3]), [2_000, 4_000, 8_000]);
  assert.deepEqual(delays(asked[1]!.options, [1, 2]), [500, 500]);
  assert.deepEqual(delays(asked[2]!.options, [1, 2]), [1_000, 2_000]);
});

test("sleeps and waits are whole seconds, at least one", async () => {
  const { step, asked } = fakeStep();
  const steps = engineSteps(step);
  await steps.sleep("s", 10);
  await steps.sleep("t", 1_200);
  await steps.waitForEvent("w", "callback-1", 90_500);
  assert.deepEqual(asked.map((one) => one.options), [1_000, 2_000, { type: "callback-1", timeout: 91_000 }]);
});

test("a wait says whether its time was over; another error is not taken for that", async () => {
  assert.deepEqual(await engineSteps(fakeStep().step).waitForEvent("w", "e", 1_000), { timeout: false });
  const late = async () => Promise.reject(new Error("Execution timed out after 1000ms"));
  assert.deepEqual(await engineSteps(fakeStep(late).step).waitForEvent("w", "e", 1_000), { timeout: true });
  const broken = async () => Promise.reject(new Error("Network connection lost."));
  await assert.rejects(engineSteps(fakeStep(broken).step).waitForEvent("w", "e", 1_000), /Network/);
});

test("a run that is out of steps is told so, any other failure keeps its message", () => {
  assert.equal(engineFailure(new Error("The limit of 25000 steps was reached")).code, "RUN_TOO_LARGE");
  assert.deepEqual(engineFailure("x".repeat(900)), { code: "ENGINE_FAILURE", message: "x".repeat(500) });
});

test("what Cloudflare says of an instance", () => {
  assert.deepEqual(["queued", "running", "waiting", "paused", "complete", "errored", "terminated"].filter(isOver), ["complete", "errored", "terminated"]);
  assert.ok(isAlreadyStarted(new Error("instance.already_exists")));
  assert.ok(isUnknownInstance(new Error("instance.not_found")));
  assert.ok(!isUnknownInstance(new Error("Network connection lost.")));
});

test("a run that was stopped is not taken for a failed one", () => {
  assert.ok(isEngineAbort(new Error("Aborting engine: User called terminate")));
  assert.ok(!isEngineAbort(new Error("Worker exceeded memory limit.")));
  assert.ok(!isEngineAbort(new Error("The limit of 25000 steps was reached")));
});

test("the longest node call leaves a step time for the rest", () => {
  const [, minutes] = /^(\d+) minutes$/.exec(STEP_TIMEOUT)!;
  assert.ok(TIMEOUT_MS.max + CACHE_KEY_TIMEOUT_MS + 60_000 < Number(minutes) * 60_000);
  assert.ok(ASYNC_CALL_TIMEOUT_MS.max <= TIMEOUT_MS.max);
});
