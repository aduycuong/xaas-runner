import assert from "node:assert/strict";
import { test } from "node:test";
import { CALL_INFRA_RETRIES, CallTimeoutError, callSignatureValid, callSteps, raceDeadline, signCall } from "./call";
import { NodeAttemptError } from "./engine";

function fakeClock() {
  const state = { now: 0, waits: [] as number[] };
  const wait = async (ms: number) => {
    state.waits.push(ms);
    state.now += ms;
  };
  return { state, clock: { now: () => state.now, wait } };
}

test("a failed attempt is tried again after its backoff", async () => {
  const { state, clock } = fakeClock();
  let calls = 0;
  const result = await callSteps(10_000, clock).step("node:a", async () => {
    if (++calls < 3) throw new NodeAttemptError("no", 500);
    return "ok";
  });
  assert.equal(result, "ok");
  assert.deepEqual(state.waits, [500, 500]);
});

test("a backoff past the deadline ends the call, and no step starts after it", async () => {
  const { state, clock } = fakeClock();
  const steps = callSteps(1_000, clock);
  await assert.rejects(
    steps.step("node:a", async () => {
      throw new NodeAttemptError("no", 5_000);
    }),
    CallTimeoutError,
  );
  state.now = 1_000;
  let ran = false;
  await assert.rejects(
    steps.step("node:b", async () => {
      ran = true;
    }),
    CallTimeoutError,
  );
  assert.equal(ran, false);
});

test("a failure around the node is tried a few times, then thrown", async () => {
  const { clock } = fakeClock();
  let calls = 0;
  await assert.rejects(
    callSteps(10_000, clock).step("load", async () => {
      calls++;
      throw new Error("database");
    }),
    /database/,
  );
  assert.equal(calls, CALL_INFRA_RETRIES + 1);
});

test("a cache key held elsewhere is asked for again within a second", async () => {
  const { state, clock } = fakeClock();
  assert.deepEqual(await callSteps(10_000, clock).waitForEvent("cachewait:a:1", "e", 60_000), { timeout: false });
  assert.deepEqual(state.waits, [1_000]);
});

test("the deadline answers while a step still runs; a later step does not start", async () => {
  const steps = callSteps(Date.now() + 10_000);
  let release = () => {};
  let second = false;
  const work = (async () => {
    await steps.step("node:a", () => new Promise<void>((resolve) => (release = resolve)));
    await steps.step("node:b", async () => {
      second = true;
    });
  })();
  assert.deepEqual(await raceDeadline(work, steps, 20), { kind: "timeout" });
  release();
  await assert.rejects(work, CallTimeoutError);
  await steps.settled();
  assert.equal(second, false);
});

test("how a call ends", async () => {
  const steps = () => callSteps(Date.now() + 10_000);
  assert.deepEqual(await raceDeadline(Promise.resolve(), steps(), 1_000), { kind: "ended" });
  assert.deepEqual(await raceDeadline(Promise.reject(new Error("boom")), steps(), 1_000), { kind: "error", message: "boom" });
});

test("only a fresh request signed with the shared key is let in", async () => {
  const now = 1_700_000_000_000;
  const ts = String(now / 1000);
  const signature = await signCall("key", now / 1000, "{}");
  assert.equal(await callSignatureValid("key", ts, signature, "{}", now), true);
  assert.equal(await callSignatureValid("key", ts, signature, "{ }", now), false);
  assert.equal(await callSignatureValid("other", ts, signature, "{}", now), false);
  assert.equal(await callSignatureValid("key", ts, signature, "{}", now + 120_000), false);
  assert.equal(await callSignatureValid("key", undefined, undefined, "{}", now), false);
});

test("a signature for a call is not good for the engine routes, nor the other way round", async () => {
  const now = 1_800_000_000_000;
  const [call, engine] = [await signCall("k", now / 1000, "{}"), await signCall("k", now / 1000, "{}", "run-engine")];
  assert.ok(await callSignatureValid("k", String(now / 1000), engine, "{}", now, "run-engine"));
  assert.ok(!(await callSignatureValid("k", String(now / 1000), call, "{}", now, "run-engine")));
  assert.ok(!(await callSignatureValid("k", String(now / 1000), engine, "{}", now)));
});
