import assert from "node:assert/strict";
import { test } from "node:test";
import { judgeCallbackBody, judgeNodeOutcome, judgePollOutcome, MAX_USAGE_LINES, readUsage } from "./logic";
import { chargeNodeRunFee, computeMicroCredits, creditSettlements, findCreditRate, nodeRunFee, priceUsage, type CreditRate } from "./usage";

const line = { meter: "llm.tokens_in", quantity: 1200, provider: "openai", model: "gpt-5-mini", key_source: "builtin" };

test("usage: valid lines are kept, the rest dropped; key_source defaults to workspace", () => {
  assert.deepEqual(readUsage([line, { ...line, hold_id: "h1" }]), [
    { ...line, key_source: "builtin" },
    { ...line, key_source: "builtin", hold_id: "h1" },
  ]);
  assert.deepEqual(readUsage([{ meter: "search.request", quantity: 1 }]), [{ meter: "search.request", quantity: 1, provider: "", model: "", key_source: "workspace" }]);
  for (const bad of [{ ...line, quantity: -1 }, { ...line, quantity: "3" }, { ...line, quantity: Infinity }, { ...line, meter: "Bad Meter" }, { ...line, meter: "" }, null, "x"]) {
    assert.deepEqual(readUsage([bad]), []);
  }
  assert.deepEqual(readUsage("nope"), []);
  assert.equal(readUsage(Array.from({ length: 80 }, () => line)).length, MAX_USAGE_LINES);
});

test("usage: read from sync answers, errors, callbacks and polls; absent when there is none", () => {
  const usage = [line];
  const ok = judgeNodeOutcome({ kind: "response", status: 200, body: { output: {}, usage } });
  assert.equal(ok.usage?.length, 1);
  const failed = judgeNodeOutcome({ kind: "response", status: 502, body: { error: { code: "UPSTREAM" }, usage } });
  assert.equal(!failed.ok && failed.usage?.length, 1);
  assert.equal("usage" in judgeNodeOutcome({ kind: "response", status: 200, body: { output: {} } }), false);
  assert.equal(judgeCallbackBody({ output: {}, usage }).usage?.length, 1);
  assert.equal(judgeCallbackBody({ error: { message: "x" }, usage }).usage?.length, 1);
  const polled = judgePollOutcome({ kind: "response", status: 200, body: { status: "succeeded", output: {}, usage } });
  assert.equal(polled.kind === "ended" && polled.verdict.usage?.length, 1);
});

const rate = (meter: string, provider: string, model: string, perUnit: number, category = "ai_text", from = 0): CreditRate => ({
  meter,
  provider,
  model,
  category,
  microCreditsPerUnit: perUnit,
  effectiveFrom: from,
});

test("rates: model, then provider, then any; the latest in effect", () => {
  const rates = [rate("llm.tokens_in", "*", "*", 1), rate("llm.tokens_in", "openai", "*", 2), rate("llm.tokens_in", "openai", "gpt-5-mini", 3), rate("llm.tokens_in", "openai", "gpt-5-mini", 4, "ai_text", 1000), rate("llm.tokens_in", "openai", "gpt-5-mini", 9, "ai_text", 5000)];
  assert.equal(findCreditRate(rates, { meter: "llm.tokens_in", provider: "openai", model: "gpt-5-mini" }, 2000)?.microCreditsPerUnit, 4);
  assert.equal(findCreditRate(rates, { meter: "llm.tokens_in", provider: "openai", model: "other" }, 2000)?.microCreditsPerUnit, 2);
  assert.equal(findCreditRate(rates, { meter: "llm.tokens_in", provider: "anthropic" }, 2000)?.microCreditsPerUnit, 1);
  assert.equal(findCreditRate(rates, { meter: "llm.tokens_out" }, 2000), null);
});

test("pricing: built-in key is charged, rounded up; own secret is 0; no rate is other at 0", () => {
  const rates = [rate("llm.tokens_in", "openai", "gpt-5-mini", 6000), rate("search.request", "exa", "*", 10_000_000, "search_web")];
  const priced = priceUsage(rates, readUsage([line, { ...line, key_source: "workspace" }, { meter: "search.request", quantity: 1, provider: "exa", key_source: "builtin" }, { meter: "x.unknown", quantity: 5, key_source: "builtin" }]));
  assert.deepEqual(
    priced.map((p) => [p.seq, p.category, p.microCredits, p.priced]),
    [
      [0, "ai_text", 7_200_000, true],
      [1, "ai_text", 0, true],
      [2, "search_web", 10_000_000, true],
      [3, "other", 0, false],
    ],
  );
  assert.equal(computeMicroCredits(3, 0.1), 1);
  assert.equal(computeMicroCredits(0.1 * 3, 10), 3);
});

test("node run fee: from the node_run rate; free in an editor test", async () => {
  assert.deepEqual(nodeRunFee([rate("node_run", "*", "*", 1_000_000, "node_run")]), { microCredits: 1_000_000, category: "node_run" });
  assert.deepEqual(nodeRunFee([]), { microCredits: 0, category: "node_run" });
  const sql = (() => {
    throw new Error("an editor test reads nothing");
  }) as never;
  assert.equal(await chargeNodeRunFee(sql, null, { workspaceId: "w", nodeRunId: "n", test: true }), "free");
});

test("settlements: the lines of one hold are one commit of their sum; lines without a hold are charged", () => {
  const priced = (extra: Record<string, unknown>, seq: number, microCredits: number) =>
    ({ ...line, key_source: "builtin" as const, seq, category: "ai_text", microCredits, priced: true, ...extra });
  const place = { nodeRunId: "nr", attempt: 2 };
  assert.deepEqual(
    creditSettlements(place, [
      priced({ hold_id: "h1" }, 0, 300),
      priced({ hold_id: "h1", meter: "llm.tokens_out" }, 1, 700),
      priced({ hold_id: "h2" }, 2, 0),
      priced({}, 3, 50),
      priced({}, 4, 0),
      priced({ key_source: "workspace", hold_id: "h3" }, 5, 0),
    ]),
    [
      { kind: "commit", holdId: "h1", microCredits: 1000 },
      { kind: "commit", holdId: "h2", microCredits: 0 },
      { kind: "charge", key: "nr:2:3", microCredits: 50 },
    ],
  );
});
