import assert from "node:assert/strict";
import { test } from "node:test";
import { MAX_ROUND_LENGTH, roundTooLarge } from "./round-size";

const recordOf = (length: number) => {
  const empty = JSON.stringify({ round: 1, met: true, result: "", reason: null }).length;
  return { round: 1, met: true, result: "x".repeat(length - empty), reason: null };
};

test("roundTooLarge: a record up to the limit is kept", () => {
  assert.equal(roundTooLarge("listed", recordOf(MAX_ROUND_LENGTH)), null);
});

test("roundTooLarge: one character more is an error that names the Until, the round and the sizes", () => {
  const error = roundTooLarge("listed", recordOf(MAX_ROUND_LENGTH + 1));
  assert.equal(error?.code, "ROUND_TOO_LARGE");
  assert.match(error?.message ?? "", /^Until "listed": round 1 made 65 KB, more than the 64 KB a round can keep\./);
});

test("roundTooLarge: a list of files of one page of 500 (the report that came out empty)", () => {
  const files = Array.from({ length: 480 }, (_, i) => ({ path: `social/campaigns/qtopia-phuoc-hai/enrich/facebook/${1e15 + i}.json`, platform: "facebook", item_id: String(1e15 + i), relevance: 1, note: "x".repeat(20) }));
  assert.equal(roundTooLarge("listed", { round: 1, met: true, result: { files }, reason: null })?.code, "ROUND_TOO_LARGE");
  assert.equal(roundTooLarge("listed", { round: 1, met: false, result: { files: files.slice(0, 200) }, reason: "more pages" }), null);
});
