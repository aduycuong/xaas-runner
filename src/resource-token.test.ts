import assert from "node:assert/strict";
import { test } from "node:test";
import { RESOURCE_TOKEN_GRACE_MS, resourceToken } from "./resource-token";

const claims = { ws: "w", env: "production", run: "r", wf: "f", node: "n", nr: "nr", at: 1, res: { KEY: "OPENAI" }, dec: [{ name: "KEY", kind: "secret" }] };

test("a run token carries its claims, signed with the secret", async () => {
  const token = await resourceToken("s3cret", claims, 30_000, 1_000);
  const match = /^xrt_([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]{43})$/.exec(token);
  assert.ok(match);
  const payload = JSON.parse(Buffer.from(match[1], "base64url").toString("utf8"));
  assert.deepEqual(payload, { v: 1, ...claims, exp: 1_000 + 30_000 + RESOURCE_TOKEN_GRACE_MS });
  // The same claims at the same time give the same token; another secret another signature.
  assert.equal(await resourceToken("s3cret", claims, 30_000, 1_000), token);
  assert.notEqual((await resourceToken("other", claims, 30_000, 1_000)).split(".")[1], match[2]);
});

test("names outside ASCII survive the payload", async () => {
  const token = await resourceToken("s", { ...claims, res: { FOLDER: { path: "ảnh/đầu vào" } } }, 1, 0);
  const payload = JSON.parse(Buffer.from(token.slice(4).split(".")[0], "base64url").toString("utf8"));
  assert.deepEqual(payload.res, { FOLDER: { path: "ảnh/đầu vào" } });
});
