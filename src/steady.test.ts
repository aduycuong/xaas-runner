import assert from "node:assert/strict";
import { test } from "node:test";
import type { Query, Row, Sql } from "./db";
import { isConnectionLost, LOST_CONNECTION_WAITS_MS, steady } from "./steady";

const lost = () => new Error("Connection to the origin database was lost.");

/** A database that fails with `failures` in turn, then answers. */
function fakeSql(failures: Error[]) {
  const ran: string[] = [];
  const answer = async (what: string): Promise<Row[]> => {
    ran.push(what);
    const failure = failures.shift();
    if (failure) throw failure;
    return [{ ok: true }];
  };
  const sql = ((strings: TemplateStringsArray, ...values: unknown[]) => {
    const text = strings.reduce((built, part, index) => `${built}$${index}${part}`);
    return { text, values, then: (ok, bad) => answer(text).then(ok, bad) } as Query;
  }) as Sql;
  sql.query = (text) => answer(text);
  sql.transaction = async (queries) => [await answer(queries.map((query) => query.text).join("; "))];
  sql.end = async () => undefined;
  const waited: number[] = [];
  return { ran, waited, sql: steady(sql, LOST_CONNECTION_WAITS_MS, async (ms) => void waited.push(ms)) };
}

test("a lost connection is told apart from an error of the query", () => {
  for (const message of ["Connection to the origin database was lost.", "Connection terminated unexpectedly", "Network connection lost.", "read ECONNRESET", "Client has encountered a connection error and is not queryable"]) {
    assert.equal(isConnectionLost(new Error(message)), true, message);
  }
  assert.equal(isConnectionLost(Object.assign(new Error("terminating connection due to administrator command"), { code: "57P01" })), true);
  for (const error of [Object.assign(new Error("duplicate key value"), { code: "23505" }), new Error("canceling statement due to statement timeout"), "Connection lost", null]) {
    assert.equal(isConnectionLost(error), false);
  }
});

test("a query and a transaction are run again after a lost connection, with the same text", async () => {
  const db = fakeSql([lost(), lost()]);
  assert.deepEqual(await db.sql`select ${1}`, [{ ok: true }]);
  assert.deepEqual(db.ran, ["select $1", "select $1", "select $1"]);
  assert.deepEqual(db.waited, [250, 1_000]);

  const other = fakeSql([lost()]);
  await other.sql.transaction([other.sql`a`, other.sql`b`]);
  assert.deepEqual(other.ran, ["a; b", "a; b"]);
});

test("a query awaited twice runs once", async () => {
  const db = fakeSql([]);
  const query = db.sql`select 1`;
  await query;
  await query;
  assert.equal(db.ran.length, 1);
});

test("another error is thrown at once, and a connection that stays lost ends it", async () => {
  const wrong = fakeSql([new Error("syntax error")]);
  await assert.rejects(async () => await wrong.sql`x`, /syntax error/);
  assert.equal(wrong.ran.length, 1);

  const down = fakeSql(Array.from({ length: 20 }, lost));
  await assert.rejects(async () => await down.sql`x`, /origin database was lost/);
  assert.equal(down.ran.length, LOST_CONNECTION_WAITS_MS.length + 1);
});
