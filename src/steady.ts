// A database handle that outlives a lost connection: a query (or a whole transaction) that fails because its connection
// was lost is run again on a new one. For the steps that call a node: without it the step runs again from its start, which
// calls the node a second time, or fails a node that has one attempt.
//
// The answer of a write can be lost after its commit, so every write given to this handle must be safe to run twice.

import type { Query, Row, Sql } from "./db";

/** Waits before each further try; about 12 s in all. */
export const LOST_CONNECTION_WAITS_MS = [250, 1_000, 3_000, 8_000];

const LOST_MESSAGE =
  /connection to the origin database was lost|(network )?connection (was )?(lost|terminated|ended|closed|reset)|client has encountered a connection error|socket (has been |is |was )?closed|ECONNRESET|ECONNREFUSED|EPIPE/i;
/** Postgres: connection exceptions (class 08), and a server that ends the session or starts up. */
const LOST_CODE = /^(08\w{3}|57P0[123]|ECONNRESET|ECONNREFUSED|EPIPE)$/;

/** The connection was lost, as told apart from an error of the query itself. */
export function isConnectionLost(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const { code } = error as { code?: unknown };
  return (typeof code === "string" && LOST_CODE.test(code)) || LOST_MESSAGE.test(error.message);
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export function steady(sql: Sql, waits: readonly number[] = LOST_CONNECTION_WAITS_MS, wait: (ms: number) => Promise<void> = sleep): Sql {
  const again = async <T>(run: () => Promise<T>): Promise<T> => {
    for (let failures = 0; ; failures++) {
      try {
        return await run();
      } catch (error) {
        if (failures >= waits.length || !isConnectionLost(error)) throw error;
        console.warn(`[db] connection lost, trying again (${failures + 1} of ${waits.length})`, (error as Error).message);
        await wait(waits[failures]);
      }
    }
  };

  const wrapped = ((strings: TemplateStringsArray, ...values: unknown[]): Query => {
    const { text, values: params } = sql(strings, ...values);
    let started: Promise<Row[]> | undefined;
    return {
      text,
      values: params,
      then(onFulfilled, onRejected) {
        started ??= again(() => sql.query(text, params));
        return started.then(onFulfilled, onRejected);
      },
    };
  }) as Sql;
  wrapped.query = (text, params) => again(() => sql.query(text, params));
  wrapped.transaction = (queries) => again(() => sql.transaction(queries));
  wrapped.end = () => sql.end();
  return wrapped;
}
