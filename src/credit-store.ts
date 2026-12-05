/**
 * Fast credit balance of each workspace in Redis (milestone 32.2): the hot path (broker, runner, ingress) checks and takes
 * credits here in one round-trip; Postgres (`credit_entries` − `usage_events`) stays the source of truth, and a missing
 * balance is rebuilt from it.
 *
 * Self-contained on purpose: no imports, only `createScript` of an Upstash Redis client. The Workers copy this file as
 * it is (like `src/db.ts`); change it here and in every copy.
 *
 * Keys, with the workspace id as hash tag so they always land on the same shard:
 * - `credits:{<ws>}:balance`: available micro-credits (credits − usage − what holds keep). May go negative.
 * - `credits:{<ws>}:holds`: hash `holdId` → `<micro-credits>:<expiresAtMs>`, credits kept for a call in progress.
 * - `credits:{<ws>}:charged:<key>`: marks a direct charge as done, so a retried charge is not taken twice (expires).
 *
 * Amounts are integers of micro-credits, passed and returned as numbers (exact up to 2^53, about 9 billion credits).
 */

/** The part of an Upstash Redis client this needs (`Redis` of `@upstash/redis` fits). */
export type CreditRedis = {
  createScript<TResult = unknown>(script: string): { exec(keys: string[], args: string[]): Promise<TResult> };
};

export type CreditStoreOptions = {
  /** Balance from Postgres (credits added − credits used), in micro-credits: used when Redis has none for the workspace. */
  loadBalance(workspaceId: string): Promise<number>;
  /** How long a hold keeps credits when nobody commits it (default 30 minutes). */
  holdTtlMs?: number;
  /** How long a direct charge is remembered against retries (default 2 days). */
  chargeDedupeTtlSeconds?: number;
};

/** Redis could not be reached: the caller lets the work run (paid workspaces) and the reconcile sweep charges later. */
export type CreditUnavailable = { status: "unavailable"; error: unknown };

export type ReserveResult = { status: "reserved"; balance: number } | { status: "insufficient"; balance: number } | CreditUnavailable;
export type CommitResult = { status: "committed"; balance: number } | { status: "no_hold" } | CreditUnavailable;
export type ChargeResult = { status: "charged"; balance: number } | { status: "duplicate"; balance: number } | { status: "insufficient"; balance: number } | CreditUnavailable;
export type CreditResult = { status: "credited"; balance: number } | { status: "not_loaded" } | CreditUnavailable;
export type BalanceResult = { status: "ok"; balance: number } | CreditUnavailable;
export type ReleaseResult = { status: "released"; holds: number; microCredits: number } | CreditUnavailable;

/** Hold values are `<amount>:<expiresAtMs>`. Numbers given to redis.call go through string.format('%d'), never Lua's own tostring (1e+14). */
const HELD = `local function held(v) return tonumber(string.match(v, '^(%-?%d+)')) end`;

/** KEYS: balance. */
const READ = `
local bal = redis.call('GET', KEYS[1])
if not bal then return {'missing', 0} end
return {'ok', tonumber(bal)}`;

/** KEYS: balance, holds. ARGV: holdId, amount, expiresAtMs. An existing hold with the same id is kept as it is. */
const RESERVE = `
local bal = redis.call('GET', KEYS[1])
if not bal then return {'missing', 0} end
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return {'reserved', tonumber(bal)} end
if tonumber(bal) < tonumber(ARGV[2]) then return {'insufficient', tonumber(bal)} end
local after = redis.call('DECRBY', KEYS[1], ARGV[2])
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2] .. ':' .. ARGV[3])
return {'reserved', after}`;

/**
 * KEYS: balance, holds, charged marker of `hold:<holdId>`. ARGV: holdId, actual, marker TTL in seconds. Gives back what
 * the hold kept beyond the actual cost, or takes the rest; marks the hold as charged, so charging it later (`hold:<id>`,
 * once it expired) is a duplicate.
 */
const COMMIT = `
${HELD}
local h = redis.call('HGET', KEYS[2], ARGV[1])
if not h then return {'no_hold', 0} end
redis.call('HDEL', KEYS[2], ARGV[1])
if redis.call('EXISTS', KEYS[1]) == 0 then return {'no_hold', 0} end
redis.call('SET', KEYS[3], '1', 'EX', ARGV[3])
local after = redis.call('INCRBY', KEYS[1], string.format('%d', held(h) - tonumber(ARGV[2])))
return {'committed', after}`;

/** KEYS: balance, charged marker. ARGV: amount, force ('1' charges even below the amount), marker TTL in seconds. */
const CHARGE = `
local bal = redis.call('GET', KEYS[1])
if not bal then return {'missing', 0} end
if redis.call('EXISTS', KEYS[2]) == 1 then return {'duplicate', tonumber(bal)} end
if ARGV[2] ~= '1' and tonumber(bal) < tonumber(ARGV[1]) then return {'insufficient', tonumber(bal)} end
redis.call('SET', KEYS[2], '1', 'EX', ARGV[3])
return {'charged', redis.call('DECRBY', KEYS[1], ARGV[1])}`;

/** KEYS: balance. ARGV: amount. Only when the balance is loaded; otherwise the next load reads it from Postgres. */
const CREDIT = `
if redis.call('EXISTS', KEYS[1]) == 0 then return {'not_loaded', 0} end
return {'credited', redis.call('INCRBY', KEYS[1], ARGV[1])}`;

/** KEYS: balance, holds. ARGV: ledger balance, '1' to overwrite. Sets balance = ledger − what holds keep. */
const LOAD = `
${HELD}
if ARGV[2] ~= '1' and redis.call('EXISTS', KEYS[1]) == 1 then return {'ok', tonumber(redis.call('GET', KEYS[1]))} end
local kept = 0
for _, v in ipairs(redis.call('HVALS', KEYS[2])) do kept = kept + held(v) end
local value = string.format('%d', tonumber(ARGV[1]) - kept)
redis.call('SET', KEYS[1], value)
return {'ok', tonumber(value)}`;

/** KEYS: balance, holds. ARGV: nowMs. Gives back every hold past its expiry. */
const RELEASE_EXPIRED = `
${HELD}
local entries = redis.call('HGETALL', KEYS[2])
local count, total = 0, 0
for i = 1, #entries, 2 do
  local v = entries[i + 1]
  local expires = tonumber(string.match(v, ':(%d+)$'))
  if expires and expires <= tonumber(ARGV[1]) then
    redis.call('HDEL', KEYS[2], entries[i])
    count = count + 1
    total = total + held(v)
  end
end
if total ~= 0 and redis.call('EXISTS', KEYS[1]) == 1 then redis.call('INCRBY', KEYS[1], string.format('%d', total)) end
return {'released', count, total}`;

/** Redis keys of a workspace's credits. */
export function creditKeys(workspaceId: string) {
  const base = `credits:{${workspaceId}}`;
  return { balance: `${base}:balance`, holds: `${base}:holds`, charged: (key: string) => `${base}:charged:${key}` };
}

const int = (value: number) => {
  if (!Number.isSafeInteger(value)) throw new Error(`Credits must be whole micro-credits, got ${value}.`);
  return String(value);
};

export function createCreditStore(redis: CreditRedis, options: CreditStoreOptions) {
  const holdTtlMs = options.holdTtlMs ?? 30 * 60_000;
  const chargeTtl = options.chargeDedupeTtlSeconds ?? 2 * 86_400;
  const scripts = {
    read: redis.createScript<[string, number]>(READ),
    reserve: redis.createScript<[string, number]>(RESERVE),
    commit: redis.createScript<[string, number]>(COMMIT),
    charge: redis.createScript<[string, number]>(CHARGE),
    credit: redis.createScript<[string, number]>(CREDIT),
    load: redis.createScript<[string, number]>(LOAD),
    release: redis.createScript<[string, number, number]>(RELEASE_EXPIRED),
  };

  async function load(workspaceId: string, overwrite: boolean): Promise<number> {
    const ledger = await options.loadBalance(workspaceId);
    const keys = creditKeys(workspaceId);
    const [, balance] = await scripts.load.exec([keys.balance, keys.holds], [int(ledger), overwrite ? "1" : "0"]);
    return Number(balance);
  }

  /** Runs a script; when the balance is not in Redis yet, loads it from Postgres and runs it once more. */
  async function withBalance(workspaceId: string, run: () => Promise<[string, ...number[]]>): Promise<[string, ...number[]]> {
    const first = await run();
    if (first[0] !== "missing") return first;
    await load(workspaceId, false);
    return run();
  }

  const guard = async <T>(work: () => Promise<T>): Promise<T | CreditUnavailable> => {
    try {
      return await work();
    } catch (error) {
      return { status: "unavailable", error };
    }
  };

  return {
    /** Available micro-credits, read from Redis (loaded from Postgres the first time). */
    balance: (workspaceId: string): Promise<BalanceResult> =>
      guard(async () => {
        const [, balance] = await withBalance(workspaceId, () => scripts.read.exec([creditKeys(workspaceId).balance], []));
        return { status: "ok" as const, balance: Number(balance) };
      }),

    /**
     * Keeps `amount` for a call before it runs. `insufficient` when the balance is below it: do not make the call
     * (`CREDITS_EXHAUSTED`). The same `holdId` twice keeps one hold.
     */
    reserve: (workspaceId: string, holdId: string, amount: number, now = Date.now()): Promise<ReserveResult> =>
      guard(async () => {
        const keys = creditKeys(workspaceId);
        const [status, balance] = await withBalance(workspaceId, () => scripts.reserve.exec([keys.balance, keys.holds], [holdId, int(amount), int(now + holdTtlMs)]));
        return { status: status as "reserved" | "insufficient", balance: Number(balance) };
      }),

    /**
     * Settles a hold at the actual cost: gives back the rest, or takes what the estimate missed (the balance may go a
     * little negative). `no_hold` when it was already committed or expired: charge `hold:<holdId>` then (forced), which
     * is a duplicate when it was committed.
     */
    commit: (workspaceId: string, holdId: string, actual: number): Promise<CommitResult> =>
      guard(async () => {
        const keys = creditKeys(workspaceId);
        const [status, balance] = await scripts.commit.exec([keys.balance, keys.holds, keys.charged(`hold:${holdId}`)], [holdId, int(actual), int(chargeTtl)]);
        return status === "committed" ? { status: "committed" as const, balance: Number(balance) } : { status: "no_hold" as const };
      }),

    /**
     * Takes `amount` at once, without a hold (a node run fee, a day of storage). `key` makes it happen once: the same
     * key again is `duplicate`. Below the amount it is `insufficient`, unless `force` (storage is charged even at 0).
     */
    charge: (workspaceId: string, key: string, amount: number, chargeOptions: { force?: boolean } = {}): Promise<ChargeResult> =>
      guard(async () => {
        const keys = creditKeys(workspaceId);
        const [status, balance] = await withBalance(workspaceId, () => scripts.charge.exec([keys.balance, keys.charged(key)], [int(amount), chargeOptions.force ? "1" : "0", int(chargeTtl)]));
        return { status: status as "charged" | "duplicate" | "insufficient", balance: Number(balance) };
      }),

    /** Adds credits that were just written to `credit_entries`. Nothing to do when the balance is not loaded yet. */
    credit: (workspaceId: string, amount: number): Promise<CreditResult> =>
      guard(async () => {
        const [status, balance] = await scripts.credit.exec([creditKeys(workspaceId).balance], [int(amount)]);
        return status === "credited" ? { status: "credited" as const, balance: Number(balance) } : { status: "not_loaded" as const };
      }),

    /** Overwrites the balance from Postgres, keeping current holds (the reconcile sweep, after a drift). */
    reload: (workspaceId: string): Promise<BalanceResult> => guard(async () => ({ status: "ok" as const, balance: await load(workspaceId, true) })),

    /** Gives back the holds of a workspace that expired without a commit (the hold sweep). */
    releaseExpiredHolds: (workspaceId: string, now = Date.now()): Promise<ReleaseResult> =>
      guard(async () => {
        const keys = creditKeys(workspaceId);
        const [, holds, microCredits] = await scripts.release.exec([keys.balance, keys.holds], [int(now)]);
        return { status: "released" as const, holds: Number(holds), microCredits: Number(microCredits) };
      }),
  };
}

export type CreditStore = ReturnType<typeof createCreditStore>;
