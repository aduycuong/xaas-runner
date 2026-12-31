// The body of each step of a run. All database access of the runner is here, as plain SQL:
// the tables are owned and migrated by the xaas-workflows app.
//
// A run is: `load`, then waves. A wave is every node that is ready at once; the nodes of a wave
// run as parallel steps (`node:<id>`). `if`, `switch` and `merge` run inside the runner: a wave
// with one node decides the built-ins that follow it in the same step (the common case), otherwise
// a `flow:<n>` step does it. A step that leaves nothing more to do ends the run itself.

import { callbackUrl } from "./callback-url";
import { folderVariableNames, resolveFolderVariables } from "./folder-variable";
import type { Query, Sql } from "./db";
import { steady } from "./steady";
import {
  emptyState,
  gatherOutput,
  graphSchema,
  evaluateIf,
  evaluateSwitch,
  evaluateUntil,
  ExpressionError,
  loopGraph,
  loopOf,
  mergeOutput,
  outerGraph,
  planNext,
  resolveInputs,
  resolveValue,
  roundGraph,
  roundOf,
  roundOutput,
  untilOf,
  untilOutput,
  validateGraph,
  type ActionNode,
  type ForEachNode,
  type LoopNode,
  type RoundRecord,
  type UntilNode,
  type Graph,
  type GraphNode,
  type NodeStatus,
  type RunState,
  type Scope,
  variableNames,
  variableValue,
  type StoredError,
} from "./graph";
import { cacheEventId } from "./notify";
import { ASYNC_CALL_TIMEOUT_MS, CACHE_KEY_TIMEOUT_MS, CACHE_WAIT_MAX_MS, clampToRange, MAX_ATTEMPTS, MAX_CACHE_KEY_CHARS, MAX_CACHE_TTL_S, MAX_WAIT_MS, POLL_ERRORS_IN_A_ROW, TIMEOUT_MS } from "./limits";
import {
  cacheWindow,
  hashCacheKey,
  judgeCallbackBody,
  judgeNodeOutcome,
  judgePollOutcome,
  readCacheKey,
  retryDelayMs,
  uuidv7,
  type NodeOutcome,
  type NodeVerdict,
} from "./logic";
import { RESOURCE_TOKEN_GRACE_MS, resourceToken } from "./resource-token";
import { builtInNeeds, joinNeeds, needs, outputIdsOf, readsOutput, type Needs } from "./reads";
import { roundTooLarge } from "./round-size";
import { chargeNodeRunFee, insertNodeRunFee, insertUsage, loadRates, nodeRunFee, priceUsage, settleCredits, type UsagePlace } from "./usage";
import type { CreditRedis } from "./credit-store";

export type { Sql };

/** How an async node's attempts run: its manifest's settings with the workflow's, clamped to the shared ranges. */
export type AsyncPlan = {
  completion: "callback" | "polling";
  maxAttempts: number;
  timeoutMs: number;
  maxWaitMs: number;
  backoff: string;
  baseDelayMs: number;
  callbackHandler: boolean;
  poll?: { intervalMs: number; maxIntervalMs: number; maxPolls: number };
};

/** Settings of the step that runs one action node: its retries and the wait before each (`retryDelayMs`); `async` for an async node. */
export type PlanNode = { retries: number; backoff: string; baseDelayMs: number; async?: AsyncPlan };

/** Settings of every step of an async node: its attempts are counted by the runner, these only cover failures around the call. */
export const ASYNC_STEP: PlanNode = { retries: 2, backoff: "linear", baseDelayMs: 2_000 };

/** A callback URL stays valid this long after the attempt's max wait, for a callback that arrives at the last moment. */
const CALLBACK_URL_GRACE_S = 3600;

/**
 * Result of the `load` step. The engine keeps it for the whole run, so it holds
 * only what the code between steps needs.
 */
export type RunPlan =
  | {
      ok: true;
      graph: Graph;
      nodes: Record<string, PlanNode>;
      /**
       * `reportsNodes`: someone follows which node the run is at (a status callback of level `nodes` that takes this run,
       * or the URL the call named), so the runner reports each node it starts (`publishRunNode`). Read once, at load.
       */
      info: { workspaceId: string; workflowId: string; no: number; test: boolean; reportsNodes?: boolean };
    }
  | { ok: false; error: StoredError };

export type NodeCall = {
  scriptName: string;
  transport: string;
  headers: Record<string, string>;
  body?: string;
  timeoutMs: number;
  /** The node's own path; `/` (run the node) when not given. */
  path?: string;
  method?: "GET" | "POST";
};
export type CallNode = (call: NodeCall) => Promise<NodeOutcome>;

/** A node attempt failed and may be tried again, after `delayMs`. Thrown so that the step runs again (by the engine, or `call.ts`). */
export class NodeAttemptError extends Error {
  readonly delayMs: number;
  constructor(message: string, delayMs = 0) {
    super(message);
    this.delayMs = delayMs;
  }
}

/** Retries of the step on top of a node's own attempts, for failures around the call (database, network). */
const INFRA_RETRIES = 2;
const BUILT_IN_STEP: PlanNode = { retries: 3, backoff: "linear", baseDelayMs: 1_000 };
/** Largest response kept in `attempts.response`; a bigger one is replaced by a note. */
const MAX_STORED_BYTES = 64 * 1024;

// ---------------------------------------------------------------------------
// State that travels between steps (small, JSON)
// ---------------------------------------------------------------------------

export type WireState = { status: [string, NodeStatus][]; taken: [string, string | null][] };

export function toWire(state: RunState): WireState {
  return { status: [...state.status], taken: [...state.taken] };
}

export function fromWire(wire: WireState): RunState {
  return { status: new Map(wire.status), taken: new Map(wire.taken) };
}

/** What one node ended as, sent back to the function body. `taken` is set for `if` / `switch`. */
export type NodeEnd = { id: string; status: NodeStatus; taken?: string | null };

/**
 * Where a step works inside a loop: item `iteration` of the For each `loopId`, or round `iteration + 1` of the Loop
 * `loopId`. Null outside loops.
 */
export type At = { loopId: string; iteration: number } | null;

/** Result of the `loop:<id>` step: the Loop started its first round, or how it ended the run. */
export type LoopStart = { kind: "rounds" } | { kind: "ended"; result: StepResult };

/** Result of the `until:<id>#<i>` step: whether the round was met, and whether another round follows. `failed`: its record was too large to keep, which ended the run. */
export type RoundCheck = { met: boolean; next: boolean; failed?: StoredError };

/** Result of the `each:<id>` step: how many items the loop runs, or how the For each ended the run. */
export type ForEachStart = { kind: "items"; count: number } | { kind: "ended"; result: StepResult };

/** The graph a step schedules on: the outer graph, or the graph of one item. */
function scheduleGraph(graph: Graph, at: At): Graph {
  if (!at) return outerGraph(graph);
  const container = graph.nodes.find((node) => node.id === at.loopId);
  return container?.type === "loop" ? roundGraph(graph, at.loopId) : loopGraph(graph, at.loopId);
}

/** Result of a `node:<id>` or `flow:<n>` step. */
export type StepResult = {
  ends: NodeEnd[];
  /** The step also ended the run, so no `finish` step follows. */
  finished: boolean;
  failed?: StoredError;
};

/**
 * Attempt 1 of a sync node waits: another node run holds the claim on the same cache key. The function body waits for
 * `eventId` (at most `waitMs`) and runs the node's step again, which asks the cache again.
 */
export type CacheWait = { cacheWait: { eventId: string; waitMs: number } };

/** Result of the step of a sync node. */
export type ActionStep = StepResult | CacheWait;

export const isCacheWait = (result: ActionStep): result is CacheWait => "cacheWait" in result;

/** What the steps of an action node need besides the database. */
export type ActionEnv = {
  /** Signs the run tokens nodes show to xaas-resource-broker (`resource-token.ts`). */
  resourceTokenSecret: string;
  /** Wakes the node runs waiting on a cache key (`cf-engine.ts`). Best effort: they also look again on their own. */
  notifyCache(eventId: string): void;
  /** Upstash Redis of the credit balance (`credit-store.ts`); null when not set up: usage is still written, the sweep settles it. */
  redis: CreditRedis | null;
};

// ---------------------------------------------------------------------------
// Test runs (started from the editor on the draft)
// ---------------------------------------------------------------------------

/** Where the output of a node before the tested one is: its pin in the draft, or a node run of an earlier test. */
export type TestOutputRef = { pin: true } | { nodeRunId: string };

/**
 * `runs.test`: set for a run started from the editor. `nodeId` limits it to one node; `outputRefs` says where the outputs it
 * reads are, and `readRun` puts them in `outputs` (sent whole by an app from before `outputRefs`).
 */
export type TestSpec = { nodeId?: string; outputs?: Record<string, unknown>; outputRefs?: Record<string, TestOutputRef> } | null;

/** One pinned output of the draft: `workflow_versions.pins[nodeId]`. */
export type Pins = Record<string, { output?: unknown } | undefined>;

/**
 * The graph a run executes. A real run and a whole-workflow test run the stored definition. A test of one node runs a
 * graph of the trigger and that node only: the rest of the draft may be unfinished and is not even validated.
 */
export function graphOfRun(definition: unknown, test: TestSpec): { graph: Graph | null; message?: string } {
  if (!test?.nodeId) {
    const { graph, issues } = validateGraph(definition);
    return graph && issues.length === 0 ? { graph } : { graph: null, message: issues[0]?.message ?? "unknown error" };
  }
  const parsed = graphSchema.safeParse(definition);
  if (!parsed.success) return { graph: null, message: "The draft could not be read." };
  const target = parsed.data.nodes.find((node) => node.id === test.nodeId);
  const trigger = parsed.data.nodes.find((node) => node.type === "trigger");
  if (!target || target.type === "trigger") return { graph: null, message: `Node "${test.nodeId}" is not in the draft.` };
  const nodes = trigger ? [trigger, target] : [target];
  const reduced = { nodes, edges: trigger ? [{ source: trigger.id, sourceHandle: "out", target: target.id, targetHandle: "in" }] : [] };
  // Not validated as a whole: the node reads nodes that are not in this graph, their outputs are read by `readTestOutputs`.
  return { graph: graphSchema.parse(reduced) };
}

// ---------------------------------------------------------------------------
// load
// ---------------------------------------------------------------------------

/** First step of a run: marks it running and returns the graph and the step settings of each action. */
export async function loadRun(sql: Sql, runId: string): Promise<RunPlan> {
  const [run] = await sql`
    with started as (
      update runs set status = 'running', started_at = coalesce(started_at, now())
      where id = ${runId} and status = 'queued'
      returning id
    ), logged as (
      insert into run_logs (id, run_id, level, message) select ${uuidv7()}::uuid, id, 'info', 'Run started' from started
    )
    select wv.definition, r.test, r.workspace_id, r.workflow_id, r.no,
      (r.test is null and (
        exists (select 1 from workflow_callbacks c where c.workflow_id = r.workflow_id and c.enabled and c.level = 'nodes'
          and (c.only_authentication_id is null or c.only_authentication_id = r.authentication_id))
        or exists (select 1 from run_deliveries d where d.run_id = r.id and d.callback_id is null)
      )) as reports_nodes
    from runs r join workflow_versions wv on wv.id = r.workflow_version_id
    where r.id = ${runId}`;
  if (!run) return { ok: false, error: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } };

  const { graph, message } = graphOfRun(run.definition, (run.test as TestSpec) ?? null);
  if (!graph) return { ok: false, error: { code: "INVALID_DEFINITION", message: `Invalid workflow definition: ${message}` } };

  const actions = graph.nodes.filter((node): node is Extract<GraphNode, { type: "action" }> => node.type === "action");
  const keys = [...new Set(actions.map((node) => node.data.nodeKey))];
  const versions = keys.length
    ? await sql`
        select n.key, nv.version, nv.retry_max_attempts, nv.retry_backoff, nv.retry_base_delay_ms, nv.timeout_ms, nv.mode, nv.async
        from node_versions nv join nodes n on n.id = nv.node_id
        where n.key = any(${keys}::text[])`
    : [];
  const versionOf = new Map(versions.map((row) => [`${row.key}@${row.version}`, row]));

  const nodes: Record<string, PlanNode> = {};
  for (const node of graph.nodes) {
    if (node.type !== "action") {
      nodes[node.id] = BUILT_IN_STEP;
      continue;
    }
    const version = versionOf.get(`${node.data.nodeKey}@${node.data.version}`);
    if (!version) {
      return {
        ok: false,
        error: { code: "NODE_VERSION_NOT_FOUND", message: `Node "${node.id}" uses ${node.data.nodeKey}@${node.data.version}, which is not registered.` },
      };
    }
    const attempts = clampToRange(node.data.settings.maxAttempts ?? version.retry_max_attempts, MAX_ATTEMPTS);
    if (version.mode === "async" && version.async) {
      const config = version.async as { completion: "callback" | "polling"; maxWaitMs: number; callbackHandler?: boolean; poll?: AsyncPlan["poll"] };
      nodes[node.id] = {
        ...ASYNC_STEP,
        async: {
          completion: config.completion,
          maxAttempts: attempts,
          timeoutMs: clampToRange(node.data.settings.timeout ?? version.timeout_ms, ASYNC_CALL_TIMEOUT_MS),
          maxWaitMs: clampToRange(node.data.settings.maxWait ?? config.maxWaitMs, MAX_WAIT_MS),
          backoff: version.retry_backoff,
          baseDelayMs: version.retry_base_delay_ms,
          callbackHandler: config.callbackHandler === true,
          ...(config.completion === "polling" && config.poll ? { poll: config.poll } : {}),
        },
      };
      continue;
    }
    nodes[node.id] = { retries: Math.max(0, attempts - 1) + INFRA_RETRIES, backoff: version.retry_backoff, baseDelayMs: version.retry_base_delay_ms };
  }
  return { ok: true, graph, nodes, info: { workspaceId: run.workspace_id, workflowId: run.workflow_id, no: Number(run.no), test: run.test != null, reportsNodes: Boolean(run.reports_nodes) } };
}

// ---------------------------------------------------------------------------
// Reading what a step needs
// ---------------------------------------------------------------------------

type RunRow = {
  workspace_id: string;
  workflow_id: string;
  input: unknown;
  trigger_data: unknown;
  no: number;
  env: string;
  status: string;
  test: TestSpec;
  pins: Pins;
  workflow_slug: string;
  workflow_version: number;
  definition: unknown;
  /**
   * The workspace variables the graph's expressions read (`{{ vars.NAME }}`) and the variables of its ALLOWED_FOLDERS
   * (app milestone 52), in the run's environment (`readVariables`).
   */
  vars: Record<string, unknown>;
};
type NodeRunRow = {
  node_id: string;
  iteration: number | null;
  status: string;
  /** The items of a For each, when the step asked for them. */
  input: unknown;
  /** Of a For each: the item of the step's own iteration. */
  item?: unknown;
  output: unknown;
  error: StoredError | null;
  /** Whether the step asked for `output`; null when it did not. */
  loaded: boolean;
};
type VersionRow = {
  id: string;
  key: string;
  version: string;
  script_name: string;
  transport: string;
  timeout_ms: number;
  retry_max_attempts: number;
  cache: boolean;
  retry_backoff: string;
  retry_base_delay_ms: number;
  /** `resources` the version declares (names and kinds): they travel in its run tokens. */
  resources: unknown;
  /** Input schema of the version: its `required` inputs fail on a missing value, the others get `undefined`. */
  input_schema: { required?: unknown; properties?: unknown } | null;
};

/**
 * Names of the inputs whose expressions must all find a value: the ones the node version requires, and optional ones
 * marked `x-strict` (a condition of `files.find`: a part that found nothing must not just drop out). Without a version
 * every input counts as one.
 */
function requiredInputs(version: VersionRow | null): string[] | undefined {
  if (!version) return undefined;
  const required = version.input_schema?.required;
  const names = Array.isArray(required) ? required.filter((name): name is string => typeof name === "string") : [];
  const properties = (version.input_schema?.properties ?? {}) as Record<string, { "x-strict"?: unknown } | null>;
  return [...new Set([...names, ...Object.keys(properties).filter((name) => properties[name]?.["x-strict"] === true)])];
}

/**
 * The outputs a one-node test reads, from its `outputRefs`. A node run counts only when it is of a test of the same workflow. A
 * For each gives `{ item, index }` of its first item: what the nodes of its loop see. A pin or node run that is gone is
 * left out, so the expression that needs it fails with "has no value".
 */
export async function readTestOutputs(sql: Sql, workflowId: string, test: TestSpec, pins: Pins | null): Promise<Record<string, unknown>> {
  const outputs: Record<string, unknown> = { ...test?.outputs };
  const nodeRunIds = new Map<string, string>();
  for (const [nodeId, ref] of Object.entries(test?.outputRefs ?? {})) {
    if ("nodeRunId" in ref) nodeRunIds.set(nodeId, ref.nodeRunId);
    else if (pins?.[nodeId] !== undefined) outputs[nodeId] = pins[nodeId]?.output ?? null;
  }
  if (nodeRunIds.size === 0) return outputs;
  const rows = await sql`
    select nr.id, case when nr.node_type = 'for_each' then jsonb_build_object('item', nr.input->'items'->0, 'index', 0) else nr.output end as output
    from node_runs nr join runs r on r.id = nr.run_id
    where nr.id = any(${[...nodeRunIds.values()]}::uuid[]) and r.workflow_id = ${workflowId}::uuid and r.test is not null`;
  const byId = new Map(rows.map((row) => [row.id as string, row.output as unknown]));
  for (const [nodeId, id] of nodeRunIds) if (byId.has(id)) outputs[nodeId] = byId.get(id);
  return outputs;
}

/**
 * Reads the run and its node runs. `needsOf` says from the graph which outputs the step uses: only those are loaded (every
 * step reads the run again, and outputs may be megabytes). `iteration`: the item or round the step is for. `graph` is null
 * when the definition is not valid (it was at load time).
 */
async function readRun(sql: Sql, runId: string, iteration: number | null, needsOf: (graph: Graph) => Needs): Promise<{ run: RunRow; graph: Graph | null; nodeRuns: NodeRunRow[] } | null> {
  const [found] = await sql`select r.workspace_id, r.workflow_id, r.input, r.trigger_data, r.no, r.env, r.status, r.test, wv.pins, w.slug as workflow_slug, wv.version as workflow_version, wv.definition
        from runs r join workflows w on w.id = r.workflow_id join workflow_versions wv on wv.id = r.workflow_version_id
        where r.id = ${runId}`;
  if (!found) return null;
  const run = found as unknown as Omit<RunRow, "vars">;
  const { graph } = graphOfRun(run.definition, run.test);
  const wanted = graph ? needsOf(graph) : needs();
  const all = wanted.outputs === "all";
  const ids = wanted.outputs === "all" ? [] : [...wanted.outputs];
  // `input` of a For each holds its items: the whole list only when asked for, `item` is the one of this step.
  const rows = await sql`select node_id, iteration, status, error,
          case when (${all}::boolean or node_id = any(${ids}::text[])) and (iteration is null or iteration = ${iteration}::int) or node_id = any(${[...wanted.every]}::text[]) then output end as output,
          case when node_type = 'for_each' and node_id = any(${[...wanted.items]}::text[]) then input end as input,
          case when node_type = 'for_each' and iteration is null and (${all}::boolean or node_id = any(${ids}::text[])) then input->'items'->${iteration}::int end as item
        from node_runs
        where run_id = ${runId} and (${wanted.allRows}::boolean or iteration is null or iteration = ${iteration}::int)`;
  const nodeRuns = (rows as unknown as NodeRunRow[]).map((row) => ({ ...row, loaded: readsOutput(wanted.outputs, row.node_id) }));
  const names = [...new Set([...variableNames([run.definition, run.test]), ...folderVariableNames(run.definition)])].sort();
  const vars = await readVariables(sql, run.workspace_id, run.env, names);
  const test = run.test?.outputRefs ? { ...run.test, outputs: await readTestOutputs(sql, run.workflow_id, run.test, run.pins) } : run.test;
  return { run: { ...run, test, vars }, graph, nodeRuns };
}

/**
 * The values of the named workspace variables in `env` (else their default), read as their types. Secrets are never read
 * here (they share the table); a variable without a value, or whose value does not read as its type, is left out, so an
 * expression that needs it fails with "has no value". Read at every step: a changed value is used from the next step on.
 */
async function readVariables(sql: Sql, workspaceId: string, env: string, names: string[]): Promise<Record<string, unknown>> {
  if (names.length === 0) return {};
  const rows = await sql`
    select v.name, v.type, coalesce(own.value, def.value) as value
    from variables v
      left join variable_values own on own.variable_id = v.id and own.environment = ${env}
      left join variable_values def on def.variable_id = v.id and def.environment = '*'
    where v.workspace_id = ${workspaceId} and v.kind = 'variable' and v.name = any(${names}::text[])`;
  const out: Record<string, unknown> = {};
  for (const row of rows) {
    if (typeof row.value !== "string") continue;
    const value = variableValue(row.type, row.value);
    if (value !== undefined) out[row.name] = value;
  }
  return out;
}

const ended = (row: NodeRunRow) => row.status === "succeeded" || row.status === "warning";

/** Items of a For each, from its node run (written by `each:<id>`). */
function itemsOf(nodeRuns: NodeRunRow[], forEachId: string): unknown[] {
  const row = nodeRuns.find((candidate) => candidate.node_id === forEachId && candidate.iteration === null);
  const items = (row?.input as { items?: unknown } | null)?.items;
  return Array.isArray(items) ? items : [];
}

/** The records an Until kept, round by round (its node runs with an iteration, written by `until:<id>#<i>`). */
function historyOf(nodeRuns: NodeRunRow[], untilId: string): RoundRecord[] {
  return nodeRuns
    .filter((row) => row.node_id === untilId && row.iteration !== null)
    .sort((a, b) => (a.iteration as number) - (b.iteration as number))
    .map((row) => row.output as RoundRecord);
}

/**
 * Makes reading a node whose output this step did not load an error: `reads.ts` missed that an expression uses it. Without
 * this the expression would go on with nothing there. Conditions take an expression that fails as no value, so `missed`
 * keeps it for `assertLoaded`.
 */
function guardOutput(nodes: Scope["nodes"], id: string, missed: Set<string>) {
  Object.defineProperty(nodes, id, {
    configurable: true,
    enumerable: true,
    get() {
      missed.add(id);
      throw new Error(`The output of node "${id}" was not loaded for this step.`);
    },
    set(value) {
      Object.defineProperty(nodes, id, { configurable: true, enumerable: true, writable: true, value });
    },
  });
}

function assertLoaded(missed: Set<string>) {
  if (missed.size) throw new Error(`Outputs an expression uses were not loaded for this step: ${[...missed].join(", ")}.`);
}

/**
 * Outputs a step reads, of the ones it loaded (`Needs`). Outside loops: node runs outside loops. Inside item
 * `at.iteration`, also the node runs of that item, and the For each reads `{ item, index }`. Inside a round of a Loop, the node runs of that round; the Loop
 * reads its own node run of the round, `{ round, previous, history }`, written when the round started.
 */
function buildScope(run: RunRow, runId: string, nodeRuns: NodeRunRow[], extra: Record<string, unknown> = {}, at: At = null): { scope: Scope; outputs: Record<string, unknown>; missed: Set<string> } {
  const outputs: Record<string, unknown> = {};
  const reached = nodeRuns.filter((row) => ended(row) && (row.iteration === null || (at && row.iteration === at.iteration)));
  for (const row of reached) if (row.loaded && row.iteration === null) outputs[row.node_id] = row.output;
  if (at) {
    for (const row of reached) if (row.loaded && row.iteration !== null) outputs[row.node_id] = row.output;
    const own = nodeRuns.find((row) => row.node_id === at.loopId && row.iteration === null);
    if (!(at.loopId in outputs) && own?.loaded) outputs[at.loopId] = { item: own.item ?? null, index: at.iteration };
  }
  Object.assign(outputs, run.test?.outputs ?? {}, extra);
  const nodes: Scope["nodes"] = Object.fromEntries(Object.entries(outputs).map(([id, output]) => [id, { output }]));
  const missed = new Set<string>();
  for (const { node_id: id } of reached) if (!(id in nodes)) guardOutput(nodes, id, missed);
  if (at && !(at.loopId in nodes)) guardOutput(nodes, at.loopId, missed);
  return {
    outputs,
    missed,
    scope: {
      input: run.input,
      // The raw call that started the run (`trigger.body`, `trigger.headers`, …). Runs started before it was kept, and runs started from the app, have none.
      trigger: run.trigger_data ?? {},
      run: { id: runId, no: run.no, env: run.env },
      nodes,
      vars: run.vars,
    },
  };
}

const json = (value: unknown) => JSON.stringify(value ?? null);

function capped(value: unknown): unknown {
  const text = JSON.stringify(value ?? null);
  return text.length > MAX_STORED_BYTES ? { truncated: true, bytes: text.length } : value ?? null;
}

// ---------------------------------------------------------------------------
// Built-in nodes and skipped nodes
// ---------------------------------------------------------------------------

/** `error`: why a node failed before its Worker was called (an input expression, an unknown version); kept when absent. */
type Written = { id: string; type: string; label: string | null; status: NodeStatus; output?: unknown; error?: StoredError; iteration?: number | null };

/** Inserts or updates node runs that did not call a node Worker: if / switch / merge, skipped, cancelled. */
function writeNodeRuns(sql: Sql, runId: string, rows: Written[]) {
  return rows.map(
    (row) => sql`
      insert into node_runs (id, run_id, node_id, iteration, node_type, label, status, output, error, finished_at)
      values (${uuidv7()}, ${runId}, ${row.id}, ${row.iteration ?? null}::int, ${row.type}, ${row.label}, ${row.status}, ${row.output === undefined ? null : json(row.output)}::jsonb, ${row.error ? json(row.error) : null}::jsonb, now())
      on conflict (run_id, node_id, iteration) do update
        set status = excluded.status, output = excluded.output, error = coalesce(excluded.error, node_runs.error), finished_at = now()`,
  );
}

function labelOf(node: GraphNode): string | null {
  return ("label" in node.data && node.data.label) || null;
}

/** Rows of skipped nodes (`graph`: the whole graph). A For each (Loop) skipped outside loops skips its loop (round) too. */
function rowsForSkipped(graph: Graph, ids: string[], iteration: number | null = null): Written[] {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const inside = [...loopOf(graph), ...roundOf(graph)];
  const all = iteration === null ? ids.flatMap((id) => [id, ...inside.filter(([, container]) => container === id).map(([member]) => member)]) : ids;
  return all.flatMap((id) => {
    const node = byId.get(id);
    return node && node.type !== "trigger" ? [{ id, type: node.type, label: labelOf(node), status: "skipped" as const, iteration }] : [];
  });
}

/**
 * Output of a gather Merge: the output of the node that feeds it for every item (null when the item did not get there),
 * and the items that failed in the loop.
 */
function gatherFrom(graph: Graph, nodeRuns: NodeRunRow[], gatherId: string) {
  const loop = loopOf(graph);
  const source = graph.edges.find((edge) => edge.target === gatherId)?.source ?? "";
  const forEachId = loop.get(source) ?? source;
  const items = itemsOf(nodeRuns, forEachId);
  const results = items.map((_, index) => {
    const row = nodeRuns.find((candidate) => candidate.node_id === source && candidate.iteration === index);
    return row && ended(row) ? row.output : null;
  });
  const errors = nodeRuns
    .filter((row) => row.iteration !== null && row.status === "failed" && loop.get(row.node_id) === forEachId)
    .sort((a, b) => (a.iteration as number) - (b.iteration as number))
    .map((row) => ({ index: row.iteration as number, item: items[row.iteration as number] ?? null, node: row.node_id, error: row.error ?? { code: "NODE_FAILED", message: "The node failed." } }));
  return gatherOutput(results, errors);
}

/**
 * Decides every built-in node that is ready, and the built-ins that become ready after them, without touching the
 * database. `graph` is the graph the step schedules on; `gather` gives the output of a gather Merge, `rounds` the records
 * an Until kept. A For each or a Loop is not decided here: it runs its own steps, like an action. An Until (once its Loop
 * is over) takes `done` when its last round was met, else `exhausted` and ends as `warning`. Returns what to write and
 * what to tell the function body.
 */
export async function decideBuiltIns(
  graph: Graph,
  state: RunState,
  scope: Scope,
  outputs: Record<string, unknown>,
  gather: (id: string) => unknown = () => null,
  iteration: number | null = null,
  rounds: (id: string) => RoundRecord[] = () => [],
) {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const runsItself = (node: GraphNode | undefined) => node?.type === "action" || node?.type === "for_each" || node?.type === "loop";
  const ends: NodeEnd[] = [];
  const writes: Written[] = [];
  const skipped: string[] = [];
  for (let guard = 0; guard < graph.nodes.length + 1; guard++) {
    const plan = planNext(graph, state);
    skipped.push(...plan.skipped);
    const builtIns = plan.ready.map((id) => byId.get(id) as GraphNode).filter((node) => !runsItself(node));
    if (builtIns.length === 0) return { ends, writes, skipped, readyActions: plan.ready.filter((id) => runsItself(byId.get(id))) };
    for (const node of builtIns) {
      let output: unknown;
      let taken: string | null | undefined;
      let status: NodeStatus = "succeeded";
      if (node.type === "if") {
        taken = await evaluateIf(node, scope);
        output = { taken };
      } else if (node.type === "switch") {
        taken = await evaluateSwitch(node, scope);
        output = { taken };
      } else {
        if (node.type === "until") {
          const history = rounds(node.id);
          output = untilOutput(history);
          taken = history.at(-1)?.met ? "done" : "exhausted";
          if (taken === "exhausted") status = "warning";
        } else output = node.type === "merge" && node.data.mode === "gather" ? gather(node.id) : mergeOutput(node.id, graph, state, outputs);
        outputs[node.id] = output;
        scope.nodes[node.id] = { output };
      }
      state.status.set(node.id, status);
      if (taken !== undefined) state.taken.set(node.id, taken);
      ends.push({ id: node.id, status, ...(taken !== undefined ? { taken } : {}) });
      writes.push({ id: node.id, type: node.type, label: labelOf(node), status, output, iteration });
    }
  }
  throw new Error("Built-in nodes did not settle.");
}

/**
 * A `flow:<n>` step (outside loops) or `flow:<forEach>#<i>:<n>` (item `i`): decides the ready built-ins and records them
 * and the skipped nodes.
 */
export async function runBuiltIns(sql: Sql, runId: string, wire: WireState, pendingSkips: string[], at: At = null): Promise<StepResult> {
  const read = await readRun(sql, runId, at?.iteration ?? null, (graph) => builtInNeeds(graph, scheduleGraph(graph, at), fromWire(wire)));
  if (!read) return { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } };
  const { graph } = read;
  if (!graph) throw new Error("The definition was valid at load time.");

  const state = fromWire(wire);
  const iteration = at?.iteration ?? null;
  const { scope, outputs, missed } = buildScope(read.run, runId, read.nodeRuns, {}, at);
  const decided = await decideBuiltIns(scheduleGraph(graph, at), state, scope, outputs, (id) => gatherFrom(graph, read.nodeRuns, id), iteration, (id) => historyOf(read.nodeRuns, id));
  assertLoaded(missed);
  const rows = [...rowsForSkipped(graph, [...pendingSkips, ...decided.skipped], iteration), ...decided.writes];
  const queries = writeNodeRuns(sql, runId, rows);
  if (queries.length) await sql.transaction(queries);
  return { ends: decided.ends, finished: false };
}

// ---------------------------------------------------------------------------
// Loop until
// ---------------------------------------------------------------------------

/** The Loop node `nodeId` of the run's graph and the Until that ends it. */
function loopParts(graph: Graph, nodeId: string): { loop: LoopNode; until: UntilNode } {
  const loop = graph.nodes.find((candidate): candidate is LoopNode => candidate.id === nodeId && candidate.type === "loop");
  if (!loop) throw new Error(`Node "${nodeId}" is not a Loop of the workflow.`);
  const untilId = untilOf(graph, nodeId);
  const until = graph.nodes.find((candidate): candidate is UntilNode => candidate.id === untilId && candidate.type === "until");
  if (!until) throw new Error(`Loop "${nodeId}" has no Until (the graph was valid at load time).`);
  return { loop, until };
}

/**
 * The `loop:<id>` step: records the Loop's node run (running) and its node run of round 1 (`{ round: 1, previous: null,
 * history: [] }`, what the nodes of the round read as `nodes.<loop>.output`).
 */
export async function startLoop(sql: Sql, runId: string, nodeId: string, skips: string[]): Promise<LoopStart> {
  const read = await readRun(sql, runId, 0, () => needs());
  if (!read) return { kind: "ended", result: { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } } };
  const { run, graph, nodeRuns } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const { loop } = loopParts(graph, nodeId);
  const label = loop.data.label ?? null;
  const skipRows = writeNodeRuns(sql, runId, rowsForSkipped(graph, skips));

  // The step ran again after its work was done.
  if (nodeRuns.some((row) => row.node_id === nodeId && row.iteration === 0)) return { kind: "rounds" };
  if (run.status === "failed" || run.status === "cancelled") {
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "loop", label, status: "cancelled" }])]);
    return { kind: "ended", result: { ends: [{ id: nodeId, status: "cancelled" }], finished: true } };
  }
  await sql.transaction([
    ...skipRows,
    sql`insert into node_runs (id, run_id, node_id, iteration, node_type, label, status)
        values (${uuidv7()}, ${runId}, ${nodeId}, null, 'loop', ${label}, 'running')
        on conflict (run_id, node_id, iteration) do nothing`,
    ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "loop", label, status: "succeeded", output: roundOutput(1, []), iteration: 0 }]),
    sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'info', ${`Loop "${label ?? nodeId}": round 1 of ${loop.data.maxRounds} at most`}) on conflict (id) do nothing`,
  ]);
  return { kind: "rounds" };
}

/**
 * The `until:<until>#<i>` step, once round `i + 1` is done: the Until checks it with the scope of the round and records
 * `{ round, met, result, reason }` (its node run of the round). A node of the round that failed (the Loop goes on:
 * `onRoundError: next`) makes the round not met, with the error as the reason. When another round follows, also records
 * the Loop's node run of that round. A record too large to keep fails the run, whatever `onRoundError` says.
 */
export async function checkRound(sql: Sql, runId: string, loopId: string, iteration: number): Promise<RoundCheck> {
  const read = await readRun(sql, runId, iteration, (graph) => {
    const { until } = loopParts(graph, loopId);
    return needs({ outputs: outputIdsOf(until), every: new Set([until.id]), allRows: true });
  });
  if (!read) return { met: false, next: false };
  const { run, graph, nodeRuns } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const { loop, until } = loopParts(graph, loopId);
  const label = loop.data.label ?? loopId;
  const max = loop.data.maxRounds;

  // The step ran again after its work was done.
  const kept = nodeRuns.find((row) => row.node_id === until.id && row.iteration === iteration);
  if (kept) {
    if (kept.status === "failed" && kept.error) return { met: false, next: false, failed: kept.error };
    const met = (kept.output as RoundRecord | null)?.met === true;
    return { met, next: !met && iteration + 1 < max };
  }

  const round = roundOf(graph);
  const failed = nodeRuns.find((row) => row.iteration === iteration && row.status === "failed" && round.get(row.node_id) === loopId);
  const { scope, missed } = buildScope(run, runId, nodeRuns, {}, { loopId, iteration });
  const record: RoundRecord = failed
    ? { round: iteration + 1, met: false, result: null, reason: `"${failed.node_id}" failed: ${failed.error?.message ?? "the node failed."}` }
    : await evaluateUntil(until, iteration + 1, scope);
  assertLoaded(missed);
  const tooLarge = roundTooLarge(until.id, record);
  if (tooLarge) {
    const output: RoundRecord = { round: record.round, met: false, result: null, reason: tooLarge.message };
    await sql.transaction(writeNodeRuns(sql, runId, [{ id: until.id, type: "until", label: until.data.label ?? null, status: "failed", output, error: tooLarge, iteration }]));
    await failRunAt(sql, runId, null, tooLarge);
    return { met: false, next: false, failed: tooLarge };
  }
  const history = [...historyOf(nodeRuns, until.id).filter((r) => r.round < record.round), record];
  const next = !record.met && iteration + 1 < max;
  const reason = typeof record.reason === "string" ? record.reason : JSON.stringify(record.reason);
  await sql.transaction([
    ...writeNodeRuns(sql, runId, [
      { id: until.id, type: "until", label: until.data.label ?? null, status: "succeeded", output: record, iteration },
      ...(next ? [{ id: loopId, type: "loop", label: loop.data.label ?? null, status: "succeeded" as const, output: roundOutput(iteration + 2, history), iteration: iteration + 1 }] : []),
    ]),
    sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, ${record.met ? "info" : "warn"}, ${
      record.met ? `Loop "${label}": round ${record.round} met` : `Loop "${label}": round ${record.round} not met: ${reason}${next ? ". Next round." : `. No round left of ${max}.`}`
    }) on conflict (id) do nothing`,
  ]);
  return { met: record.met, next };
}

/**
 * The `loop-end:<id>` step, once the last round is checked: the Loop ends (`{ rounds, met }`), and the Until that follows
 * in the outer walk reads the records. Also tells how each node of the round did over all rounds (for realtime updates).
 */
export async function endLoop(sql: Sql, runId: string, nodeId: string): Promise<StepResult> {
  const read = await readRun(sql, runId, null, (graph) => needs({ every: new Set([loopParts(graph, nodeId).until.id]), allRows: true }));
  if (!read) return { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } };
  const { graph } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const { until } = loopParts(graph, nodeId);
  const history = historyOf(read.nodeRuns, until.id);
  const round = roundOf(graph);
  const members = [...round].filter(([, loop]) => loop === nodeId).map(([member]) => member);
  const rows = read.nodeRuns.filter((row) => row.iteration !== null && members.includes(row.node_id));
  const output = { rounds: history.length, met: history.at(-1)?.met ?? false };
  await sql`update node_runs set status = 'succeeded', output = ${json(output)}::jsonb, finished_at = now() where run_id = ${runId} and node_id = ${nodeId} and iteration is null`;
  const memberEnds: NodeEnd[] = members.map((member) => {
    const statuses = rows.filter((row) => row.node_id === member).map((row) => row.status);
    return { id: member, status: statuses.includes("failed") ? "warning" : statuses.some((s) => s === "succeeded" || s === "warning") ? "succeeded" : "skipped" };
  });
  return { ends: [{ id: nodeId, status: "succeeded" }, ...memberEnds], finished: false };
}

// ---------------------------------------------------------------------------
// For each
// ---------------------------------------------------------------------------

/**
 * The `each:<id>` step: resolves the items of a For each and records its node run (`input = { items }`). Items that are
 * not an array, or more than `maxItems`, fail the run here.
 */
export async function startForEach(sql: Sql, runId: string, nodeId: string, skips: string[]): Promise<ForEachStart> {
  const read = await readRun(sql, runId, null, (graph) => {
    const node = graph.nodes.find((candidate) => candidate.id === nodeId);
    return needs({ outputs: node ? outputIdsOf(node) : new Set(), items: new Set([nodeId]) });
  });
  if (!read) return { kind: "ended", result: { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } } };
  const { run, graph, nodeRuns } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const node = graph.nodes.find((candidate): candidate is ForEachNode => candidate.id === nodeId && candidate.type === "for_each");
  if (!node) throw new Error(`Node "${nodeId}" is not a For each of the workflow.`);
  const label = node.data.label ?? null;
  const skipRows = writeNodeRuns(sql, runId, rowsForSkipped(graph, skips));

  // The step ran again after its work was done.
  const existing = nodeRuns.find((row) => row.node_id === nodeId && row.iteration === null && row.input != null);
  if (existing) return { kind: "items", count: itemsOf(nodeRuns, nodeId).length };

  const fail = async (error: StoredError): Promise<ForEachStart> => {
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "for_each", label, status: "failed", error }])]);
    await failRunAt(sql, runId, null, error);
    return { kind: "ended", result: { ends: [{ id: nodeId, status: "failed" }], finished: true, failed: error } };
  };
  if (run.status === "failed" || run.status === "cancelled") {
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "for_each", label, status: "cancelled" }])]);
    return { kind: "ended", result: { ends: [{ id: nodeId, status: "cancelled" }], finished: true } };
  }
  let items: unknown;
  try {
    items = await resolveValue(node.data.items, buildScope(run, runId, nodeRuns).scope, "strict");
  } catch (error) {
    if (!(error instanceof ExpressionError)) throw error;
    return fail({ code: "EXPRESSION_ERROR", message: `For each "${nodeId}": ${error.message}` });
  }
  if (!Array.isArray(items)) return fail({ code: "NOT_AN_ARRAY", message: `For each "${nodeId}": items must be an array, got ${items === null ? "null" : typeof items}.` });
  if (items.length > node.data.maxItems) return fail({ code: "TOO_MANY_ITEMS", message: `For each "${nodeId}": ${items.length} items, more than its max of ${node.data.maxItems}.` });

  await sql.transaction([
    ...skipRows,
    sql`insert into node_runs (id, run_id, node_id, iteration, node_type, label, status, input, output)
        values (${uuidv7()}, ${runId}, ${nodeId}, null, 'for_each', ${label}, 'running', ${json({ items })}::jsonb, ${json({ count: items.length })}::jsonb)
        on conflict (run_id, node_id, iteration) do update set input = excluded.input, output = excluded.output`,
    sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'info', ${`For each "${label ?? nodeId}": ${items.length} item(s)`}) on conflict (id) do nothing`,
  ]);
  return { kind: "items", count: items.length };
}

/**
 * The `each-end:<id>` step, once every item is done: the For each ends as `warning` when an item failed (and the loop
 * went on), else `succeeded`. Also tells how each node of the loop did over all items (for realtime updates).
 */
export async function endForEach(sql: Sql, runId: string, nodeId: string): Promise<StepResult> {
  const read = await readRun(sql, runId, null, () => needs({ allRows: true }));
  if (!read) return { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } };
  const { graph } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const loop = loopOf(graph);
  const members = [...loop].filter(([, forEach]) => forEach === nodeId).map(([member]) => member);
  const rows = read.nodeRuns.filter((row) => row.iteration !== null && members.includes(row.node_id));
  const status: NodeStatus = rows.some((row) => row.status === "failed") ? "warning" : "succeeded";
  await sql`update node_runs set status = ${status}, finished_at = now() where run_id = ${runId} and node_id = ${nodeId} and iteration is null`;
  const memberEnds: NodeEnd[] = members.map((member) => {
    const statuses = rows.filter((row) => row.node_id === member).map((row) => row.status);
    return { id: member, status: statuses.includes("failed") ? "warning" : statuses.some((s) => s === "succeeded" || s === "warning") ? "succeeded" : "skipped" };
  });
  return { ends: [{ id: nodeId, status }, ...memberEnds], finished: false };
}

// ---------------------------------------------------------------------------
// Action nodes
// ---------------------------------------------------------------------------

async function loadVersion(sql: Sql, node: ActionNode): Promise<VersionRow | null> {
  const [row] = await sql`
    select nv.id, n.key, nv.version, nv.script_name, nv.transport, nv.timeout_ms, nv.retry_max_attempts, nv.retry_backoff, nv.retry_base_delay_ms, nv.cache, nv.resources, nv.input_schema
    from node_versions nv join nodes n on n.id = nv.node_id
    where n.key = ${node.data.nodeKey} and nv.version = ${node.data.version}`;
  return (row as unknown as VersionRow) ?? null;
}

type ActionOptions = {
  /** State of the run before this wave. */
  wire: WireState;
  /** The only node of its wave: the step may decide the built-ins after it and end the run. */
  solo: boolean;
  /** Nodes already found skipped, to be recorded by this step. */
  skips: string[];
  /** Item of a For each loop the node runs for; absent outside loops. */
  at?: At;
};

/** Records a failure that ends the run: the node run, the run, and node runs still running. */
async function failRunAt(sql: Sql, runId: string, nodeRunId: string | null, error: StoredError) {
  const stored = json(error);
  const queries = [
    ...(nodeRunId ? [sql`update node_runs set status = 'failed', error = ${stored}::jsonb, finished_at = now() where id = ${nodeRunId}`] : []),
    sql`update node_runs set status = 'cancelled', finished_at = now() where run_id = ${runId} and status = 'running' and id is distinct from ${nodeRunId}::uuid`,
    sql`update runs set status = 'failed', error = ${stored}::jsonb, output = 'null'::jsonb, finished_at = now() where id = ${runId} and status in ('queued', 'running')`,
    sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'error', ${error.message}) on conflict (id) do nothing`,
  ];
  await sql.transaction(queries);
}

/** What every step of one action node reads first. */
type ActionScope = {
  env: ActionEnv;
  runId: string;
  run: RunRow;
  nodeRuns: NodeRunRow[];
  graph: Graph;
  node: ActionNode;
  label: string;
  /** Skipped nodes this step records with its first write. */
  skipRows: Query[];
  /** The item this node run is for, inside a For each loop. */
  at: At;
  /** `iteration` of the node run: the item, or null outside loops. */
  iteration: number | null;
};

/** Its inputs, its own output (the step ran again after its work was done) and, with `wire`, the built-ins `afterNodeEnd` decides. */
function actionNeeds(graph: Graph, nodeId: string, at: At, wire: WireState | null): Needs {
  const node = graph.nodes.find((candidate) => candidate.id === nodeId);
  if (!node) return needs();
  const own = joinNeeds(needs({ outputs: outputIdsOf(node) }), needs({ outputs: new Set([nodeId]) }));
  if (at || !wire) return own;
  const state = fromWire(wire);
  state.status.set(nodeId, "succeeded");
  return joinNeeds(own, builtInNeeds(graph, outerGraph(graph), state));
}

/**
 * Reads the run and the node; ends the step when there is nothing to do (run gone, node gone, run over). `wire`: the state
 * before the wave, when this step may decide the built-ins after the node.
 */
async function beginAction(sql: Sql, env: ActionEnv, runId: string, nodeId: string, skips: string[], at: At, wire: WireState | null): Promise<{ ended: StepResult } | { scope: ActionScope }> {
  const iteration = at?.iteration ?? null;
  const read = await readRun(sql, runId, iteration, (graph) => actionNeeds(graph, nodeId, at, wire));
  if (!read) return { ended: { ends: [], finished: true, failed: { code: "RUN_NOT_FOUND", message: `Run ${runId} does not exist.` } } };
  const { run, graph, nodeRuns } = read;
  if (!graph) throw new Error("The definition was valid at load time.");
  const node = graph.nodes.find((candidate) => candidate.id === nodeId);
  if (!node || node.type !== "action") {
    const error = { code: "NODE_NOT_FOUND", message: `Node "${nodeId}" is not an action of the workflow.` };
    await failRunAt(sql, runId, null, error);
    return { ended: { ends: [{ id: nodeId, status: "failed" }], finished: true, failed: error } };
  }
  const skipRows = writeNodeRuns(sql, runId, rowsForSkipped(graph, skips, iteration));
  const label = node.data.label ?? node.id;
  // A sibling branch failed (or the run was cancelled) while this step was waiting to start: do not call the node.
  if (run.status === "failed" || run.status === "cancelled") {
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "action", label, status: "cancelled", iteration }])]);
    return { ended: { ends: [{ id: nodeId, status: "cancelled" }], finished: true } };
  }
  return { scope: { env, runId, run, nodeRuns, graph, node, label, skipRows, at, iteration } };
}

/** The node runs of the node this step runs: for its item inside a loop. */
function ownRow(scope: ActionScope): NodeRunRow | undefined {
  return scope.nodeRuns.find((row) => row.node_id === scope.node.id && row.iteration === scope.iteration);
}

/** How one attempt ended, once recorded. */
type Settled = { kind: "ok"; end: NodeEnd; nodeOutput: unknown } | { kind: "retry" } | { kind: "ended"; result: StepResult };

/**
 * Records the verdict on an attempt: the attempt, and when it is the last word, the node run. A retryable failure with
 * attempts left only records the attempt. `stored` replaces what the attempt keeps of the request and response.
 */
async function settleAttempt(
  sql: Sql,
  scope: ActionScope,
  nodeRunId: string,
  attempt: number,
  maxAttempts: number,
  verdict: NodeVerdict,
  stored: { request?: string; response?: string },
  /** False when the node was not called (no credits for its fee): no node run fee is written. */
  called = true,
): Promise<Settled> {
  const request = stored.request ?? null;
  const response = stored.response ?? null;
  // What the attempt used is written with it, whatever its verdict: a failed call may still have cost something.
  const usage = await usageOfAttempt(sql, scope, nodeRunId, attempt, verdict, called);
  const written = await settleVerdict(sql, scope, nodeRunId, attempt, maxAttempts, verdict, request, response, usage.rows);
  if (usage.lines.length) await settleCredits(sql, scope.env.redis, usage.place, usage.lines);
  return written();
}

/**
 * The rows of `usage_events` an attempt writes: the node run fee when the node was called (not in an editor test; kept
 * once per node run), and the priced `usage` it reported.
 */
async function usageOfAttempt(sql: Sql, scope: ActionScope, nodeRunId: string, attempt: number, verdict: NodeVerdict, called: boolean) {
  const place: UsagePlace = { workspaceId: scope.run.workspace_id, workflowId: scope.run.workflow_id, runId: scope.runId, nodeRunId, attempt, test: scope.run.test !== null };
  const rates = called && !place.test ? await loadRates(sql) : null;
  const rows: Query[] = rates ? [insertNodeRunFee(sql, place, nodeRunFee(rates))] : [];
  if (!verdict.usage?.length) return { place, lines: [], rows };
  const lines = priceUsage(rates ?? (await loadRates(sql)), verdict.usage);
  return { place, lines, rows: [...rows, insertUsage(sql, place, lines)] };
}

/** The verdict of a node run the workspace cannot pay the fee of: the node is not called, nothing to retry. */
const CREDITS_EXHAUSTED: NodeVerdict = {
  ok: false,
  retryable: false,
  httpStatus: null,
  error: { code: "CREDITS_EXHAUSTED", message: "The workspace has no credits left, so this node was not run. Buy credits on the Usage tab of Workspace settings." },
};

/** Pays the node run fee before the node is called; the verdict to settle with when it cannot be paid. */
async function payNodeRunFee(sql: Sql, scope: ActionScope, nodeRunId: string): Promise<NodeVerdict | null> {
  const paid = await chargeNodeRunFee(sql, scope.env.redis, { workspaceId: scope.run.workspace_id, nodeRunId, test: scope.run.test !== null });
  return paid === "exhausted" ? CREDITS_EXHAUSTED : null;
}

/** Writes the verdict (with `usageRows` in the same transaction); the returned function ends the step's work after it. */
async function settleVerdict(
  sql: Sql,
  scope: ActionScope,
  nodeRunId: string,
  attempt: number,
  maxAttempts: number,
  verdict: NodeVerdict,
  request: string | null,
  response: string | null,
  usageRows: Query[],
): Promise<() => Promise<Settled>> {
  const { runId, node } = scope;
  const skipRows = [...scope.skipRows, ...usageRows];
  if (verdict.ok) {
    const status: NodeStatus = attempt > 1 ? "warning" : "succeeded";
    const written = await sql.transaction([
      ...skipRows,
      sql`update attempts set status = 'succeeded', http_status = coalesce(${verdict.httpStatus}::int, http_status), request = coalesce(${request}::jsonb, request),
            response = coalesce(${response}::jsonb, response), finished_at = now()
          where node_run_id = ${nodeRunId} and attempt = ${attempt}`,
      succeedNodeRun(sql, scope, nodeRunId, status, verdict.output, attempt),
      sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${runId}, ${nodeRunId}, 'info', ${attempt > 1 ? `Succeeded on attempt ${attempt}` : "Succeeded"}) on conflict (id) do nothing`,
    ]);
    // The output went into the cache: wake the node runs waiting for it.
    const cached = written[skipRows.length + 1]?.[0]?.key;
    if (typeof cached === "string") scope.env.notifyCache(await cacheEventOf(scope, cached));
    return async () => ({ kind: "ok", end: { id: node.id, status }, nodeOutput: verdict.output });
  }
  const error = json(verdict.error);
  const attemptRow = sql`
    update attempts set status = 'failed', http_status = coalesce(${verdict.httpStatus}::int, http_status), error = ${error}::jsonb,
      request = coalesce(${request}::jsonb, request), response = coalesce(${response}::jsonb, response), finished_at = now()
    where node_run_id = ${nodeRunId} and attempt = ${attempt}`;
  const log = sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${runId}, ${nodeRunId}, 'warn', ${`Attempt ${attempt} failed: ${verdict.error.message}`}) on conflict (id) do nothing`;
  if (verdict.retryable && attempt < maxAttempts) {
    await sql.transaction([...skipRows, attemptRow, log]);
    return async () => ({ kind: "retry" });
  }
  if (node.data.settings.onError === "continue") {
    // The run goes on with this node's output as null.
    await sql.transaction([
      ...skipRows,
      attemptRow,
      log,
      sql`update node_runs set status = 'warning', error = ${error}::jsonb, output = 'null'::jsonb, attempt_count = ${attempt}, finished_at = now() where id = ${nodeRunId}`,
    ]);
    return async () => ({ kind: "ok", end: { id: node.id, status: "warning" }, nodeOutput: null });
  }
  await sql.transaction([...skipRows, attemptRow, log]);
  return async () => ({ kind: "ended", result: await finishAfterFailure(sql, scope, verdict.error, nodeRunId) });
}

// ---------------------------------------------------------------------------
// Node cache (`data.settings.cacheTtl` of a node whose version has `cache`)
// ---------------------------------------------------------------------------
//
// Attempt 1 asks the node for its cache key and looks it up. Without a usable entry it claims the key on the
// `node_cache` row (`claim_node_run_id`, until `claim_expires_at`) and runs the node; the output it stores ends the
// claim and wakes the node runs waiting on it. A node run that finds the key claimed by another running node run
// waits (attempt 1 keeps `waiting_since`, no new attempt) and asks again when woken or after a while: a hit ends it,
// a claim it can take (the owner ended without an output, or went quiet past its lease) lets it run the node itself.

/**
 * Ends a node run that succeeded. When attempt 1 got a cache key (`node_runs.cache_key`), the output is also stored in
 * `node_cache` under it, for the workspace, node version and environment of the run, until the run's TTL is over
 * (`expires_at = 'infinity'` when the node caches forever), and the node run's claim on the key ends. Returns the key
 * when it stored one.
 */
function succeedNodeRun(sql: Sql, scope: ActionScope, nodeRunId: string, status: NodeStatus, output: unknown, attempt: number): Query {
  const window = cacheWindow(scope.node.data.settings.cacheTtl, MAX_CACHE_TTL_S);
  const seconds = window.on ? window.seconds : null;
  return sql`
    with nr as (
      update node_runs set status = ${status}, output = ${json(output)}::jsonb, attempt_count = ${attempt}, finished_at = now() where id = ${nodeRunId}
      returning id, cache_key, output
    )
    insert into node_cache (workspace_id, node_key, node_version, env, key, output, node_run_id, expires_at)
    select ${scope.run.workspace_id}::uuid, ${scope.node.data.nodeKey}, ${scope.node.data.version}, ${scope.run.env}, nr.cache_key, nr.output, nr.id,
      case when ${seconds}::float8 is null then 'infinity'::timestamptz else now() + ${seconds}::float8 * interval '1 second' end
    from nr where nr.cache_key is not null and ${window.on}::boolean
    on conflict (workspace_id, node_key, node_version, env, key) do update
      set output = excluded.output, node_run_id = excluded.node_run_id, created_at = now(), expires_at = excluded.expires_at,
        claim_node_run_id = case when node_cache.claim_node_run_id = excluded.node_run_id then null else node_cache.claim_node_run_id end,
        claim_expires_at = case when node_cache.claim_node_run_id = excluded.node_run_id then null else node_cache.claim_expires_at end
    returning key`;
}

/** The event node runs waiting on a cache key wait for. QStash takes letters, digits, `-`, `_` and `.` in it. */
async function cacheEventOf(scope: ActionScope, key: string): Promise<string> {
  const { run, node } = scope;
  return cacheEventId({ workspaceId: run.workspace_id, nodeKey: node.data.nodeKey, version: node.data.version, env: run.env, cacheKey: key });
}

/** How long attempt 1 of this node may spend on `POST /cache-key`; 0 when the node is not cached. */
function cacheKeyTimeoutMs(scope: ActionScope, version: VersionRow, timeoutMs: number): number {
  return version.cache && cacheWindow(scope.node.data.settings.cacheTtl, MAX_CACHE_TTL_S).on ? Math.min(timeoutMs, CACHE_KEY_TIMEOUT_MS) : 0;
}

/** How long a claim holds without news from its owner: the attempt, the wait before the next one, and some grace. */
function leaseMs(attemptMs: number, backoffMs: number): number {
  return attemptMs + backoffMs + RESOURCE_TOKEN_GRACE_MS;
}

/**
 * The run token of one call to the node: for this attempt, valid for the call (`ttlMs`) and a grace. The variable of an
 * ALLOWED_FOLDERS choice travels as its folder (`prepareCall` already failed the node when it has none).
 */
function tokenFor(scope: ActionScope, version: VersionRow, nodeRunId: string, attempt: number, ttlMs: number): Promise<string> {
  const { env, run, runId, node } = scope;
  const resolved = resolveFolderVariables(node.data.resources ?? {}, run.vars);
  const res = resolved.ok ? resolved.resources : node.data.resources ?? {};
  return resourceToken(
    env.resourceTokenSecret,
    { ws: run.workspace_id, env: run.env, run: runId, wf: run.workflow_id, node: node.id, nr: nodeRunId, at: attempt, res, dec: version.resources ?? [] },
    ttlMs,
  );
}

type CacheLookup =
  | { kind: "hit"; key: string; output: unknown; storedAt: string }
  /** No usable entry and this node run holds the claim: it runs the node. */
  | { kind: "run" }
  /** Another running node run holds the claim: wait for `eventId`, at most `waitMs`, then ask again. */
  | { kind: "wait"; eventId: string; waitMs: number; ownerRunNo: number | null };

/**
 * Attempt 1 of a node the workflow caches: asks the node for the key of its input (`POST /cache-key`, with the
 * attempt's headers and a run token for the call) and keeps its sha256 on the node run. Null when the node gives no
 * key, or fails to: the node then runs as usual, without the cache.
 */
async function askCacheKey(
  sql: Sql,
  callNode: CallNode,
  scope: ActionScope,
  version: VersionRow,
  envelope: Record<string, unknown>,
  nodeRunId: string,
  attempt: number,
  keyTimeoutMs: number,
): Promise<string | null> {
  const token = await tokenFor(scope, version, nodeRunId, attempt, keyTimeoutMs);
  const outcome = await callNode({
    scriptName: version.script_name,
    transport: version.transport,
    timeoutMs: keyTimeoutMs,
    headers: { ...headersFor(scope.runId, nodeRunId, attempt), "X-XAAS-Resource-Token": token },
    body: JSON.stringify(envelope),
    path: "/cache-key",
    method: "POST",
  });
  const answer = readCacheKey(outcome, MAX_CACHE_KEY_CHARS);
  if (answer.kind !== "key") {
    const message = answer.kind === "none" ? "The node gave no cache key for this input: it runs." : `No cache key, ${answer.message}: the node runs.`;
    await sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${scope.runId}, ${nodeRunId}, ${answer.kind === "none" ? "info" : "warn"}, ${message}) on conflict (id) do nothing`;
    return null;
  }
  const key = await hashCacheKey(answer.key);
  await sql`update node_runs set cache_key = ${key} where id = ${nodeRunId}`;
  return key;
}

/**
 * Looks up `key` for this node run: an entry younger than the node's TTL is a hit. Otherwise the node run claims the
 * key, for `lease` ms, when nobody else holds it: no claim, its own, a lapsed one, or one whose node run no longer runs
 * (it failed, was cancelled, or its run was deleted). A claim never removes the stored output: a run with another TTL
 * may still use it. When another node run holds the claim, this one waits.
 */
async function claimCache(sql: Sql, scope: ActionScope, nodeRunId: string, key: string, lease: number): Promise<CacheLookup> {
  const { run, node } = scope;
  const ws = run.workspace_id;
  const nodeKey = node.data.nodeKey;
  const version = node.data.version;
  const window = cacheWindow(node.data.settings.cacheTtl, MAX_CACHE_TTL_S);
  // Forever (-1): any stored output of this key; otherwise one younger than the TTL.
  const seconds = window.on ? window.seconds : null;
  const hit = (row: { output: unknown; created_at: Date | string }): CacheLookup => ({ kind: "hit", key, output: row.output, storedAt: new Date(row.created_at).toISOString() });

  const [found] = await sql`
    select output, created_at from node_cache
    where workspace_id = ${ws}::uuid and node_key = ${nodeKey} and node_version = ${version} and env = ${run.env} and key = ${key}
      and output is not null and (${seconds}::float8 is null or created_at > now() - ${seconds}::float8 * interval '1 second')`;
  if (found) return hit(found as { output: unknown; created_at: Date | string });

  const claimed = await sql`
    insert into node_cache (workspace_id, node_key, node_version, env, key, output, node_run_id, expires_at, claim_node_run_id, claim_expires_at)
    values (${ws}::uuid, ${nodeKey}, ${version}, ${run.env}, ${key}, null, null, now() + ${lease}::float8 * interval '1 millisecond',
      ${nodeRunId}::uuid, now() + ${lease}::float8 * interval '1 millisecond')
    on conflict (workspace_id, node_key, node_version, env, key) do update
      set claim_node_run_id = excluded.claim_node_run_id, claim_expires_at = excluded.claim_expires_at, expires_at = greatest(node_cache.expires_at, excluded.expires_at)
      where not (node_cache.output is not null and (${seconds}::float8 is null or node_cache.created_at > now() - ${seconds}::float8 * interval '1 second'))
        and (node_cache.claim_node_run_id is null or node_cache.claim_node_run_id = excluded.claim_node_run_id or node_cache.claim_expires_at < now()
          or not exists (select 1 from node_runs o where o.id = node_cache.claim_node_run_id and o.status = 'running'))
    returning claim_node_run_id`;
  if (claimed.length) return { kind: "run" };

  // Someone else holds the claim, or an output was stored in the meantime.
  const [row] = await sql`
    select c.output, c.created_at, r.no as owner_run_no,
      c.output is not null and (${seconds}::float8 is null or c.created_at > now() - ${seconds}::float8 * interval '1 second') as fresh,
      greatest(0, extract(epoch from (c.claim_expires_at - now())) * 1000)::float8 as lease_left_ms
    from node_cache c left join node_runs o on o.id = c.claim_node_run_id left join runs r on r.id = o.run_id
    where c.workspace_id = ${ws}::uuid and c.node_key = ${nodeKey} and c.node_version = ${version} and c.env = ${run.env} and c.key = ${key}`;
  if (row?.fresh) return hit(row as { output: unknown; created_at: Date | string });
  const waitMs = Math.min(CACHE_WAIT_MAX_MS, Math.max(1_000, Math.round(Number(row?.lease_left_ms ?? 0))));
  return { kind: "wait", eventId: await cacheEventOf(scope, key), waitMs, ownerRunNo: row?.owner_run_no == null ? null : Number(row.owner_run_no) };
}

/** A later attempt of the node run that holds the claim on its key: the claim holds for this attempt too. */
async function renewClaim(sql: Sql, scope: ActionScope, version: VersionRow, nodeRunId: string, lease: number) {
  if (!version.cache || !cacheWindow(scope.node.data.settings.cacheTtl, MAX_CACHE_TTL_S).on) return;
  const { run, node } = scope;
  await sql`
    update node_cache c set claim_expires_at = now() + ${lease}::float8 * interval '1 millisecond'
    from node_runs nr
    where nr.id = ${nodeRunId} and nr.cache_key is not null and c.claim_node_run_id = nr.id
      and c.workspace_id = ${run.workspace_id}::uuid and c.node_key = ${node.data.nodeKey} and c.node_version = ${node.data.version} and c.env = ${run.env} and c.key = nr.cache_key`;
}

/** Attempt 1 starts waiting for the node run that holds the claim on its key; nothing is called meanwhile. */
async function startCacheWait(sql: Sql, scope: ActionScope, nodeRunId: string, attempt: number, wait: Extract<CacheLookup, { kind: "wait" }>, request: string) {
  const owner = wait.ownerRunNo == null ? "another run" : `run #${wait.ownerRunNo}`;
  await sql.transaction([
    ...scope.skipRows,
    sql`update attempts set waiting_since = coalesce(waiting_since, now()), request = ${request}::jsonb where node_run_id = ${nodeRunId} and attempt = ${attempt}`,
    sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${scope.runId}, ${nodeRunId}, 'info',
          ${`Waiting for ${owner}, which computes the same output (same cache key): this node runs only if that one ends without an output.`}) on conflict (id) do nothing`,
  ]);
}

/** A waiting attempt 1 may now run the node itself: the node run that held the claim ended without an output. */
async function stopCacheWait(sql: Sql, scope: ActionScope, nodeRunId: string, attempt: number) {
  await sql.transaction([
    sql`update attempts set waiting_since = null where node_run_id = ${nodeRunId} and attempt = ${attempt}`,
    sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${scope.runId}, ${nodeRunId}, 'info',
          'The run computing the same output ended without one, or stopped answering: this node runs.') on conflict (id) do nothing`,
  ]);
}

/** Attempt 1 of this node, when it waits for the claim on its cache key: its node run and key. */
async function waitingAttempt(sql: Sql, scope: ActionScope): Promise<{ node_run_id: string; cache_key: string } | null> {
  const [row] = await sql`
    select a.node_run_id, nr.cache_key from attempts a join node_runs nr on nr.id = a.node_run_id
    where nr.run_id = ${scope.runId} and nr.node_id = ${scope.node.id} and nr.iteration is not distinct from ${scope.iteration}::int
      and a.attempt = 1 and a.waiting_since is not null and a.finished_at is null and nr.cache_key is not null`;
  return (row as { node_run_id: string; cache_key: string } | undefined) ?? null;
}

/** A cache hit ends attempt 1 and the node run with the stored output; the node is not run. */
async function settleCacheHit(sql: Sql, scope: ActionScope, nodeRunId: string, attempt: number, hit: Extract<CacheLookup, { kind: "hit" }>, request: string) {
  const { runId, node, skipRows } = scope;
  await sql.transaction([
    ...skipRows,
    sql`update attempts set status = 'succeeded', http_status = 200, request = ${request}::jsonb, waiting_since = null,
          response = ${json({ cache: "hit", key: hit.key, stored_at: hit.storedAt })}::jsonb, finished_at = now()
        where node_run_id = ${nodeRunId} and attempt = ${attempt}`,
    sql`update node_runs set status = 'succeeded', output = ${json(hit.output)}::jsonb, cache_hit = true, attempt_count = ${attempt}, finished_at = now() where id = ${nodeRunId}`,
    sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${runId}, ${nodeRunId}, 'info', ${`Used the cached output stored at ${hit.storedAt}: the node was not run.`}) on conflict (id) do nothing`,
  ]);
  const end: NodeEnd = { id: node.id, status: "succeeded" };
  return { end, nodeOutput: hit.output };
}

/** After a node ended well: alone in its wave, the step also decides what follows and may end the run. */
async function afterNodeEnd(sql: Sql, scope: ActionScope, end: NodeEnd, nodeOutput: unknown, options: ActionOptions): Promise<StepResult> {
  const ends: NodeEnd[] = [end];
  // Inside a loop the item's own steps decide what follows; only the outer walk may end the run.
  if (!options.solo || scope.at) return { ends, finished: false };

  const state = fromWire(options.wire);
  state.status.set(scope.node.id, end.status);
  const { scope: exprScope, outputs, missed } = buildScope(scope.run, scope.runId, scope.nodeRuns, { [scope.node.id]: nodeOutput });
  const decided = await decideBuiltIns(outerGraph(scope.graph), state, exprScope, outputs, (id) => gatherFrom(scope.graph, scope.nodeRuns, id), null, (id) => historyOf(scope.nodeRuns, id));
  assertLoaded(missed);
  ends.push(...decided.ends);
  const rows = [...rowsForSkipped(scope.graph, decided.skipped), ...decided.writes];
  const queries = writeNodeRuns(sql, scope.runId, rows);
  if (queries.length) await sql.transaction(queries);

  if (decided.readyActions.length === 0) {
    await finishRun(sql, scope.runId, "succeeded");
    return { ends, finished: true };
  }
  return { ends, finished: false };
}

/** What happens before a node is called, the same for sync and async: done already, pinned, or what to call it with. */
type Prepared =
  | { kind: "end"; end: NodeEnd; nodeOutput: unknown }
  | { kind: "failure"; failure: StoredError }
  | { kind: "ended"; result: StepResult }
  | { kind: "call"; version: VersionRow; input: Record<string, unknown> };

async function prepareCall(sql: Sql, scope: ActionScope): Promise<Prepared> {
  const { runId, run, nodeRuns, node, label, skipRows, at, iteration } = scope;
  const nodeId = node.id;
  const existing = ownRow(scope);
  if (existing && (existing.status === "succeeded" || existing.status === "warning")) {
    // The step ran again after its work was done but before the engine stored the result.
    return { kind: "end", end: { id: nodeId, status: existing.status as NodeStatus }, nodeOutput: existing.output };
  }
  if (existing?.status === "failed") return { kind: "failure", failure: existing.error ?? { code: "NODE_FAILED", message: "The node run failed." } };
  if (!run.test?.nodeId && run.test && run.pins?.[nodeId] !== undefined) {
    // A test of the whole draft does not call a pinned node: the pinned output stands in for it.
    const pinned = run.pins[nodeId]?.output ?? null;
    const { scope: exprScope } = buildScope(run, runId, nodeRuns, {}, at);
    const required = requiredInputs(await loadVersion(sql, node));
    let input: Record<string, unknown> | null = null;
    try {
      input = await resolveInputs(node.data.inputs, exprScope, required);
    } catch {
      input = null;
    }
    await sql.transaction([
      ...skipRows,
      sql`insert into node_runs (id, run_id, node_id, iteration, node_type, label, status, input, output, attempt_count, finished_at)
          values (${uuidv7()}, ${runId}, ${nodeId}, ${iteration}::int, 'action', ${label}, 'succeeded', ${json(input)}::jsonb, ${json(pinned)}::jsonb, 0, now())
          on conflict (run_id, node_id, iteration) do update set status = 'succeeded', output = excluded.output, finished_at = now()`,
      sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'info', ${`Node "${label}" is pinned: its pinned output was used, the node was not called.`}) on conflict (id) do nothing`,
    ]);
    return { kind: "end", end: { id: nodeId, status: "succeeded" }, nodeOutput: pinned };
  }
  const version = await loadVersion(sql, node);
  if (!version) {
    const failure = { code: "NODE_VERSION_NOT_FOUND", message: `Node "${nodeId}" uses ${node.data.nodeKey}@${node.data.version}, which is not registered.` };
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "action", label, status: "failed", error: failure, iteration }])]);
    await failRunAt(sql, runId, null, failure);
    return { kind: "ended", result: { ends: [{ id: nodeId, status: "failed" }], finished: true, failed: failure } };
  }
  // The variable of ALLOWED_FOLDERS (app milestone 52) must give a folder in the run's environment; not retried.
  const folders = resolveFolderVariables(node.data.resources ?? {}, run.vars);
  if (!folders.ok) {
    const failure = { code: folders.failure.code, message: `Node "${nodeId}": ${folders.failure.message}` };
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "action", label, status: "failed", error: failure, iteration }])]);
    return { kind: "ended", result: await finishAfterFailure(sql, scope, failure) };
  }
  const { scope: exprScope } = buildScope(run, runId, nodeRuns, {}, at);
  try {
    return { kind: "call", version, input: await resolveInputs(node.data.inputs, exprScope, requiredInputs(version)) };
  } catch (error) {
    if (!(error instanceof ExpressionError)) throw error;
    const failure = { code: "EXPRESSION_ERROR", message: `Node "${nodeId}": ${error.message}` };
    await sql.transaction([...skipRows, ...writeNodeRuns(sql, runId, [{ id: nodeId, type: "action", label, status: "failed", error: failure, iteration }])]);
    return { kind: "ended", result: await finishAfterFailure(sql, scope, failure) };
  }
}

/** Ends the step for a `Prepared` that needs no call. */
async function endPrepared(sql: Sql, scope: ActionScope, prepared: Exclude<Prepared, { kind: "call" }>, options: ActionOptions): Promise<StepResult> {
  if (prepared.kind === "ended") return prepared.result;
  if (prepared.kind === "failure") return finishAfterFailure(sql, scope, prepared.failure);
  return afterNodeEnd(sql, scope, prepared.end, prepared.nodeOutput, options);
}

function headersFor(runId: string, nodeRunId: string, attempt: number): Record<string, string> {
  return {
    "Content-Type": "application/json",
    "X-XaaS-Run-Id": runId,
    "X-XaaS-Node-Run-Id": nodeRunId,
    "X-XaaS-Attempt": String(attempt),
    // The same for every attempt, so the node can skip work it already did.
    "Idempotency-Key": nodeRunId,
  };
}

function envelopeFor(scope: ActionScope, version: VersionRow, input: Record<string, unknown>): Record<string, unknown> {
  const { run, runId, label } = scope;
  return {
    input,
    // Secrets, variables and connections never travel here: the node reads what is mapped to it through the resource broker.
    context: {},
    run: { id: runId, no: run.no, workspace: run.workspace_id, workflow: run.workflow_slug, version: run.workflow_version, env: run.env },
    node: { key: version.key, version: version.version, label },
  };
}

/**
 * Runs one sync action node; the body of the `node:<id>` step. A failed attempt that may be tried again
 * throws, so the engine retries the step. A final failure ends the run and is returned, not thrown.
 *
 * A lost database connection does not end the step, which would call the node again: queries are run again on a new one
 * (`steady`, also in the steps of async nodes). So every write here must be safe to run twice.
 *
 * Attempt 1 of a cached node may find its key claimed by another node run: it then returns `cacheWait`, and the function
 * body runs this again (`cache:<id>:<k>`) after a wait. That call goes on with the same attempt 1: no new attempt.
 */
export async function executeAction(handle: Sql, env: ActionEnv, runId: string, nodeId: string, callNode: CallNode, options: ActionOptions): Promise<ActionStep> {
  const sql = steady(handle);
  const begun = await beginAction(sql, env, runId, nodeId, options.skips, options.at ?? null, options.solo ? options.wire : null);
  if ("ended" in begun) return begun.ended;
  const { scope } = begun;
  const { node, label, iteration } = scope;

  const prepared = await prepareCall(sql, scope);
  if (prepared.kind !== "call") return endPrepared(sql, scope, prepared, options);
  const { version, input } = prepared;

  const maxAttempts = clampToRange(node.data.settings.maxAttempts ?? version.retry_max_attempts, MAX_ATTEMPTS);
  const timeoutMs = clampToRange(node.data.settings.timeout ?? version.timeout_ms, TIMEOUT_MS);
  const envelope = envelopeFor(scope, version, input);
  const lease = (attempt: number, extraMs = 0) => leaseMs(timeoutMs + extraMs, retryDelayMs(version.retry_backoff, version.retry_base_delay_ms, attempt));
  const keyRequest = (nodeRunId: string) => json({ headers: headersFor(runId, nodeRunId, 1), path: "/cache-key", body: envelope });

  let nodeRunId: string;
  let attempt: number;
  const waiting = await waitingAttempt(sql, scope);
  if (waiting) {
    // Attempt 1 waited for the node run that holds the claim on its key: ask again.
    nodeRunId = waiting.node_run_id;
    attempt = 1;
    const looked = await claimCache(sql, scope, nodeRunId, waiting.cache_key, lease(1));
    if (looked.kind === "hit") {
      const done = await settleCacheHit(sql, scope, nodeRunId, attempt, looked, keyRequest(nodeRunId));
      return afterNodeEnd(sql, scope, done.end, done.nodeOutput, options);
    }
    if (looked.kind === "wait") return { cacheWait: { eventId: looked.eventId, waitMs: looked.waitMs } };
    await stopCacheWait(sql, scope, nodeRunId, attempt);
  } else {
    // Run again after its answer was lost, it finds the attempt it opened and counts no second one.
    const attemptId = uuidv7();
    const [nodeRun] = await sql`
      with nr as (
        insert into node_runs (id, run_id, node_id, iteration, node_type, label, node_version_id, attempt_count, input)
        values (${uuidv7()}, ${runId}, ${nodeId}, ${iteration}::int, 'action', ${label}, ${version.id}, 1, ${json(input)}::jsonb)
        on conflict (run_id, node_id, iteration) do update
          set attempt_count = node_runs.attempt_count + case when exists (select 1 from attempts where id = ${attemptId}::uuid) then 0 else 1 end
        returning id, attempt_count
      ), at as (
        insert into attempts (id, node_run_id, attempt)
        select ${attemptId}::uuid, nr.id, nr.attempt_count from nr where nr.attempt_count <= ${maxAttempts}::int
        on conflict (node_run_id, attempt) do nothing
      )
      select id, attempt_count from nr`;
    nodeRunId = nodeRun.id;
    attempt = nodeRun.attempt_count;

    if (attempt > maxAttempts) {
      const failure = { code: "ATTEMPTS_EXHAUSTED", message: `The node failed ${maxAttempts} time(s).` };
      await sql`update node_runs set status = 'failed', error = ${json(failure)}::jsonb, attempt_count = ${maxAttempts}, finished_at = now() where id = ${nodeRunId}`;
      return finishAfterFailure(sql, scope, failure);
    }

    // Attempt 1 of a cached node asks for its cache key: a hit ends the node run, a claim held elsewhere makes it wait.
    const keyTimeoutMs = attempt === 1 ? cacheKeyTimeoutMs(scope, version, timeoutMs) : 0;
    const key = keyTimeoutMs ? await askCacheKey(sql, callNode, scope, version, envelope, nodeRunId, attempt, keyTimeoutMs) : null;
    if (key) {
      const looked = await claimCache(sql, scope, nodeRunId, key, lease(1, keyTimeoutMs));
      if (looked.kind === "hit") {
        const done = await settleCacheHit(sql, scope, nodeRunId, attempt, looked, keyRequest(nodeRunId));
        return afterNodeEnd(sql, scope, done.end, done.nodeOutput, options);
      }
      if (looked.kind === "wait") {
        await startCacheWait(sql, scope, nodeRunId, attempt, looked, keyRequest(nodeRunId));
        return { cacheWait: { eventId: looked.eventId, waitMs: looked.waitMs } };
      }
    } else if (attempt > 1) {
      await renewClaim(sql, scope, version, nodeRunId, lease(attempt));
    }
  }

  // After the cache: a hit pays nothing. Without credits for the fee the node is not called.
  const unpaid = await payNodeRunFee(sql, scope, nodeRunId);
  if (unpaid) {
    const settled = await settleAttempt(sql, scope, nodeRunId, attempt, maxAttempts, unpaid, {}, false);
    if (settled.kind === "ok") return afterNodeEnd(sql, scope, settled.end, settled.nodeOutput, options);
    if (settled.kind === "ended") return settled.result;
    throw new Error("A node run without credits is never retried.");
  }
  const headers = headersFor(runId, nodeRunId, attempt);
  // The run token travels to the node only: `headers` (what `attempts.request` keeps) leaves it out.
  const token = await tokenFor(scope, version, nodeRunId, attempt, timeoutMs);
  const outcome = await callNode({ scriptName: version.script_name, transport: version.transport, timeoutMs, headers: { ...headers, "X-XAAS-Resource-Token": token }, body: JSON.stringify(envelope) });
  const verdict = judgeNodeOutcome(outcome);
  const stored = { request: json({ headers, body: envelope }), response: json(capped(outcome.kind === "response" ? { status: outcome.status, body: outcome.body } : { kind: outcome.kind })) };

  const settled = await settleAttempt(sql, scope, nodeRunId, attempt, maxAttempts, verdict, stored);
  if (settled.kind === "retry") throw new NodeAttemptError(verdict.ok ? "retry" : `${verdict.error.code}: ${verdict.error.message}`, retryDelayMs(version.retry_backoff, version.retry_base_delay_ms, attempt));
  if (settled.kind === "ended") return settled.result;
  return afterNodeEnd(sql, scope, settled.end, settled.nodeOutput, options);
}

// ---------------------------------------------------------------------------
// Async action nodes (callback or polling)
// ---------------------------------------------------------------------------

/** What the steps of an async node need besides the database: the secrets of callbacks and run tokens. */
export type AsyncEnv = ActionEnv & { ingressUrl: string; callbackSigningKey: string };

/** Result of a step of an async node, read by the function body (orchestrate). */
export type AsyncStep =
  | { kind: "ended"; result: StepResult }
  /** The node took the job (202); wait for its callback or poll it. */
  | { kind: "accepted"; nodeRunId: string }
  /** The attempt failed and another may follow, after `delayMs`. */
  | { kind: "retry"; delayMs: number }
  /** Attempt 1 waits: another node run holds the claim on the same cache key. Wait for `eventId` (at most `waitMs`), then ask again. */
  | { kind: "cache-wait"; eventId: string; waitMs: number }
  /** Polling: the job still runs. `errors`: failed status calls in a row so far. */
  | { kind: "running"; errors: number; retryAfterMs?: number };

type AttemptRow = {
  id: string;
  node_run_id: string;
  accepted_at: Date | null;
  job_id: string | null;
  status_url: string | null;
  callback_at: Date | null;
  callback: { body: unknown; headers: Record<string, string> } | null;
  finished_at: Date | null;
  status: string;
  /** Attempt 1 waits for the node run that holds the claim on its cache key (`node_runs.cache_key`). */
  waiting_since: Date | null;
  cache_key: string | null;
};

async function readAttempt(sql: Sql, runId: string, nodeId: string, iteration: number | null, attempt: number): Promise<AttemptRow | null> {
  const [row] = await sql`
    select a.id, a.node_run_id, a.accepted_at, a.job_id, a.status_url, a.callback_at, a.callback, a.finished_at, a.status, a.waiting_since, nr.cache_key
    from attempts a join node_runs nr on nr.id = a.node_run_id
    where nr.run_id = ${runId} and nr.node_id = ${nodeId} and nr.iteration is not distinct from ${iteration}::int and a.attempt = ${attempt}`;
  return (row as unknown as AttemptRow) ?? null;
}

/** Turns a settled attempt into the answer of an async step. */
async function asyncAnswer(sql: Sql, scope: ActionScope, settled: Settled, plan: AsyncPlan, attempt: number, options: ActionOptions): Promise<AsyncStep> {
  if (settled.kind === "retry") return { kind: "retry", delayMs: retryDelayMs(plan.backoff, plan.baseDelayMs, attempt) };
  if (settled.kind === "ended") return { kind: "ended", result: settled.result };
  return { kind: "ended", result: await afterNodeEnd(sql, scope, settled.end, settled.nodeOutput, options) };
}

/** An async step that ran again after its attempt was recorded: answer from what the database holds. */
async function replayedAttempt(sql: Sql, scope: ActionScope, row: AttemptRow, plan: AsyncPlan, attempt: number, options: ActionOptions): Promise<AsyncStep | null> {
  if (!row.finished_at) return null;
  const prepared = await prepareCall(sql, scope);
  if (prepared.kind !== "call") return { kind: "ended", result: await endPrepared(sql, scope, prepared, options) };
  // The attempt failed and the node run goes on: the next attempt follows.
  return { kind: "retry", delayMs: retryDelayMs(plan.backoff, plan.baseDelayMs, attempt) };
}

/** Calls the node again within an attempt (`POST /callback`, the status route), with the attempt's own token. */
async function callAgain(callNode: CallNode, scope: ActionScope, version: VersionRow, row: AttemptRow, attempt: number, plan: AsyncPlan, path: string, method: "GET" | "POST", body?: unknown) {
  const token = await tokenFor(scope, version, row.node_run_id, attempt, plan.timeoutMs);
  const headers = { ...headersFor(scope.runId, row.node_run_id, attempt), "X-XAAS-Resource-Token": token };
  return callNode({ scriptName: version.script_name, transport: version.transport, timeoutMs: plan.timeoutMs, headers, body: body === undefined ? undefined : JSON.stringify(body), path, method });
}

/**
 * First step of attempt `attempt` of an async node (`node:<id>:<attempt>`): sends the job. The node answers 202 (wait for
 * its callback, or poll it), its output right away (as a sync node would), or an error. Attempt 1 of a cached node may
 * find its key claimed by another node run: it answers `cache-wait`, and the function body runs this again
 * (`cache:<id>:1:<k>`) after a wait, with the same attempt.
 */
export async function startAsyncAttempt(handle: Sql, env: AsyncEnv, runId: string, nodeId: string, attempt: number, plan: AsyncPlan, callNode: CallNode, options: ActionOptions): Promise<AsyncStep> {
  const sql = steady(handle);
  const begun = await beginAction(sql, env, runId, nodeId, options.skips, options.at ?? null, options.solo ? options.wire : null);
  if ("ended" in begun) return { kind: "ended", result: begun.ended };
  const { scope } = begun;
  const prepared = await prepareCall(sql, scope);
  if (prepared.kind !== "call") return { kind: "ended", result: await endPrepared(sql, scope, prepared, options) };
  const { version, input } = prepared;

  await sql`
    with nr as (
      insert into node_runs (id, run_id, node_id, iteration, node_type, label, node_version_id, attempt_count, input)
      values (${uuidv7()}, ${runId}, ${nodeId}, ${scope.iteration}::int, 'action', ${scope.label}, ${version.id}, ${attempt}, ${json(input)}::jsonb)
      on conflict (run_id, node_id, iteration) do update set attempt_count = greatest(node_runs.attempt_count, excluded.attempt_count)
      returning id
    )
    insert into attempts (id, node_run_id, attempt) select ${uuidv7()}::uuid, nr.id, ${attempt} from nr
    on conflict (node_run_id, attempt) do nothing`;
  const row = await readAttempt(sql, runId, nodeId, scope.iteration, attempt);
  if (!row) throw new Error("The attempt was just written.");
  if (row.accepted_at) return { kind: "accepted", nodeRunId: row.node_run_id };
  const replayed = await replayedAttempt(sql, scope, row, plan, attempt, options);
  if (replayed) return replayed;

  const headers = headersFor(runId, row.node_run_id, attempt);
  const envelope = envelopeFor(scope, version, input);
  const keyRequest = json({ headers, path: "/cache-key", body: envelope });
  const lease = (extraMs = 0) => leaseMs(plan.timeoutMs + plan.maxWaitMs + extraMs, retryDelayMs(plan.backoff, plan.baseDelayMs, attempt));
  const hitEnds = async (hit: Extract<CacheLookup, { kind: "hit" }>): Promise<AsyncStep> => {
    const done = await settleCacheHit(sql, scope, row.node_run_id, attempt, hit, keyRequest);
    return { kind: "ended", result: await afterNodeEnd(sql, scope, done.end, done.nodeOutput, options) };
  };
  if (attempt === 1 && row.waiting_since && row.cache_key) {
    // Attempt 1 waited for the node run that holds the claim on its key: ask again.
    const looked = await claimCache(sql, scope, row.node_run_id, row.cache_key, lease());
    if (looked.kind === "hit") return hitEnds(looked);
    if (looked.kind === "wait") return { kind: "cache-wait", eventId: looked.eventId, waitMs: looked.waitMs };
    await stopCacheWait(sql, scope, row.node_run_id, attempt);
  } else {
    // Attempt 1 of a cached node asks for its cache key: a hit ends the node run, a claim held elsewhere makes it wait.
    const keyTimeoutMs = attempt === 1 ? cacheKeyTimeoutMs(scope, version, plan.timeoutMs) : 0;
    const key = keyTimeoutMs ? await askCacheKey(sql, callNode, scope, version, envelope, row.node_run_id, attempt, keyTimeoutMs) : null;
    if (key) {
      const looked = await claimCache(sql, scope, row.node_run_id, key, lease(keyTimeoutMs));
      if (looked.kind === "hit") return hitEnds(looked);
      if (looked.kind === "wait") {
        await startCacheWait(sql, scope, row.node_run_id, attempt, looked, keyRequest);
        return { kind: "cache-wait", eventId: looked.eventId, waitMs: looked.waitMs };
      }
    } else if (attempt > 1) {
      await renewClaim(sql, scope, version, row.node_run_id, lease());
    }
  }
  // After the cache: a hit pays nothing. Without credits for the fee the node is not called.
  const unpaid = await payNodeRunFee(sql, scope, row.node_run_id);
  if (unpaid) return asyncAnswer(sql, scope, await settleAttempt(sql, scope, row.node_run_id, attempt, plan.maxAttempts, unpaid, {}, false), plan, attempt, options);
  // The job may run long after this call answers: its run token lasts the max wait too.
  const token = await tokenFor(scope, version, row.node_run_id, attempt, plan.timeoutMs + plan.maxWaitMs);
  const body: Record<string, unknown> = { ...envelope };
  if (plan.completion === "callback") {
    const exp = Math.floor((Date.now() + plan.maxWaitMs) / 1000) + CALLBACK_URL_GRACE_S;
    body.callback_url = await callbackUrl(env.ingressUrl, env.callbackSigningKey, row.node_run_id, attempt, exp);
  }
  const outcome = await callNode({
    scriptName: version.script_name,
    transport: version.transport,
    timeoutMs: plan.timeoutMs,
    headers: { ...headers, "X-XAAS-Resource-Token": token },
    body: JSON.stringify(body),
  });
  // What the attempt keeps: the callback URL works as a credential, so only its path.
  const keptBody = typeof body.callback_url === "string" ? { ...body, callback_url: body.callback_url.split("?")[0] } : body;
  const stored = { request: json({ headers, body: keptBody }), response: json(capped(outcome.kind === "response" ? { status: outcome.status, body: outcome.body } : { kind: outcome.kind })) };

  if (outcome.kind === "response" && outcome.status === 202) {
    const accepted = isRecord(outcome.body) ? outcome.body : {};
    const jobId = typeof accepted.job_id === "string" ? accepted.job_id.slice(0, 500) : null;
    const statusUrl = typeof accepted.status_url === "string" ? accepted.status_url : null;
    if (plan.completion === "polling" && !isNodePath(statusUrl)) {
      const verdict: NodeVerdict = {
        ok: false,
        retryable: false,
        httpStatus: 202,
        error: { code: "INVALID_ACCEPT", message: 'A polling node must answer 202 with a "status_url" path of its own (starting with "/").' },
      };
      return asyncAnswer(sql, scope, await settleAttempt(sql, scope, row.node_run_id, attempt, plan.maxAttempts, verdict, stored), plan, attempt, options);
    }
    const waiting = plan.completion === "callback" ? "waiting for its callback" : "polling it";
    await sql.transaction([
      ...scope.skipRows,
      sql`update attempts set http_status = 202, request = ${stored.request}::jsonb, response = ${stored.response}::jsonb, accepted_at = now(), job_id = ${jobId}, status_url = ${statusUrl}
          where id = ${row.id}`,
      sql`insert into run_logs (id, run_id, node_run_id, level, message) values (${uuidv7()}, ${runId}, ${row.node_run_id}, 'info', ${`Attempt ${attempt} accepted (202), ${waiting}`}) on conflict (id) do nothing`,
    ]);
    return { kind: "accepted", nodeRunId: row.node_run_id };
  }
  const settled = await settleAttempt(sql, scope, row.node_run_id, attempt, plan.maxAttempts, judgeNodeOutcome(outcome), stored);
  return asyncAnswer(sql, scope, settled, plan, attempt, options);
}

/**
 * After the wait for a callback (`done:<id>:<attempt>`): reads what the ingress recorded (through the node's
 * `POST /callback` when it reads its own callbacks), or the timeout, and ends the attempt.
 */
export async function completeAsyncAttempt(
  handle: Sql,
  env: AsyncEnv,
  runId: string,
  nodeId: string,
  attempt: number,
  plan: AsyncPlan,
  callNode: CallNode,
  timedOut: boolean,
  options: ActionOptions,
): Promise<AsyncStep> {
  const sql = steady(handle);
  const begun = await beginAction(sql, env, runId, nodeId, [], options.at ?? null, options.solo ? options.wire : null);
  if ("ended" in begun) return { kind: "ended", result: begun.ended };
  const { scope } = begun;
  const row = await readAttempt(sql, runId, nodeId, scope.iteration, attempt);
  if (!row) throw new Error(`Attempt ${attempt} of "${nodeId}" is missing.`);
  const replayed = await replayedAttempt(sql, scope, row, plan, attempt, options);
  if (replayed) return replayed;

  let verdict: NodeVerdict;
  const timedOutVersion = timedOut && !row.callback_at && plan.callbackHandler ? await loadVersion(sql, scope.node) : null;
  if (timedOutVersion?.transport === "runner") {
    // A node the runner does itself is told that its time is up: it may find the result after all, or stop the work.
    verdict = judgeNodeOutcome(await callAgain(callNode, scope, timedOutVersion, row, attempt, plan, "/timeout", "POST", {}));
  } else if (!row.callback_at || !row.callback) {
    verdict = timedOut
      ? { ok: false, retryable: true, httpStatus: null, error: { code: "TIMEOUT", message: `No callback came within ${Math.round(plan.maxWaitMs / 1000)} s.` } }
      : { ok: false, retryable: true, httpStatus: null, error: { code: "CALLBACK_MISSING", message: "The run was woken without a recorded callback." } };
  } else if (plan.callbackHandler) {
    const version = await loadVersion(sql, scope.node);
    if (!version) throw new Error("The node version was there when the attempt started.");
    const [nodeRun] = await sql`select input from node_runs where id = ${row.node_run_id}`;
    const outcome = await callAgain(callNode, scope, version, row, attempt, plan, "/callback", "POST", {
      job_id: row.job_id,
      payload: row.callback.body,
      headers: row.callback.headers,
      input: nodeRun?.input ?? {},
    });
    verdict = judgeNodeOutcome(outcome);
  } else {
    verdict = judgeCallbackBody(row.callback.body);
  }
  const settled = await settleAttempt(sql, scope, row.node_run_id, attempt, plan.maxAttempts, verdict, {});
  return asyncAnswer(sql, scope, settled, plan, attempt, options);
}

/** One poll of a polling node (`check:<id>:<attempt>:<poll>`): asks its status route and ends the attempt once the job is done. */
export async function pollAsyncAttempt(
  handle: Sql,
  env: AsyncEnv,
  runId: string,
  nodeId: string,
  attempt: number,
  poll: number,
  errors: number,
  plan: AsyncPlan,
  callNode: CallNode,
  options: ActionOptions,
): Promise<AsyncStep> {
  const sql = steady(handle);
  const begun = await beginAction(sql, env, runId, nodeId, [], options.at ?? null, options.solo ? options.wire : null);
  if ("ended" in begun) return { kind: "ended", result: begun.ended };
  const { scope } = begun;
  const row = await readAttempt(sql, runId, nodeId, scope.iteration, attempt);
  if (!row || !row.status_url || !row.accepted_at) throw new Error(`Attempt ${attempt} of "${nodeId}" was not accepted for polling.`);
  const replayed = await replayedAttempt(sql, scope, row, plan, attempt, options);
  if (replayed) return replayed;
  const maxPolls = plan.poll?.maxPolls ?? 1;
  const settle = async (verdict: NodeVerdict) =>
    asyncAnswer(sql, scope, await settleAttempt(sql, scope, row.node_run_id, attempt, plan.maxAttempts, verdict, {}), plan, attempt, options);
  const timeout = (message: string): NodeVerdict => ({ ok: false, retryable: true, httpStatus: null, error: { code: "TIMEOUT", message } });

  const version = await loadVersion(sql, scope.node);
  if (!version) throw new Error("The node version was there when the attempt started.");
  const outcome = await callAgain(callNode, scope, version, row, attempt, plan, row.status_url, "GET");
  await sql`update attempts set poll_count = poll_count + 1, last_polled_at = now() where id = ${row.id}`;
  const judged = judgePollOutcome(outcome);
  // The node is asked even after its max wait: the branches of a wave move together, so a poll can come late
  // because a sibling was waiting; a job that ended in time still counts. Only a job still running is a TIMEOUT.
  if (judged.kind === "ended") return settle(judged.verdict);
  if (new Date(row.accepted_at).getTime() + plan.maxWaitMs <= Date.now()) return settle(timeout(`The job did not end within ${Math.round(plan.maxWaitMs / 1000)} s.`));
  if (judged.kind === "unreachable" && errors + 1 >= POLL_ERRORS_IN_A_ROW) {
    return settle({ ok: false, retryable: true, httpStatus: null, error: { code: "POLL_FAILED", message: `The status route failed ${errors + 1} times in a row: ${judged.error.message}` } });
  }
  if (poll >= maxPolls) return settle(timeout(`The job did not end within ${maxPolls} polls.`));
  if (judged.kind === "unreachable") return { kind: "running", errors: errors + 1 };
  return { kind: "running", errors: 0, ...(judged.retryAfterMs !== undefined ? { retryAfterMs: judged.retryAfterMs } : {}) };
}

/** A path of the node itself, never a URL elsewhere: the runner only calls it through the node's binding. */
function isNodePath(value: string | null): value is string {
  return typeof value === "string" && value.length <= 500 && value.startsWith("/") && !value.startsWith("//") && !/[\s\\]/.test(value);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

/**
 * A node failed for good: the run fails with it. Unless the node lets the run continue (`onError: continue`, output
 * null), or it runs for an item of a For each that goes on when an item fails (only that item stops), or in a round of a
 * Loop that goes on when a round fails (the round is not met, the next one starts).
 */
async function finishAfterFailure(sql: Sql, scope: ActionScope, error: StoredError, nodeRunId?: string): Promise<StepResult> {
  const { runId, node, at, iteration } = scope;
  const label = node.data.label ?? node.id;
  if (node.data.settings.onError === "continue") {
    // An expression error or similar before the node ran: continue with a null output.
    await sql.transaction(writeNodeRuns(sql, runId, [{ id: node.id, type: "action", label, status: "warning", output: null, error, iteration }]));
    return { ends: [{ id: node.id, status: "warning" }], finished: false };
  }
  const container = at ? scope.graph.nodes.find((candidate) => candidate.id === at.loopId) : undefined;
  if (container?.type === "loop" && container.data.onRoundError === "next") {
    await sql.transaction([
      ...writeNodeRuns(sql, runId, [{ id: node.id, type: "action", label, status: "failed", error, iteration }]),
      sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'warn', ${`Round ${(iteration ?? 0) + 1} failed at "${label}": ${error.message}. The round is not met.`}) on conflict (id) do nothing`,
    ]);
    return { ends: [{ id: node.id, status: "failed" }], finished: false };
  }
  if (container?.type === "for_each" && container.data.onItemError === "continue") {
    await sql.transaction([
      ...writeNodeRuns(sql, runId, [{ id: node.id, type: "action", label, status: "failed", error, iteration }]),
      sql`insert into run_logs (id, run_id, level, message) values (${uuidv7()}, ${runId}, 'warn', ${`Item ${iteration} failed at "${label}": ${error.message}. The other items go on.`}) on conflict (id) do nothing`,
    ]);
    return { ends: [{ id: node.id, status: "failed" }], finished: false };
  }
  await failRunAt(sql, runId, nodeRunId ?? null, error);
  return { ends: [{ id: node.id, status: "failed" }], finished: true, failed: error };
}

// ---------------------------------------------------------------------------
// finish
// ---------------------------------------------------------------------------

/**
 * Stores the final status and output of a run. The output of a run that succeeded is the output
 * of the last action node that ended well. Does nothing if the run already ended.
 */
export async function finishRun(sql: Sql, runId: string, status: "succeeded" | "failed", error?: StoredError): Promise<void> {
  await sql`
    with ended as (
      update runs set status = ${status},
        output = case when ${status}::text = 'succeeded' then coalesce((
          select output from node_runs
          where run_id = ${runId} and status in ('succeeded', 'warning') and node_type = 'action'
          order by finished_at desc limit 1), 'null'::jsonb) else 'null'::jsonb end,
        error = ${error ? json(error) : null}::jsonb, finished_at = now()
      where id = ${runId} and status in ('queued', 'running')
      returning id
    )
    insert into run_logs (id, run_id, level, message) select ${uuidv7()}::uuid, id, ${status === "failed" ? "error" : "info"}, ${status === "failed" ? "Run failed" : "Run succeeded"} from ended`;
}

/** Last step when no node step ended the run: records leftover skipped nodes, then finishes. */
export async function finishWithSkips(sql: Sql, runId: string, status: "succeeded" | "failed", pendingSkips: string[], error?: StoredError): Promise<void> {
  if (pendingSkips.length) {
    const read = await readRun(sql, runId, null, () => needs());
    if (read) {
      const { graph } = read;
      if (graph) {
        const queries = writeNodeRuns(sql, runId, rowsForSkipped(graph, pendingSkips));
        if (queries.length) await sql.transaction(queries);
      }
    }
  }
  await finishRun(sql, runId, status, error);
}

/** Takes the run of a call (`runs.mode`), once: a request sent twice does not run it twice. */
export async function claimCall(sql: Sql, runId: string): Promise<boolean> {
  const rows = await sql`update runs set started_at = now() where id = ${runId}::uuid and mode = 'call' and status = 'queued' and started_at is null returning id`;
  return rows.length > 0;
}

/** What a call answers with once its run ended. */
export async function readCallResult(sql: Sql, runId: string): Promise<{ status: string; output: unknown; error: StoredError | null } | null> {
  const [row] = await sql`select status, output, error from runs where id = ${runId}::uuid`;
  return row ? { status: String(row.status), output: row.status === "succeeded" ? (row.output ?? null) : null, error: (row.error as StoredError | null) ?? null } : null;
}

/** Ends a run the engine gave up on (a step ran out of retries), with any node run still running. */
export async function failRun(sql: Sql, runId: string, error: StoredError): Promise<void> {
  await failRunAt(sql, runId, null, error);
}

export { emptyState };
