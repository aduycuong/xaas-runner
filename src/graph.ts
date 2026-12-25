// Workflow graph: format, validation, expressions, conditions and scheduling. Pure: no I/O.
//
// This file is declared three times, byte for byte: in workers/runner/src/graph.ts, in
// xaas-workflows/lib/workflows/graph.ts (the app validates and previews with it) and in
// workers/ingress/src/graph.ts (webhook filters and input mappings use its expressions and
// conditions). Change all together; the tests (graph.test.ts) are copied to the app and the runner.

import jsonata from "jsonata";
import { z } from "zod";

export type StoredError = { code: string; message: string };

// ---------------------------------------------------------------------------
// Format
// ---------------------------------------------------------------------------

/** Node ids end up in Upstash step names and in `{{ nodes.<id>.output }}` paths. */
export const nodeIdSchema = z.string().regex(/^[A-Za-z0-9_-]{1,64}$/, { error: "Node id must be 1-64 letters, digits, _ or -." });

export const operators = [
  "equals", "not_equals", "gt", "gte", "lt", "lte", "contains", "starts_with", "ends_with", "is_empty", "is_not_empty",
] as const;
export type Operator = (typeof operators)[number];

const conditionSchema = z.object({
  /** An expression (`{{ … }}`) or a literal. */
  left: z.unknown(),
  op: z.enum(operators),
  right: z.unknown().optional(),
});
export type Condition = z.infer<typeof conditionSchema>;

const positionSchema = z.object({ x: z.number(), y: z.number() }).optional();

const inputSchema = z.object({ mode: z.enum(["fixed", "expr"]), value: z.unknown() });

/**
 * What a node resource is chosen to be, by the resource's name: a secret or variable name, or a connection id (string);
 * an item of a connection (Drive file or folder, channel, chat, Page); a path in workspace files (`""` is the workspace
 * root, a folder only); the folders of ALLOWED_FOLDERS (`{ paths }`, app milestone 48; `vars` / `var`, milestone 52); the platform's key for a secret
 * the node declares `builtin` (paid in credits, milestone 32.6).
 * Same as the app's `lib/workflows/graph.ts`.
 */
const resourceChoiceSchema = z.union([
  z.string().min(1).max(64),
  z.object({ connectionId: z.uuid(), id: z.string().min(1).max(200) }),
  z.object({ path: z.string().max(500) }),
  // ALLOWED_FOLDERS (app milestone 48): the folders a node may read and write in; `vars` (milestone 52; the older `var`
  // is one): String variables whose values in the run's environment are more folders (folder-variable.ts).
  z.object({ paths: z.array(z.string().max(500)).max(50), var: z.string().regex(/^[A-Z][A-Z0-9_]{0,63}$/).optional(), vars: z.array(z.string().regex(/^[A-Z][A-Z0-9_]{0,63}$/)).max(10).optional() }),
  z.object({ builtin: z.literal(true) }),
]);

/** The choice of each resource by name; a node without resources has `{}`. */
const resourcesSchema = z.preprocess((value) => value ?? {}, z.record(z.string(), resourceChoiceSchema));
export type ResourceChoice = z.infer<typeof resourceChoiceSchema>;

const settingsSchema = z
  .object({
    onError: z.enum(["stop", "continue"]).default("stop"),
    /** Milliseconds; null inherits the node definition. */
    timeout: z.int().positive().nullable().default(null),
    /** Max attempts; null inherits the node definition. */
    maxAttempts: z.int().min(1).max(10).nullable().default(null),
    /** Async nodes: milliseconds from the 202 to the result; null inherits the node definition. Ignored for sync nodes. */
    maxWait: z.int().positive().nullable().default(null),
    /**
     * How long a run may reuse the output of an earlier run of this node with the same cache key: seconds, 0 does not
     * cache (default), -1 keeps it forever (until someone clears the node's cache). Nodes with manifest `cache` only.
     */
    cacheTtl: z.int().min(-1).default(0),
  })
  .default({ onError: "stop", timeout: null, maxAttempts: null, maxWait: null, cacheTtl: 0 });

const triggerNode = z.object({
  id: nodeIdSchema,
  type: z.literal("trigger"),
  position: positionSchema,
  /** A workflow has one trigger node; its triggers live on the Triggers page. Older graphs may still carry `triggerId`: it is dropped. */
  data: z.object({ label: z.string().optional() }).default({}),
});

const actionNode = z.object({
  id: nodeIdSchema,
  type: z.literal("action"),
  position: positionSchema,
  data: z.object({
    label: z.string().optional(),
    nodeKey: z.string().min(1),
    /** A concrete semver: "latest" is turned into a version when the workflow is published. */
    version: z.string().regex(/^\d+\.\d+\.\d+$/, { error: "Node version must be semver, e.g. 1.0.0." }),
    inputs: z.record(z.string(), inputSchema).default({}),
    settings: settingsSchema,
    disabled: z.boolean().default(false),
    /**
     * What the node may use from the workspace, keyed by the names of its `resources`: a secret or variable name, a
     * connection id, an item of a connection, a path in workspace files. Never values, and no environment: secrets and
     * variables take the value of the run's environment.
     */
    resources: resourcesSchema,
  }),
});

const ifNode = z.object({
  id: nodeIdSchema,
  type: z.literal("if"),
  position: positionSchema,
  data: z.object({ label: z.string().optional(), join: z.enum(["and", "or"]).default("and"), conditions: z.array(conditionSchema).min(1) }),
});

const switchNode = z.object({
  id: nodeIdSchema,
  type: z.literal("switch"),
  position: positionSchema,
  data: z.object({
    label: z.string().optional(),
    value: z.unknown(),
    cases: z.array(z.object({ id: nodeIdSchema, op: z.enum(operators), right: z.unknown().optional() })),
    /** Adds the `default` output, taken when no case matches. */
    fallback: z.boolean().default(true),
  }),
});

const mergeNode = z.object({
  id: nodeIdSchema,
  type: z.literal("merge"),
  position: positionSchema,
  /** `gather` ends the per-item branch of a For each: it runs once, with the output of its incoming node for every item. */
  data: z.object({ label: z.string().optional(), mode: z.enum(["all", "first", "gather"]).default("all") }).default({ mode: "all" }),
});

/**
 * Runs every node after its `each` output once per item of `items` (an array), up to a Merge in `gather` mode. For each
 * item its output is `{ item, index }`.
 */
const forEachNode = z.object({
  id: nodeIdSchema,
  type: z.literal("for_each"),
  position: positionSchema,
  data: z.object({
    label: z.string().optional(),
    /** An expression (`{{ … }}`) or a literal that gives an array. */
    items: z.unknown(),
    /** Items that run at the same time. */
    concurrency: z.int().min(1).max(20).default(5),
    /** More items than this fail the run at the For each. */
    maxItems: z.int().min(1).max(1000).default(500),
    /** `stop`: an item that fails fails the run. `continue`: the item stops there and the other items go on. */
    onItemError: z.enum(["stop", "continue"]).default("stop"),
  }),
});

/**
 * Opens a Loop until: every node after its `round` output, up to an Until, runs again round after round (one round at a
 * time) until the Until's check passes or `maxRounds` is reached. For each round its output is `{ round, previous, history }`.
 */
const loopNode = z.object({
  id: nodeIdSchema,
  type: z.literal("loop"),
  position: positionSchema,
  data: z.object({
    label: z.string().optional(),
    /** Rounds at most; after the last one the Until leaves by `exhausted`. */
    maxRounds: z.int().min(1).max(20).default(3),
    /** `stop`: a node of the round that fails fails the run. `next`: the round is not met (the error is its reason) and the next round starts. */
    onRoundError: z.enum(["stop", "next"]).default("stop"),
  }),
});

/**
 * Ends a Loop until. After each round it reads `until` (met when it gives `true`), `reason` (why the round was not met) and
 * `result` (what the round made). Leaves by `done` when a round is met, by `exhausted` when no round was.
 */
const untilNode = z.object({
  id: nodeIdSchema,
  type: z.literal("until"),
  position: positionSchema,
  data: z.object({
    label: z.string().optional(),
    /** An expression (`{{ … }}`) or a literal: the round is met when it gives `true`. */
    until: z.unknown(),
    /** Why the round was not met: the next round reads it as `nodes.<loop>.output.previous.reason`. */
    reason: z.unknown().optional(),
    /** What the round made: the next round reads it as `previous.result`, the nodes after the loop as `nodes.<until>.output.result`. */
    result: z.unknown().optional(),
  }),
});

const nodeSchema = z.discriminatedUnion("type", [triggerNode, actionNode, ifNode, switchNode, mergeNode, forEachNode, loopNode, untilNode]);

const edgeSchema = z.object({
  id: z.string().optional(),
  source: nodeIdSchema,
  sourceHandle: z.string().default("out"),
  target: nodeIdSchema,
  targetHandle: z.string().default("in"),
});

/**
 * The input schema of a workflow: a JSON Schema (draft 2020-12) of the run input, what nodes read as `{{ input.… }}`. Every
 * trigger's mapping must make it; Run, Test, Fire now and webhook calls are checked against it. A workspace file or folder
 * is a string with `format: "workspace-file"` / `"workspace-folder"` (its path).
 */
export const inputSchemaSchema = z
  .record(z.string(), z.unknown())
  .refine((schema) => schema.type === "object", { error: 'The input schema must describe an object ("type": "object").' })
  .refine((schema) => JSON.stringify(schema).length <= 64 * 1024, { error: "The input schema is too large (64 KB at most)." });

/** Shape of `workflow_versions.definition`. `position` and other editor data are ignored by the runner. */
export const graphSchema = z.object({
  nodes: z.array(nodeSchema).min(1),
  edges: z.array(edgeSchema).default([]),
  /** The input schema of the workflow (see `inputSchemaSchema`); without it any input is accepted. */
  inputSchema: inputSchemaSchema.optional(),
});

export type Graph = z.infer<typeof graphSchema>;
export type GraphNode = Graph["nodes"][number];
export type GraphEdge = Graph["edges"][number];
export type ActionNode = z.infer<typeof actionNode>;
export type IfNode = z.infer<typeof ifNode>;
export type SwitchNode = z.infer<typeof switchNode>;
export type MergeNode = z.infer<typeof mergeNode>;
export type ForEachNode = z.infer<typeof forEachNode>;
export type LoopNode = z.infer<typeof loopNode>;
export type UntilNode = z.infer<typeof untilNode>;

export type Issue = { nodeId: string | null; path: string; message: string };

// ---------------------------------------------------------------------------
// Expressions: the inside of each `{{ … }}` is JSONata (https://jsonata.org), read against the scope
// `{ input, trigger, nodes, run, vars }`: {{ input.x }} · {{ trigger.body.x }} · {{ nodes.<id>.output.items[0].name }}
// · {{ vars.API_BASE }} · {{ "Hi " & input.name }} · {{ input.vip ? "VIP" : "guest" }} · {{ $number(input.age) }} · {{ $count(nodes.a.output.items) }}.
// A node id or field that is not a plain name goes in backticks: {{ nodes.`my-node`.output }}.
// ---------------------------------------------------------------------------

export type Scope = {
  /** The input of the run: what the trigger made of the call (its mapping, or the whole body). */
  input: unknown;
  /** The raw data of the call that started the run: `{ body, headers, query }`, plus `scheduledAt` for a schedule. */
  trigger: unknown;
  run: { id: string; no: number | null; env: string };
  nodes: Record<string, { output: unknown }>;
  /**
   * The workspace variables the expressions read, by name: the value of the run's environment, else the default, read as
   * the variable's type (`variableValue`). A variable without a value is absent. Secrets are never here.
   */
  vars: Record<string, unknown>;
};

/** An expression cannot be read, names a value that is missing, fails, or uses something not available. Retrying cannot fix it. */
export class ExpressionError extends Error {}

/** A path an expression reads from the scope: `nodes.a.output.items[0]` is root `nodes`, segments `["a", "output", "items", 0]`. */
export type ExpressionRef = { root: string; segments: (string | number)[] };

/** One piece of a text: plain text, or the inside of one `{{ … }}`. */
export type TemplatePart = { kind: "text"; text: string } | { kind: "expr"; source: string };

const ROOTS = ["input", "trigger", "nodes", "run", "vars"];
/** Evaluation steps allowed for one expression (Workers stop the clock during CPU work, so steps, not time). */
const MAX_STEPS = 100_000;
/**
 * Evaluation steps open at once, against runaway recursion (each open step holds about 2 KB, so 5,000 is about 10 MB).
 * Not a nesting depth: JSONata evaluates array items and group values in parallel (Promise.all), so `items{id: $}`
 * over N keys keeps about N steps open side by side. One shared counter cannot tell siblings from nesting, so the
 * limit is sized for memory, which is what both cost.
 */
const MAX_OPEN = 5_000;
const ENTRY_HOOK = Symbol.for("jsonata.__evaluate_entry");
const EXIT_HOOK = Symbol.for("jsonata.__evaluate_exit");

type Ast = { type?: string; value?: unknown; steps?: Ast[]; stages?: Ast[]; expr?: Ast; [key: string]: unknown };
type JsonataError = { code?: string; message?: string; position?: number; token?: string };

function describe(error: unknown): string {
  const { message, position, token } = (error ?? {}) as JsonataError;
  const where = typeof position === "number" ? ` (at ${position}${token ? `, near "${token}"` : ""})` : "";
  return `${message ?? String(error)}${where}`;
}

/** Characters of a JSONata name or number (`$` starts variables and functions). */
const NAME_CHAR = /[\p{L}\p{N}_$]/u;
/** Words after which a `/` starts a regex, like after an operator. */
const OPERATOR_WORDS = new Set(["and", "or", "in"]);

/**
 * The index of the `/` that closes a JSONata regex whose pattern starts at `start`, or -1. Like the JSONata lexer, a `/` closes
 * the regex when it is not escaped and every `(`, `[`, `{` before it in the pattern is closed, so quotes inside are plain characters.
 */
function regexEnd(text: string, start: number): number {
  let depth = 0;
  for (let i = start; i < text.length; i++) {
    const c = text[i];
    if (c === "\\") i++;
    else if (c === "/" && depth === 0) return i;
    else if (c === "(" || c === "[" || c === "{") depth++;
    else if (c === ")" || c === "]" || c === "}") depth--;
  }
  return -1;
}

/**
 * The index of the `}}` that closes the expression starting at `start`, or -1. Skips strings, backtick names, comments and regex
 * literals, and balances braces. A `/` starts a regex where an operand is expected (as the JSONata lexer reads it): at the start,
 * after an operator, `(`, `[`, `{`, `,`, `:`, `;` or `and`/`or`/`in`; after a name, number, `)`, `]`, `}` or string it divides.
 */
function expressionEnd(text: string, start: number): number {
  let depth = 0;
  let operand = false;
  for (let i = start; i < text.length; i++) {
    const c = text[i];
    if (c === " " || c === "\t" || c === "\n" || c === "\r" || c === "\v") continue;
    if (c === "/" && text[i + 1] === "*") {
      const close = text.indexOf("*/", i + 2);
      if (close < 0) return -1;
      i = close + 1;
    } else if (c === "/" && !operand) {
      const close = regexEnd(text, i + 1);
      if (close < 0) return -1;
      i = close;
      while (text[i + 1] === "i" || text[i + 1] === "m") i++;
      operand = true;
    } else if (c === '"' || c === "'" || c === "`") {
      let j = i + 1;
      while (j < text.length && text[j] !== c) j += text[j] === "\\" && c !== "`" ? 2 : 1;
      if (j >= text.length) return -1;
      i = j;
      operand = true;
    } else if (NAME_CHAR.test(c)) {
      let j = i;
      while (j < text.length && NAME_CHAR.test(text[j])) j++;
      operand = !OPERATOR_WORDS.has(text.slice(i, j));
      i = j - 1;
    } else if (c === "}" && depth === 0) {
      if (text[i + 1] === "}") return i;
      operand = true;
    } else {
      if (c === "{") depth++;
      else if (c === "}") depth--;
      operand = c === ")" || c === "]" || c === "}";
    }
  }
  return -1;
}

/**
 * Splits a text into plain text and `{{ … }}` expressions. Braces, quoted strings, comments and regex literals inside an expression
 * are skipped, so `{{ {"a": {"b": 1}} }}` and `{{ $match(x, /["'}]/) }}` are one expression each. An unclosed `{{` is plain text
 * (`unclosedExpression` finds it).
 */
export function templateParts(text: string): TemplatePart[] {
  const parts: TemplatePart[] = [];
  let from = 0;
  let open = text.indexOf("{{");
  while (open >= 0) {
    const end = expressionEnd(text, open + 2);
    if (end < 0) break;
    if (open > from) parts.push({ kind: "text", text: text.slice(from, open) });
    parts.push({ kind: "expr", source: text.slice(open + 2, end) });
    from = end + 2;
    open = text.indexOf("{{", from);
  }
  if (from < text.length) parts.push({ kind: "text", text: text.slice(from) });
  return parts;
}

/**
 * The first `{{ …` inside a value that does not close (an unended string or regex, or a missing `}}`), up to 60 characters, or
 * null. Such text is plain text to `templateParts`, so the expression would not run: the graph check reports it.
 */
export function unclosedExpression(value: unknown): string | null {
  if (typeof value === "string") {
    for (const part of templateParts(value)) {
      const open = part.kind === "text" ? part.text.indexOf("{{") : -1;
      if (open >= 0) {
        const rest = part.kind === "text" ? part.text.slice(open) : "";
        return rest.length > 60 ? `${rest.slice(0, 60)}…` : rest;
      }
    }
    return null;
  }
  const items = Array.isArray(value) ? value : value !== null && typeof value === "object" ? Object.values(value) : [];
  for (const item of items) {
    const found = unclosedExpression(item);
    if (found !== null) return found;
  }
  return null;
}

/** The leading names and fixed indexes of a path that starts at a root name. */
function refOf(steps: Ast[]): ExpressionRef {
  const segments: (string | number)[] = [];
  for (let i = 0; i < steps.length; i++) {
    const step = steps[i];
    if (step.type !== "name" || typeof step.value !== "string") break;
    if (i > 0) segments.push(step.value);
    const stages = step.stages ?? [];
    const index = stages.length === 1 && stages[0].type === "filter" && stages[0].expr?.type === "number" ? stages[0].expr.value : undefined;
    if (stages.length > 0) {
      if (typeof index !== "number" || !Number.isInteger(index) || index < 0) break;
      segments.push(index);
    }
    if (step.group || step.focus || step.index || step.tuple) break;
  }
  return { root: steps[0].value as string, segments };
}

/**
 * Collects the paths an expression reads from the scope. Names at the top level (and in function arguments,
 * conditions, blocks, constructors) start at the scope; names inside a filter or after a step are relative.
 */
function collectRefs(node: unknown, top: boolean, refs: ExpressionRef[]): void {
  if (Array.isArray(node)) {
    for (const item of node) collectRefs(item, top, refs);
    return;
  }
  if (node === null || typeof node !== "object") return;
  const ast = node as Ast;
  if (ast.type === "path" && Array.isArray(ast.steps) && ast.steps.length > 0) {
    const [first, ...rest] = ast.steps;
    if (top && first.type === "name") {
      refs.push(refOf(ast.steps));
      for (const [key, value] of Object.entries(first)) if (key !== "value" && key !== "type") collectRefs(value, false, refs);
    } else collectRefs(first, top, refs);
    collectRefs(rest, false, refs);
    for (const [key, value] of Object.entries(ast)) if (key !== "steps") collectRefs(value, false, refs);
    return;
  }
  if (top && ast.type === "name" && typeof ast.value === "string") {
    refs.push({ root: ast.value, segments: [] });
    return;
  }
  for (const [key, value] of Object.entries(ast)) if (key !== "position") collectRefs(value, top, refs);
}

function compile(source: string): { expression: ReturnType<typeof jsonata>; refs: ExpressionRef[] } {
  const text = source.trim();
  if (!text) throw new ExpressionError(`"{{ }}" is empty.`);
  let expression: ReturnType<typeof jsonata>;
  try {
    expression = jsonata(text);
  } catch (error) {
    throw new ExpressionError(`"{{ ${text} }}" cannot be read: ${describe(error)}.`);
  }
  const refs: ExpressionRef[] = [];
  collectRefs(expression.ast(), true, refs);
  for (const { root, segments } of refs) {
    if (root === "secrets") throw new ExpressionError(`"secrets" is not an expression: a node reads secrets by name (its Resources tab), in the environment of the run.`);
    if (root === "files") throw new ExpressionError(`"files" is not an expression: choose the file or its folder in the node's Resources tab.`);
    if (!ROOTS.includes(root)) throw new ExpressionError(`Unknown source "${root}" in "{{ ${text} }}". Use input, trigger, nodes, run or vars.`);
    if (root === "nodes" && (typeof segments[0] !== "string" || segments[1] !== "output")) {
      throw new ExpressionError(`"{{ ${text} }}" must look like nodes.<id>.output...`);
    }
    if (root === "vars" && typeof segments[0] !== "string") throw new ExpressionError(`"{{ ${text} }}" must look like vars.<NAME>...`);
  }
  return { expression, refs };
}

/** Checks the inside of one `{{ … }}` (JSONata syntax, known sources) and lists the paths it reads. */
export function parseExpression(source: string): ExpressionRef[] {
  return compile(source).refs;
}

/**
 * How `resolveValue` treats a value that is not there. `strict` (required action inputs): a missing value or a
 * failed evaluation is an error. `optional` (optional action inputs): a path that finds nothing gives `undefined`,
 * a failed evaluation is still an error. `lenient` (conditions, webhook mappings): `undefined` for both.
 * An expression that cannot be read is an error in every mode.
 */
export type ResolveMode = "strict" | "optional" | "lenient";

async function evaluateToken(source: string, scope: Scope, mode: ResolveMode): Promise<unknown> {
  const { expression } = compile(source);
  let steps = 0;
  let open = 0;
  expression.assign(ENTRY_HOOK as unknown as string, () => {
    steps++;
    open++;
    if (steps > MAX_STEPS) throw { code: "BUDGET", message: `The expression took more than ${MAX_STEPS} steps.` };
    if (open > MAX_OPEN) throw { code: "BUDGET", message: `The expression had more than ${MAX_OPEN} steps open at once (runaway recursion?)` };
  });
  expression.assign(EXIT_HOOK as unknown as string, () => {
    open--;
  });
  let value: unknown;
  try {
    value = await expression.evaluate(scope);
  } catch (error) {
    if (mode === "lenient") return undefined;
    throw new ExpressionError(`"{{ ${source.trim()} }}" failed: ${describe(error)}.`);
  }
  // JSONata sequences carry hidden flags and a function is not data: a JSON round trip gives plain values.
  const json = value === undefined ? undefined : JSON.stringify(value);
  if (json !== undefined) return JSON.parse(json);
  if (mode === "strict") throw new ExpressionError(`"{{ ${source.trim()} }}" has no value.`);
  return undefined;
}

/**
 * Whether the inside of a `{{ … }}` starts with `$item` or `$index`: a token of a Dynamic fields block (Ask human), filled
 * per item by the app when it opens the request. The runner leaves it as written: not evaluated, not checked.
 */
export function isItemToken(source: string): boolean {
  return /^\s*\$(item|index)\b/.test(source);
}

/**
 * Replaces expressions in a JSON value. A string that is one expression keeps the type of its
 * value; inside a longer string values become text (`undefined` becomes ""). `mode` says what a
 * missing value or a failed evaluation does (see `ResolveMode`). Item tokens (`isItemToken`) stay
 * as written: a string that is one item token is returned unchanged.
 */
export async function resolveValue(value: unknown, scope: Scope, mode: ResolveMode = "strict"): Promise<unknown> {
  if (typeof value === "string") {
    const parts = templateParts(value);
    const expressions = parts.filter((part) => part.kind === "expr");
    if (expressions.length === 0) return value;
    if (expressions.length === 1 && parts.every((part) => part.kind === "expr" || part.text.trim() === "")) {
      if (isItemToken(expressions[0].source)) return value;
      return evaluateToken(expressions[0].source, scope, mode);
    }
    let out = "";
    for (const part of parts) {
      if (part.kind === "text") out += part.text;
      else if (isItemToken(part.source)) out += `{{${part.source}}}`;
      else {
        const found = await evaluateToken(part.source, scope, mode);
        out += found === undefined ? "" : typeof found === "string" ? found : JSON.stringify(found);
      }
    }
    return out;
  }
  if (Array.isArray(value)) return Promise.all(value.map((item) => resolveValue(item, scope, mode)));
  if (value !== null && typeof value === "object") {
    const entries = await Promise.all(Object.entries(value).map(async ([key, item]) => [key, await resolveValue(item, scope, mode)] as const));
    return Object.fromEntries(entries);
  }
  return value;
}

/** Every `{{ … }}` source inside a value, for checking references without running anything. Item tokens are skipped. */
export function collectExpressions(value: unknown): string[] {
  if (typeof value === "string") return templateParts(value).flatMap((part) => (part.kind === "expr" && !isItemToken(part.source) ? [part.source] : []));
  if (Array.isArray(value)) return value.flatMap(collectExpressions);
  if (value !== null && typeof value === "object") return Object.values(value).flatMap(collectExpressions);
  return [];
}

/**
 * The names of the workspace variables the expressions inside a value read (`{{ vars.NAME… }}`), sorted. Expressions that
 * cannot be read are skipped (the graph check reports them). Used to load only the variables a run needs.
 */
export function variableNames(value: unknown): string[] {
  const names = new Set<string>();
  for (const source of collectExpressions(value)) {
    try {
      for (const ref of parseExpression(source)) if (ref.root === "vars" && typeof ref.segments[0] === "string") names.add(ref.segments[0]);
    } catch (error) {
      if (!(error instanceof ExpressionError)) throw error;
    }
  }
  return [...names].sort();
}

/** A stored variable value (canonical text of its type: `30`, `true`, JSON) read as its type; undefined when it does not read. */
export function variableValue(type: string, text: string): unknown {
  if (type === "number") {
    const number = Number(text);
    return text.trim() === "" || !Number.isFinite(number) ? undefined : number;
  }
  if (type === "boolean") return text === "true" ? true : text === "false" ? false : undefined;
  if (type === "json") {
    try {
      return JSON.parse(text);
    } catch {
      return undefined;
    }
  }
  return text;
}

/**
 * Resolves the `inputs` of an action: `fixed` values are used as written, `expr` values are expressions.
 * An input the node requires (`required`, from its input schema) fails on a missing value; an optional one
 * gets `undefined` where a path finds nothing. Without `required` every input is treated as required.
 */
export async function resolveInputs(inputs: ActionNode["data"]["inputs"], scope: Scope, required?: readonly string[]): Promise<Record<string, unknown>> {
  const out: Record<string, unknown> = {};
  for (const [name, input] of Object.entries(inputs)) {
    const mode: ResolveMode = !required || required.includes(name) ? "strict" : "optional";
    try {
      out[name] = input.mode === "expr" ? await resolveValue(input.value, scope, mode) : input.value;
    } catch (error) {
      if (error instanceof ExpressionError) throw new ExpressionError(`Input "${name}": ${error.message}`);
      throw error;
    }
  }
  return out;
}

// ---------------------------------------------------------------------------
// Conditions
// ---------------------------------------------------------------------------

const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

function isEmpty(value: unknown): boolean {
  if (value === undefined || value === null || value === "") return true;
  if (Array.isArray(value)) return value.length === 0;
  if (typeof value === "object") return Object.keys(value as object).length === 0;
  return false;
}

/** Compares two resolved values. Ordering operators are false when the types differ. */
export function compare(op: Operator, left: unknown, right: unknown): boolean {
  switch (op) {
    case "equals": return same(left, right);
    case "not_equals": return !same(left, right);
    case "is_empty": return isEmpty(left);
    case "is_not_empty": return !isEmpty(left);
    case "contains":
      if (typeof left === "string") return typeof right === "string" && left.includes(right);
      return Array.isArray(left) && left.some((item) => same(item, right));
    case "starts_with": return typeof left === "string" && typeof right === "string" && left.startsWith(right);
    case "ends_with": return typeof left === "string" && typeof right === "string" && left.endsWith(right);
    default: {
      let order: number;
      if (typeof left === "number" && typeof right === "number") order = left - right;
      else if (typeof left === "string" && typeof right === "string") order = left < right ? -1 : left > right ? 1 : 0;
      else return false;
      if (op === "gt") return order > 0;
      if (op === "gte") return order >= 0;
      if (op === "lt") return order < 0;
      return order <= 0;
    }
  }
}

/** A missing value, or one whose expression fails, counts as empty here: `is_empty` is true and comparisons are false. */
async function resolveLenient(value: unknown, scope: Scope): Promise<unknown> {
  try {
    return await resolveValue(value, scope, "lenient");
  } catch (error) {
    if (error instanceof ExpressionError) return undefined;
    throw error;
  }
}

/** What an Until kept for one round of its Loop. `reason` is null when the round was met. */
export type RoundRecord = { round: number; met: boolean; result: unknown; reason: unknown };

/** Checks round `round` of a Loop with the scope of that round: met when `until` gives `true` (a boolean). */
export async function evaluateUntil(node: UntilNode, round: number, scope: Scope): Promise<RoundRecord> {
  const met = (await resolveLenient(node.data.until, scope)) === true;
  const result = (await resolveLenient(node.data.result, scope)) ?? null;
  const reason = met ? null : ((await resolveLenient(node.data.reason, scope)) ?? null);
  return { round, met, result, reason };
}

/** Handle (`true` / `false`) an `if` node takes. */
export async function evaluateIf(node: IfNode, scope: Scope): Promise<"true" | "false"> {
  const results: boolean[] = [];
  for (const c of node.data.conditions) results.push(compare(c.op, await resolveLenient(c.left, scope), await resolveLenient(c.right, scope)));
  return (node.data.join === "and" ? results.every(Boolean) : results.some(Boolean)) ? "true" : "false";
}

/** Handle a `switch` node takes: the first matching case, `default`, or null when nothing matches and there is no default. */
export async function evaluateSwitch(node: SwitchNode, scope: Scope): Promise<string | null> {
  const value = await resolveLenient(node.data.value, scope);
  for (const c of node.data.cases) if (compare(c.op, value, await resolveLenient(c.right, scope))) return c.id;
  return node.data.fallback ? "default" : null;
}

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

/** Handles a node offers on its right side. */
export function outputHandles(node: GraphNode): string[] {
  if (node.type === "if") return ["true", "false"];
  if (node.type === "switch") return [...node.data.cases.map((c) => c.id), ...(node.data.fallback ? ["default"] : [])];
  if (node.type === "for_each") return ["each"];
  if (node.type === "loop") return ["round"];
  if (node.type === "until") return ["done", "exhausted"];
  return ["out"];
}

function expressionsOf(node: GraphNode): unknown[] {
  if (node.type === "action") return Object.values(node.data.inputs).filter((i) => i.mode === "expr").map((i) => i.value);
  if (node.type === "if") return node.data.conditions.flatMap((c) => [c.left, c.right]);
  if (node.type === "switch") return [node.data.value, ...node.data.cases.map((c) => c.right)];
  if (node.type === "for_each") return [node.data.items];
  if (node.type === "until") return [node.data.until, node.data.reason, node.data.result];
  return [];
}

// ---------------------------------------------------------------------------
// For each: the per-item branch
// ---------------------------------------------------------------------------

const isGather = (node: GraphNode | undefined): boolean => node?.type === "merge" && node.data.mode === "gather";

/** Whether an edge leaves a For each by its `each` output. A Switch case may have the same id, so the name alone does not tell. */
export const isItemEdge = (graph: Pick<Graph, "nodes">, edge: Pick<GraphEdge, "source" | "sourceHandle">): boolean =>
  edge.sourceHandle === "each" && graph.nodes.some((node) => node.id === edge.source && node.type === "for_each");

/** Whether an edge leaves a Loop by its `round` output (a Switch case may have the same id). */
export const isRoundEdge = (graph: Pick<Graph, "nodes">, edge: Pick<GraphEdge, "source" | "sourceHandle">): boolean =>
  edge.sourceHandle === "round" && graph.nodes.some((node) => node.id === edge.source && node.type === "loop");

/**
 * The per-item branch of every For each: each node reached from its `each` output, up to (not including) a Merge in
 * `gather` mode, mapped to the id of the For each. These nodes run once per item. Without a gather the branch runs to the end.
 */
export function loopOf(graph: Pick<Graph, "nodes" | "edges">): Map<string, string> {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const loop = new Map<string, string>();
  for (const start of graph.edges) {
    if (!isItemEdge(graph, start)) continue;
    const walk = [start.target];
    while (walk.length) {
      const id = walk.shift() as string;
      if (loop.has(id) || isGather(byId.get(id)) || !byId.has(id)) continue;
      loop.set(id, start.source);
      for (const edge of graph.edges) if (edge.source === id) walk.push(edge.target);
    }
  }
  return loop;
}

/**
 * The graph the run walks outside the loops: the loop nodes are left out, and the edge from a loop into its gather
 * becomes an edge from the For each. A For each ends there once every item is done.
 */
export function outerGraph(graph: Graph): Graph {
  const loop = loopOf(graph);
  const round = roundOf(graph);
  const inside = (id: string) => loop.has(id) || round.has(id);
  const edges: GraphEdge[] = [];
  for (const edge of graph.edges) {
    if (inside(edge.target) || isItemEdge(graph, edge) || isRoundEdge(graph, edge)) continue;
    // From a per-item branch into its gather, or from a round into its Until: from the For each / Loop, once it has ended.
    const container = loop.get(edge.source) ?? round.get(edge.source);
    if (container) edges.push({ ...edge, source: container, sourceHandle: "out" });
    else edges.push(edge);
  }
  return { ...graph, nodes: graph.nodes.filter((node) => !inside(node.id)), edges };
}

/** The graph one item walks: the For each (already ended, like a trigger) and the nodes of its loop. */
export function loopGraph(graph: Graph, forEachId: string): Graph {
  const loop = loopOf(graph);
  const inLoop = (id: string) => loop.get(id) === forEachId;
  return {
    ...graph,
    nodes: graph.nodes.filter((node) => node.id === forEachId || inLoop(node.id)),
    edges: graph.edges.filter((edge) => inLoop(edge.target) && (inLoop(edge.source) || edge.source === forEachId)),
  };
}

/** The state an item (or a round of a Loop) starts from: its For each (Loop) has ended. */
export function itemStartState(forEachId: string): RunState {
  const state = emptyState();
  state.status.set(forEachId, "succeeded");
  return state;
}

/** Output of a `gather` Merge. `results` and `errors` are in item order; `results[i]` is null when item `i` did not get there. */
export function gatherOutput(results: unknown[], errors: { index: number; item: unknown; node: string; error: StoredError }[]) {
  return { results, errors, count: results.length };
}

// ---------------------------------------------------------------------------
// Loop until
// ---------------------------------------------------------------------------

/**
 * The round of every Loop: each node reached from its `round` output, up to (not including) an Until, mapped to the id of
 * the Loop. These nodes run once per round.
 */
export function roundOf(graph: Pick<Graph, "nodes" | "edges">): Map<string, string> {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const round = new Map<string, string>();
  for (const start of graph.edges) {
    if (!isRoundEdge(graph, start)) continue;
    const walk = [start.target];
    while (walk.length) {
      const id = walk.shift() as string;
      if (round.has(id) || byId.get(id)?.type === "until" || !byId.has(id)) continue;
      round.set(id, start.source);
      for (const edge of graph.edges) if (edge.source === id) walk.push(edge.target);
    }
  }
  return round;
}

/** The Until that ends a Loop: the one a node of its round leads into. Null when there is none yet. */
export function untilOf(graph: Pick<Graph, "nodes" | "edges">, loopId: string, round = roundOf(graph)): string | null {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  for (const edge of graph.edges) if (round.get(edge.source) === loopId && byId.get(edge.target)?.type === "until") return edge.target;
  return null;
}

/** The graph one round walks: the Loop (already ended, like a trigger) and the nodes of its round. */
export function roundGraph(graph: Graph, loopId: string): Graph {
  const round = roundOf(graph);
  const inRound = (id: string) => round.get(id) === loopId;
  return {
    ...graph,
    nodes: graph.nodes.filter((node) => node.id === loopId || inRound(node.id)),
    edges: graph.edges.filter((edge) => inRound(edge.target) && (inRound(edge.source) || edge.source === loopId)),
  };
}

/** The state a round starts from: its Loop has started, like the trigger of a run. */
export const roundStartState = (loopId: string): RunState => itemStartState(loopId);

/** Output of a Loop for round `round` (from 1), from the records of the rounds before it. */
export function roundOutput(round: number, history: RoundRecord[]) {
  const before = history.slice(0, round - 1);
  return { round, previous: before.at(-1) ?? null, history: before };
}

/** Output of an Until once its Loop is over: whether a round was met, how many ran, the last round's result, every record. */
export function untilOutput(history: RoundRecord[]) {
  const last = history.at(-1);
  return { met: last?.met ?? false, rounds: history.length, result: last?.result ?? null, history };
}

/** Everything wrong with a graph, in the order found. Empty means it is valid. Same result in app and runner. */
export function validateGraph(input: unknown): { graph: Graph | null; issues: Issue[] } {
  const parsed = graphSchema.safeParse(input);
  if (!parsed.success) {
    return {
      graph: null,
      issues: parsed.error.issues.map((issue) => ({ nodeId: null, path: issue.path.join("."), message: issue.message })),
    };
  }
  const graph = parsed.data;
  const issues: Issue[] = [];
  const add = (nodeId: string | null, path: string, message: string) => issues.push({ nodeId, path, message });

  const byId = new Map<string, GraphNode>();
  for (const node of graph.nodes) {
    if (byId.has(node.id)) add(node.id, "nodes", `Duplicate node id "${node.id}".`);
    byId.set(node.id, node);
  }

  const incoming = new Map<string, GraphEdge[]>();
  const outgoing = new Map<string, GraphEdge[]>();
  graph.edges.forEach((edge, index) => {
    const path = `edges.${index}`;
    const source = byId.get(edge.source);
    const target = byId.get(edge.target);
    if (!source) add(null, path, `Edge starts at unknown node "${edge.source}".`);
    if (!target) add(null, path, `Edge ends at unknown node "${edge.target}".`);
    if (!source || !target) return;
    if (!outputHandles(source).includes(edge.sourceHandle)) add(source.id, path, `Node "${source.id}" has no output "${edge.sourceHandle}".`);
    if (edge.targetHandle !== "in") add(target.id, path, `Node "${target.id}" has no input "${edge.targetHandle}".`);
    if (target.type === "trigger") add(target.id, path, `A trigger cannot have incoming edges ("${target.id}").`);
    incoming.set(target.id, [...(incoming.get(target.id) ?? []), edge]);
    outgoing.set(source.id, [...(outgoing.get(source.id) ?? []), edge]);
  });

  const triggers = graph.nodes.filter((node) => node.type === "trigger");
  if (triggers.length === 0) add(null, "nodes", "The workflow needs a trigger.");

  const loop = loopOf(graph);
  const round = roundOf(graph);
  const untilFor = new Map(graph.nodes.filter((node) => node.type === "loop").map((node) => [node.id, untilOf(graph, node.id, round)]));
  for (const node of graph.nodes) {
    if (node.type === "action" && node.data.disabled) {
      add(node.id, "nodes", `Node "${node.id}" is disabled: enable it or remove it before publishing.`);
    }
    const ins = incoming.get(node.id) ?? [];
    if (node.type === "merge" && node.data.mode !== "gather") {
      if (ins.length < 2) add(node.id, "nodes", `Merge "${node.id}" needs at least two incoming edges.`);
      if (node.data.mode === "first") add(node.id, "nodes", `Merge "${node.id}": "first to finish" is not supported yet.`);
    }
    if (node.type === "merge" && node.data.mode === "gather") {
      const from = ins[0] && (loop.get(ins[0].source) ?? (isItemEdge(graph, ins[0]) ? ins[0].source : undefined));
      if (ins.length !== 1 || !from) add(node.id, "nodes", `Merge "${node.id}" gathers items: it needs exactly one incoming edge, from a node of the per-item branch of a For each.`);
    }
    if (node.type === "for_each" && loop.has(node.id)) {
      add(node.id, "nodes", `For each "${node.id}" runs per item of For each "${loop.get(node.id)}": a For each inside a For each is not supported yet.`);
    }
    const forEach = loop.get(node.id);
    if (forEach && ins.some((edge) => loop.get(edge.source) !== forEach && !(edge.source === forEach && edge.sourceHandle === "each"))) {
      add(node.id, "edges", `Node "${node.id}" runs once per item of "${forEach}": it can only get edges from that For each and its per-item branch.`);
    }
    // Loop until: a Loop needs an Until; an Until has one edge in, from a round; no loop inside another.
    if (node.type === "loop" && !untilFor.get(node.id)) {
      add(node.id, "nodes", `Loop "${node.id}" needs an Until: connect the last node of its round to an Until node.`);
    }
    if (node.type === "loop" && loop.has(node.id)) {
      add(node.id, "nodes", `Loop "${node.id}" runs per item of For each "${loop.get(node.id)}": a Loop inside a For each is not supported yet.`);
    }
    if ((node.type === "loop" || node.type === "for_each") && round.has(node.id)) {
      add(node.id, "nodes", `"${node.id}" is inside the round of Loop "${round.get(node.id)}": a For each or Loop inside a Loop is not supported yet.`);
    }
    if (node.type === "until") {
      const from = ins[0] && round.get(ins[0].source);
      if (ins.length !== 1 || !from) add(node.id, "nodes", `Until "${node.id}" ends a Loop: it needs exactly one incoming edge, from a node of the Loop's round.`);
      else if (untilFor.get(from) !== node.id) add(node.id, "nodes", `Loop "${from}" already ends at Until "${untilFor.get(from)}": a Loop has one Until.`);
      if (node.data.until === undefined || node.data.until === null || node.data.until === "") add(node.id, "data", `Until "${node.id}" needs a check: the round is met when "until" gives true.`);
    }
    const inRound = round.get(node.id);
    if (inRound && ins.some((edge) => round.get(edge.source) !== inRound && !(edge.source === inRound && edge.sourceHandle === "round"))) {
      add(node.id, "edges", `Node "${node.id}" runs once per round of "${inRound}": it can only get edges from nodes of that round.`);
    }
  }

  // Reachability and cycles (Kahn's algorithm over the edges that point at real nodes).
  const indegree = new Map(graph.nodes.map((node) => [node.id, (incoming.get(node.id) ?? []).filter((edge) => byId.has(edge.source)).length]));
  const queue = graph.nodes.filter((node) => indegree.get(node.id) === 0).map((node) => node.id);
  const order: string[] = [];
  while (queue.length) {
    const id = queue.shift() as string;
    order.push(id);
    for (const edge of outgoing.get(id) ?? []) {
      const left = (indegree.get(edge.target) ?? 0) - 1;
      indegree.set(edge.target, left);
      if (left === 0) queue.push(edge.target);
    }
  }
  if (order.length < graph.nodes.length) {
    const stuck = graph.nodes.filter((node) => !order.includes(node.id)).map((node) => node.id);
    add(stuck[0], "edges", `The graph has a cycle through ${stuck.map((id) => `"${id}"`).join(", ")}: edges cannot go back. To run nodes again, use a Loop until (a \`loop\` node and an \`until\` node).`);
  }

  const reached = new Set<string>(triggers.map((node) => node.id));
  const stack = [...reached];
  while (stack.length) {
    for (const edge of outgoing.get(stack.pop() as string) ?? []) {
      if (!reached.has(edge.target)) {
        reached.add(edge.target);
        stack.push(edge.target);
      }
    }
  }
  for (const node of graph.nodes) if (!reached.has(node.id)) add(node.id, "nodes", `Node "${node.id}" cannot be reached from a trigger.`);

  // Expressions: valid syntax, no secrets or files (nodes read them by name), and only nodes that come before.
  const ancestors = (id: string): Set<string> => {
    const seen = new Set<string>();
    const walk = [id];
    while (walk.length) {
      for (const edge of incoming.get(walk.pop() as string) ?? []) {
        if (!seen.has(edge.source)) {
          seen.add(edge.source);
          walk.push(edge.source);
        }
      }
    }
    return seen;
  };
  for (const node of graph.nodes) {
    const before = ancestors(node.id);
    for (const value of expressionsOf(node)) {
      const unclosed = unclosedExpression(value);
      if (unclosed !== null) add(node.id, "data", `"${unclosed}" is not a complete expression (a string, regex or "}}" is not closed), so it would be used as text.`);
    }
    for (const source of expressionsOf(node).flatMap(collectExpressions)) {
      try {
        for (const path of parseExpression(source)) {
          const ref = path.root === "nodes" ? (path.segments[0] as string) : null;
          if (ref !== null && !byId.has(ref)) add(node.id, "data", `"{{ ${source.trim()} }}" refers to unknown node "${ref}".`);
          else if (ref !== null && !before.has(ref)) add(node.id, "data", `"${ref}" does not come before "${node.id}", so "{{ ${source.trim()} }}" cannot be used.`);
          else if (ref !== null && (loop.has(ref) || byId.get(ref)?.type === "for_each") && (loop.get(ref) ?? ref) !== loop.get(node.id)) {
            add(node.id, "data", `"${ref}" runs once per item: read its results from the Merge that gathers them, not with "{{ ${source.trim()} }}".`);
          } else if (ref !== null && (round.has(ref) || byId.get(ref)?.type === "loop")) {
            // A node of a round (or the Loop, whose output is per round) is read in that round, and by the Until that checks it.
            const owner = round.get(ref) ?? ref;
            if (owner !== round.get(node.id) && untilFor.get(owner) !== node.id) {
              add(node.id, "data", `"${ref}" runs once per round: read the last round from the Until that ends the loop (result, history), not with "{{ ${source.trim()} }}".`);
            }
          }
        }
      } catch (error) {
        if (!(error instanceof ExpressionError)) throw error;
        add(node.id, "data", error.message);
      }
    }
  }
  return { graph, issues };
}

// ---------------------------------------------------------------------------
// Scheduling
// ---------------------------------------------------------------------------

/** What a node ended as. `warning` is success after a retry, or a failure the node let the run continue past. */
export type NodeStatus = "succeeded" | "warning" | "failed" | "skipped" | "cancelled";

export type RunState = {
  status: Map<string, NodeStatus>;
  /** Handle an `if` / `switch` took; null when a switch matched nothing. Other nodes take "out". */
  taken: Map<string, string | null>;
};

export const emptyState = (): RunState => ({ status: new Map(), taken: new Map() });

function edgeActive(edge: GraphEdge, node: GraphNode, state: RunState): boolean | undefined {
  const status = state.status.get(edge.source);
  if (status === undefined) return undefined;
  if (status !== "succeeded" && status !== "warning") return false;
  if (node.type === "if" || node.type === "switch" || node.type === "until") return state.taken.get(edge.source) === edge.sourceHandle;
  return true;
}

export type Plan = {
  /** Nodes whose every incoming edge is settled and at least one is active: run them. */
  ready: string[];
  /** Nodes that will never run because no incoming edge is active. Already marked in the state. */
  skipped: string[];
};

/**
 * Decides what happens next from the nodes that have ended, and marks nodes with no active way in
 * as skipped (repeatedly, so a skipped branch skips what hangs off it). A `merge` is not special
 * here: it waits for all its incoming edges to settle and runs if any is active, so a skipped
 * branch never makes it wait.
 */
export function planNext(graph: Graph, state: RunState): Plan {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const incoming = new Map<string, GraphEdge[]>();
  for (const edge of graph.edges) incoming.set(edge.target, [...(incoming.get(edge.target) ?? []), edge]);

  const ready: string[] = [];
  const skipped: string[] = [];
  let changed = true;
  while (changed) {
    changed = false;
    ready.length = 0;
    for (const node of graph.nodes) {
      if (node.type === "trigger" || state.status.has(node.id)) continue;
      const edges = incoming.get(node.id) ?? [];
      const results = edges.map((edge) => edgeActive(edge, byId.get(edge.source) as GraphNode, state));
      if (results.some((result) => result === undefined)) continue;
      if (results.some((result) => result === true)) ready.push(node.id);
      else {
        state.status.set(node.id, "skipped");
        skipped.push(node.id);
        changed = true;
      }
    }
  }
  return { ready, skipped };
}

/** The state a run starts from: the trigger node has fired, whatever started the run (older graphs with several: all of them). */
export function startState(graph: Graph): RunState {
  const state = emptyState();
  for (const node of graph.nodes) if (node.type === "trigger") state.status.set(node.id, "succeeded");
  return state;
}

/** Output of a `merge`: one entry per branch that arrived, keyed by the id of the node it came from. */
export function mergeOutput(nodeId: string, graph: Graph, state: RunState, outputs: Record<string, unknown>): Record<string, unknown> {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const result: Record<string, unknown> = {};
  for (const edge of graph.edges) {
    if (edge.target !== nodeId) continue;
    if (edgeActive(edge, byId.get(edge.source) as GraphNode, state)) result[edge.source] = outputs[edge.source] ?? null;
  }
  return result;
}
