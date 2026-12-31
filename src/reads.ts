// What a step reads of the node runs of its run. Outputs can be megabytes (a gather over thousands of files), and a run
// has thousands of steps: a step that loads outputs it does not use costs the database and the memory of the Worker.

import jsonata from "jsonata";
import { collectExpressions, type Graph, type GraphNode, type RunState } from "./graph";

/** Ids of the nodes whose output is read; `all` when an expression may read any (`$$`, `*`, a computed name). */
export type OutputIds = ReadonlySet<string> | "all";

/** What a step loads. The status and error of a node run are always loaded, inputs and outputs only when asked for. */
export type Needs = {
  /** Outputs of the node runs outside loops, and of the step's own item or round. */
  outputs: OutputIds;
  /** Outputs of every item (round) of these nodes: what a gather Merge or the end of a Loop puts together. */
  every: ReadonlySet<string>;
  /** For each nodes whose whole item list is read. A step of one item gets that item without this. */
  items: ReadonlySet<string>;
  /** Whether node runs of other items (rounds) are listed at all. */
  allRows: boolean;
};

const NONE: ReadonlySet<string> = new Set();
export const needs = (part: Partial<Needs> = {}): Needs => ({ outputs: NONE, every: NONE, items: NONE, allRows: false, ...part });

export const readsOutput = (ids: OutputIds, id: string): boolean => ids === "all" || ids.has(id);

function union(a: OutputIds, b: OutputIds): OutputIds {
  return a === "all" || b === "all" ? "all" : new Set([...a, ...b]);
}

type Ast = { type?: string; value?: unknown; steps?: Ast[]; stages?: unknown[]; group?: unknown; [key: string]: unknown };

const isName = (node: Ast | undefined): node is Ast & { value: string } => node?.type === "name" && typeof node.value === "string";
const isPlain = (node: Ast): boolean => !node.stages?.length && !node.predicate && !node.group && !node.focus && !node.index && !node.tuple;

/**
 * Adds the nodes an expression reads to `ids`; false when it may read any. `top`: whether `$` is the whole scope here (it
 * is an item of something else inside a filter or after a step of a path).
 */
function walk(node: unknown, top: boolean, ids: Set<string>): boolean {
  if (Array.isArray(node)) return node.every((item) => walk(item, top, ids));
  if (node === null || typeof node !== "object") return true;
  const ast = node as Ast;
  // `$eval` reads what a text says.
  if (ast.type === "variable" && ast.value === "eval") return false;
  // `$$` anywhere, `$` at the top, on its own: the whole scope.
  const isScope = (value: Ast): boolean => value.type === "variable" && (value.value === "$" || (top && value.value === ""));
  if (isScope(ast)) return false;
  if (top && (ast.type === "wildcard" || ast.type === "descendant" || ast.type === "parent")) return false;
  if (top && isName(ast) && ast.value === "nodes") return false;

  if (ast.type === "path" && Array.isArray(ast.steps) && ast.steps.length > 0) {
    const steps = ast.steps;
    const from = isScope(steps[0]) ? 1 : 0;
    if (from === 1 && (!isPlain(steps[0]) || !isName(steps[1]))) return false;
    if ((from === 1 || top) && isName(steps[from]) && steps[from].value === "nodes") {
      const id = steps[from + 1];
      if (!isPlain(steps[from]) || !isName(id)) return false;
      ids.add(id.value);
    }
    const inner = (step: Ast, stepTop: boolean): boolean =>
      isName(step) ? Object.entries(step).every(([key, value]) => key === "value" || key === "type" || walk(value, false, ids)) : walk(step, stepTop, ids);
    return (
      (from === 1 || inner(steps[0], top)) &&
      steps.slice(1).every((step) => inner(step, false)) &&
      Object.entries(ast).every(([key, value]) => key === "steps" || walk(value, false, ids))
    );
  }
  return Object.entries(ast).every(([key, value]) => key === "position" || walk(value, top, ids));
}

/** The nodes whose output the expressions inside a value may read. In doubt: `all`. */
export function outputIdsIn(value: unknown): OutputIds {
  const ids = new Set<string>();
  for (const source of collectExpressions(value)) {
    try {
      if (!walk(jsonata(source.trim()).ast(), true, ids)) return "all";
    } catch {
      // It cannot be read: evaluating it reports that.
      return "all";
    }
  }
  return ids;
}

/** The nodes whose output a node reads to run: its inputs, items or conditions. */
export function outputIdsOf(node: GraphNode): OutputIds {
  return outputIdsIn(node.type === "action" ? Object.values(node.data.inputs).filter((input) => input.mode === "expr").map((input) => input.value) : node.data);
}

/**
 * What deciding the built-in nodes that follow `state` reads. A built-in counts when everything before it has ended or may
 * end in the same step: another built-in, or a node that may be skipped. That can be more than what gets decided, never less.
 * `graph` is the graph the step walks, `whole` the graph of the run.
 */
export function builtInNeeds(whole: Graph, graph: Graph, state: RunState): Needs {
  const byId = new Map(graph.nodes.map((node) => [node.id, node]));
  const runsItself = (node: GraphNode) => node.type === "action" || node.type === "for_each" || node.type === "loop";
  const routes = (node: GraphNode | undefined) => node?.type === "if" || node?.type === "switch" || node?.type === "until";
  const settled = new Set<string>();
  /** Nodes no way in may be active for. */
  const maySkip = new Set<string>();
  const mayBeInactive = (source: string): boolean => {
    const status = state.status.get(source);
    if (routes(byId.get(source))) return true;
    return status !== undefined ? status !== "succeeded" && status !== "warning" : maySkip.has(source);
  };
  for (let changed = true; changed; ) {
    changed = false;
    for (const node of graph.nodes) {
      if (node.type === "trigger" || state.status.has(node.id)) continue;
      const sources = graph.edges.filter((edge) => edge.target === node.id).map((edge) => edge.source);
      if (!sources.every((source) => state.status.has(source) || settled.has(source))) continue;
      const skippable = sources.every(mayBeInactive);
      if (skippable && !maySkip.has(node.id)) {
        maySkip.add(node.id);
        changed = true;
      }
      if (!settled.has(node.id) && (skippable || !runsItself(node))) {
        settled.add(node.id);
        changed = true;
      }
    }
  }

  let outputs: OutputIds = NONE;
  const every = new Set<string>();
  const items = new Set<string>();
  for (const id of settled) {
    const node = byId.get(id) as GraphNode;
    if (node.type === "if" || node.type === "switch") outputs = union(outputs, outputIdsOf(node));
    else if (node.type === "until") every.add(id);
    else if (node.type === "merge" && node.data.mode === "gather") {
      for (const edge of whole.edges) if (edge.target === id) every.add(edge.source);
      for (const edge of graph.edges) if (edge.target === id) items.add(edge.source);
    } else if (node.type === "merge") outputs = union(outputs, new Set(graph.edges.filter((edge) => edge.target === id).map((edge) => edge.source)));
  }
  return needs({ outputs, every, items, allRows: every.size > 0 });
}

export const joinNeeds = (a: Needs, b: Needs): Needs => ({
  outputs: union(a.outputs, b.outputs),
  every: new Set([...a.every, ...b.every]),
  items: new Set([...a.items, ...b.items]),
  allRows: a.allRows || b.allRows,
});
