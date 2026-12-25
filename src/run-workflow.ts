// Node `core.run_workflow` (milestone 69): starts a run of another workflow of the workspace and waits for it. A node the
// runner does itself (transport `runner`), async with a callback, asked on three paths:
//   /           sends the job: the ingress (`POST /internal/runs/call-workflow`) checks and starts the run; 202
//   /callback   that run ended (the ingress woke this one): reads its result
//   /timeout    the max wait is over: takes the result if the run ended after all, else has the run cancelled
// The result is read from the database, never carried by the callback, so its size has no limit of its own.
// Its manifest and docs: `runner/nodes/core-run-workflow/`.

import { signEmit, type EmitEnv } from "./emit-event";
import type { Sql } from "./db";
import type { NodeCall } from "./engine";
import type { NodeOutcome } from "./logic";

export const RUN_WORKFLOW_KEY = "core.run_workflow";
export const RUN_WORKFLOW_SCRIPT = "runner-core-run-workflow-v1-0-0";

/** Largest input of the run, as JSON (the ingress takes no more). */
export const MAX_INPUT_BYTES = 256 * 1024;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const encoder = new TextEncoder();

const isRecord = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value);
const failed = (status: number, code: string, message: string, retryable = false): NodeOutcome => ({ kind: "response", status, body: { error: { code, message, retryable } } });

/** The node's input, checked: a workflow id and a JSON object (empty when not given) within the size limit. Pure. */
export function readRunWorkflowInput(input: unknown): { ok: true; value: { workflowId: string; input: Record<string, unknown> } } | { ok: false; message: string } {
  if (!isRecord(input)) return { ok: false, message: "The input must be an object with workflow and input." };
  const workflowId = typeof input.workflow === "string" ? input.workflow.trim() : "";
  if (!UUID.test(workflowId)) return { ok: false, message: "Choose the workflow to run." };
  const given = input.input === undefined || input.input === null || input.input === "" ? {} : input.input;
  if (!isRecord(given)) return { ok: false, message: '"input" must be a JSON object.' };
  const size = encoder.encode(JSON.stringify(given)).length;
  if (size > MAX_INPUT_BYTES) return { ok: false, message: `"input" is ${Math.ceil(size / 1024)} KB; at most ${MAX_INPUT_BYTES / 1024} KB. Pass large data as a file.` };
  return { ok: true, value: { workflowId, input: given } };
}

/** What each refusal of the ingress says, and whether another attempt may help. */
const REFUSED: Record<string, { status: number; message: (name: string) => string; retryable?: true }> = {
  WORKFLOW_NOT_FOUND: { status: 404, message: () => "The chosen workflow is not in this workspace. It may have been deleted." },
  WORKFLOW_NOT_ACTIVE: { status: 409, message: (name) => `"${name}" is not published, or is paused.` },
  LOOP_DETECTED: { status: 409, message: (name) => `"${name}" already ran earlier in this chain of runs, or the chain is too long: a workflow cannot run itself, directly or through others.` },
  QUEUE_FULL: { status: 409, message: (name) => `"${name}" is at its max active runs and its queue is full.`, retryable: true },
  CREDITS_EXHAUSTED: { status: 402, message: () => "The workspace has no credits left." },
  RUN_NOT_STARTED: { status: 502, message: (name) => `A run of "${name}" could not be started.`, retryable: true },
};

/** The error of a run the ingress refused. Pure. */
export function refusal(answer: Record<string, unknown>): NodeOutcome {
  const name = isRecord(answer.workflow) && typeof answer.workflow.name === "string" ? answer.workflow.name : "The workflow";
  if (answer.code === "INVALID_INPUT") {
    const problems = (Array.isArray(answer.problems) ? answer.problems : []).filter(isRecord).slice(0, 10);
    const lines = problems.map((problem) => (problem.path ? `${String(problem.path)}: ${String(problem.message)}` : String(problem.message)));
    return failed(422, "INVALID_INPUT", `The input does not fit the input schema of "${name}". ${lines.join("; ")}`.trim().slice(0, 2_000));
  }
  const known = typeof answer.code === "string" && Object.hasOwn(REFUSED, answer.code) ? REFUSED[answer.code] : null;
  if (!known) return failed(502, "INVALID_ANSWER", "The ingress gave an answer the runner does not know.", true);
  return failed(known.status, String(answer.code), known.message(name), known.retryable === true);
}

export type CalledRun = { id: string; no: number; status: string; output: unknown; error: { code?: string; message?: string } | null; workflow_name: string };

/** The node's answer once the run it waited for ended; null while that run is live. Pure. */
export function resultOfRun(run: CalledRun): NodeOutcome | null {
  const which = `Run #${run.no} of "${run.workflow_name}"`;
  if (run.status === "succeeded") return { kind: "response", status: 200, body: { output: { run: { id: run.id, no: Number(run.no) }, output: run.output ?? null } } };
  if (run.status === "failed") return failed(422, "CHILD_RUN_FAILED", `${which} failed: ${run.error?.message ?? "no message"}${run.error?.code ? ` (${run.error.code})` : ""}`.slice(0, 2_000), true);
  if (run.status === "cancelled") return failed(409, "CHILD_RUN_CANCELLED", `${which} was cancelled.`);
  return null;
}

/** The run this attempt started: only its own, whatever a callback says. */
async function readCalledRun(sql: Sql, nodeRunId: string, attempt: number): Promise<CalledRun | null> {
  const [row] = await sql`
    select r.id, r.no, r.status, r.output, r.error, w.name as workflow_name
    from runs r join workflows w on w.id = r.workflow_id
    where r.cause_node_run_id = ${nodeRunId}::uuid and r.cause_attempt = ${attempt}`;
  return (row as unknown as CalledRun | undefined) ?? null;
}

/** POSTs to the ingress, signed like an emitted event. */
async function askIngress(env: EmitEnv, path: string, message: Record<string, unknown>, timeoutMs: number, fetcher: typeof fetch): Promise<NodeOutcome> {
  const body = JSON.stringify(message);
  const timestamp = Math.floor(Date.now() / 1000);
  try {
    const response = await fetcher(`${env.INGRESS_URL!.replace(/\/$/, "")}${path}`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Xaas-Timestamp": String(timestamp), "X-Xaas-Signature": await signEmit(env.CALLBACK_SIGNING_KEY!, timestamp, body) },
      body,
      signal: AbortSignal.timeout(timeoutMs),
    });
    return { kind: "response", status: response.status, body: await response.json().catch(() => null) };
  } catch (error) {
    const name = error instanceof Error ? error.name : "";
    if (name === "TimeoutError" || name === "AbortError") return { kind: "timeout" };
    return { kind: "network", message: error instanceof Error ? error.message : "The ingress could not be reached." };
  }
}

/** Runs one call of `core.run_workflow`: the envelope (or callback) the runner built in, a node answer out. */
export async function runWorkflowNode(env: EmitEnv, sql: Sql, call: NodeCall, fetcher: typeof fetch = fetch): Promise<NodeOutcome> {
  if (!env.INGRESS_URL || !env.CALLBACK_SIGNING_KEY) return { kind: "unavailable", message: "Run workflow needs INGRESS_URL and CALLBACK_SIGNING_KEY on the runner." };
  const nodeRunId = call.headers["X-XaaS-Node-Run-Id"];
  const runId = call.headers["X-XaaS-Run-Id"];
  const attempt = Number(call.headers["X-XaaS-Attempt"]);
  if (!nodeRunId || !runId || !Number.isInteger(attempt)) return failed(400, "INVALID_CALL", "The runner did not say which run and attempt this is.");
  const path = call.path ?? "/";

  if (path === "/callback") {
    const run = await readCalledRun(sql, nodeRunId, attempt);
    return (run && resultOfRun(run)) ?? failed(409, "CHILD_RUN_UNKNOWN", "The run this node waited for ended without a result that can be read.");
  }
  if (path === "/timeout") {
    const run = await readCalledRun(sql, nodeRunId, attempt);
    const result = run && resultOfRun(run);
    if (result) return result;
    // Still live: nobody waits for it any more. Best effort, the ingress sweep cancels what is left.
    if (run) {
      const asked = await askIngress(env, "/internal/runs/cancel-called", { nodeRunId, attempt }, call.timeoutMs, fetcher);
      if (asked.kind !== "response" || asked.status >= 300) console.warn("[run-workflow] the run could not be cancelled, left for the sweep", { nodeRunId, attempt });
    }
    return failed(504, "TIMEOUT", run ? `Run #${run.no} of "${run.workflow_name}" did not end within the max wait of this node, and was cancelled.` : "The run did not end within the max wait of this node.", true);
  }
  if (path !== "/") return { kind: "unavailable", message: `Run workflow has no path "${path}".` };

  let envelope: unknown;
  try {
    envelope = JSON.parse(call.body ?? "null");
  } catch {
    envelope = null;
  }
  const input = readRunWorkflowInput(isRecord(envelope) ? envelope.input : null);
  if (!input.ok) return failed(400, "INVALID_INPUT", input.message);
  const answer = await askIngress(env, "/internal/runs/call-workflow", { runId, nodeRunId, attempt, ...input.value }, call.timeoutMs, fetcher);
  if (answer.kind !== "response") return answer;
  if (answer.status === 200 && isRecord(answer.body)) {
    if (answer.body.outcome === "started" && isRecord(answer.body.run)) return { kind: "response", status: 202, body: { job_id: String(answer.body.run.id), run: answer.body.run } };
    return refusal(answer.body);
  }
  const reported = isRecord(answer.body) && typeof answer.body.error === "string" ? answer.body.error : `HTTP_${answer.status}`;
  // The ingress failing (5xx) is worth another attempt; a refusal (4xx) is not.
  return failed(answer.status === 200 ? 502 : answer.status, `INGRESS_${reported.toUpperCase()}`, `The ingress answered ${answer.status} (${reported}).`, answer.status >= 500 || answer.status === 429);
}
