// The three things `orchestrate` asks of an engine (run a step, sleep, wait for an event), on Cloudflare Workflows.
// No import of `cloudflare:workers` here, so it can be tested.

import type { PlanNode } from "./engine";
import type { StoredError } from "./graph";
import { retryDelayMs } from "./logic";
import type { Deps } from "./orchestrate";

/** Longest one try of a step: a node call takes 5 min at most (`TIMEOUT_MS`), the rest is the cache key and the database. */
export const STEP_TIMEOUT = "10 minutes";
/** Used for a step without settings of its own (`load`, `finish`, `flow:<n>`, …). */
const DEFAULT_RETRY: Pick<PlanNode, "retries" | "backoff" | "baseDelayMs"> = { retries: 3, backoff: "linear", baseDelayMs: 1_000 };

type StepConfig = { retries: { limit: number; delay: (input: { ctx: { attempt: number } }) => number }; timeout: string };
/** What is used of a `WorkflowStep`. */
export type EngineStep = {
  do(name: string, config: StepConfig, callback: () => Promise<unknown>): Promise<unknown>;
  sleep(name: string, ms: number): Promise<void>;
  waitForEvent(name: string, options: { type: string; timeout: number }): Promise<unknown>;
};

export type EngineSteps = Pick<Deps, "step" | "sleep" | "waitForEvent">;

/** Workflows throws when no event came in time; a run wants `timeout: true`. */
const isWaitTimeout = (error: unknown) => /time(d)?[\s-]*out/i.test(error instanceof Error ? `${error.name} ${error.message}` : String(error));

export function engineSteps(step: EngineStep): EngineSteps {
  return {
    async step(name, fn, settings) {
      const retry = settings ?? DEFAULT_RETRY;
      const config: StepConfig = { retries: { limit: retry.retries, delay: ({ ctx }) => retryDelayMs(retry.backoff, retry.baseDelayMs, ctx.attempt) }, timeout: STEP_TIMEOUT };
      return (await step.do(name, config, fn)) as never;
    },
    // Whole seconds, at least one, as before.
    sleep: (name, ms) => step.sleep(name, wholeSeconds(ms)),
    async waitForEvent(name, eventId, timeoutMs) {
      try {
        await step.waitForEvent(name, { type: eventId, timeout: wholeSeconds(timeoutMs) });
        return { timeout: false };
      } catch (error) {
        if (isWaitTimeout(error)) return { timeout: true };
        throw error;
      }
    },
  };
}

const wholeSeconds = (ms: number) => Math.max(1, Math.ceil(ms / 1000)) * 1000;

/** The error of a run whose engine gave up: around the nodes, or because the run has too many steps. Pure. */
export function engineFailure(error: unknown): StoredError {
  const message = (error instanceof Error ? error.message : String(error)).slice(0, 500);
  if (/limit of \d+ steps/i.test(message)) {
    return { code: "RUN_TOO_LARGE", message: "The run has more steps than one run may have. Split the work: run part of the items in another workflow with a Run workflow or Emit event node." };
  }
  return { code: "ENGINE_FAILURE", message };
}

/**
 * Cloudflare ends this execution itself: the run was stopped (`Aborting engine: User called terminate`), or the instance
 * goes on elsewhere. The run did not fail: who stopped it says how it ended, and the sweep finds one left behind.
 */
export const isEngineAbort = (error: unknown) => /aborting engine/i.test(error instanceof Error ? error.message : String(error));

/** What Cloudflare says of an instance that will do nothing more. */
export const isOver = (status: string) => status === "complete" || status === "errored" || status === "terminated";
/** `create` with the id of an instance there already is: the run was handed over before. */
export const isAlreadyStarted = (error: unknown) => /already[_ ]exists/i.test(error instanceof Error ? error.message : String(error));
/** There is no such instance (it never started, or it ended long ago). */
export const isUnknownInstance = (error: unknown) => /not[_ ]found/i.test(error instanceof Error ? error.message : String(error));
