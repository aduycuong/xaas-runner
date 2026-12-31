// A run inside one request (`POST /run/call`, milestone 29 of the app): the same orchestration as a run on the engine, with
// steps that run here and now. Nothing is kept between steps but the database, so a run that stops halfway is not resumed.

import { NodeAttemptError } from "./engine";
import type { Deps } from "./orchestrate";

/** Longest a call may take, whatever the ingress asks for. */
export const MAX_CALL_MS = 25_000;
/** Extra tries of a step for failures around the node (database, network). */
export const CALL_INFRA_RETRIES = 2;
const INFRA_RETRY_MS = 200;
/** How often a node run asks again for a cache key another node run holds. */
export const CALL_CACHE_POLL_MS = 1_000;

/** The time is up: no further step starts. */
export class CallTimeoutError extends Error {}

type Clock = { now(): number; wait(ms: number): Promise<void> };
const realClock: Clock = { now: () => Date.now(), wait: (ms) => new Promise((resolve) => setTimeout(resolve, ms)) };

export type CallSteps = Pick<Deps, "step" | "sleep" | "waitForEvent"> & {
  /** Lets no further step start. */
  stop(): void;
  /** Resolves once every step that started has ended. */
  settled(): Promise<void>;
};

/** Steps that run at once until `deadline` (ms since the epoch). A failed attempt of a node is tried again after its backoff. */
export function callSteps(deadline: number, clock: Clock = realClock): CallSteps {
  const running = new Set<Promise<unknown>>();
  let stopped = false;
  const timeUp = () => new CallTimeoutError("The time of the call is up.");
  const check = () => {
    if (stopped || clock.now() >= deadline) throw timeUp();
  };
  const wait = async (ms: number) => {
    if (clock.now() + ms >= deadline) throw timeUp();
    await clock.wait(ms);
    check();
  };
  return {
    async step(_name, fn) {
      for (let failures = 0; ; ) {
        check();
        const work = fn();
        running.add(work);
        try {
          return await work;
        } catch (error) {
          // The engine counts the attempts of a node and throws this only while one is left.
          if (error instanceof NodeAttemptError) await wait(error.delayMs);
          else if (failures++ < CALL_INFRA_RETRIES) await wait(INFRA_RETRY_MS);
          else throw error;
        } finally {
          running.delete(work);
        }
      }
    },
    sleep: (_name, ms) => wait(ms),
    // Only a cache key held by another node run is waited for here: ask again soon.
    async waitForEvent(_name, _eventId, timeoutMs) {
      await wait(Math.min(timeoutMs, CALL_CACHE_POLL_MS));
      return { timeout: false };
    },
    stop() {
      stopped = true;
    },
    async settled() {
      while (running.size) await Promise.allSettled([...running]);
    },
  };
}

/** How the run of a call ended: on its own, out of time, or with an error around the nodes. */
export type CallEnd = { kind: "ended" } | { kind: "timeout" } | { kind: "error"; message: string };

/** Waits until `work` ends or the time is over, whichever comes first. No step starts after that. */
export async function raceDeadline(work: Promise<void>, steps: CallSteps, remainingMs: number): Promise<CallEnd> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<CallEnd>((resolve) => {
    timer = setTimeout(() => resolve({ kind: "timeout" }), Math.max(0, remainingMs));
  });
  const done = work.then(
    (): CallEnd => ({ kind: "ended" }),
    (error: unknown): CallEnd => (error instanceof CallTimeoutError ? { kind: "timeout" } : { kind: "error", message: error instanceof Error ? error.message : String(error) }),
  );
  const end = await Promise.race([done, late]);
  clearTimeout(timer);
  steps.stop();
  return end;
}

const encoder = new TextEncoder();
/** How old a signed request may be, in seconds. */
const MAX_SKEW_SECONDS = 60;

/** What a signed request of the ingress is for: a signature of one is not good for the other. */
export type CallPurpose = "run-call" | "run-engine";

/** Signature of a request of the ingress: hex HMAC-SHA256 of `<purpose>.<timestamp>.<body>` (ingress/src/call.ts, same code). */
export async function signCall(key: string, timestamp: number, body: string, purpose: CallPurpose = "run-call"): Promise<string> {
  const cryptoKey = await crypto.subtle.importKey("raw", encoder.encode(key), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const bytes = new Uint8Array(await crypto.subtle.sign("HMAC", cryptoKey, encoder.encode(`${purpose}.${timestamp}.${body}`)));
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

export async function callSignatureValid(key: string, timestamp: string | undefined, signature: string | undefined, body: string, now = Date.now(), purpose: CallPurpose = "run-call"): Promise<boolean> {
  const seconds = Number(timestamp);
  if (!timestamp || !signature || !Number.isInteger(seconds) || Math.abs(now / 1000 - seconds) > MAX_SKEW_SECONDS) return false;
  const expected = await signCall(key, seconds, body, purpose);
  if (expected.length !== signature.length) return false;
  let diff = 0;
  for (let i = 0; i < expected.length; i++) diff |= expected.charCodeAt(i) ^ signature.charCodeAt(i);
  return diff === 0;
}
