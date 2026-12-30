import type { RoundRecord, StoredError } from "./graph";

/** Largest record (`{ round, met, result, reason }`) an Until keeps for one round of its Loop, as JSON. */
export const MAX_ROUND_LENGTH = 64 * 1024;

/**
 * The error of a round whose record is too large to keep, or null when it fits. The rounds and the nodes after the Loop
 * read these records, so one that is cut would look like an empty result: the run fails instead.
 */
export function roundTooLarge(untilId: string, record: RoundRecord): StoredError | null {
  const length = JSON.stringify(record).length;
  if (length <= MAX_ROUND_LENGTH) return null;
  return {
    code: "ROUND_TOO_LARGE",
    message: `Until "${untilId}": round ${record.round} made ${Math.ceil(length / 1024)} KB, more than the ${MAX_ROUND_LENGTH / 1024} KB a round can keep. Make its result (or reason) smaller: fewer items per round, or only the fields that later nodes read.`,
  };
}
