import type { EffectFailureClassifier } from "./types";

/** A broken classifier must not turn an uncertain policy decision into a retry. */
export const classifyEffectFailure = (
  error: unknown,
  classify?: EffectFailureClassifier,
): { retryable: boolean; error?: AggregateError } => {
  if (!classify) return { retryable: true };
  try {
    const retryable = classify(error);
    if (typeof retryable !== "boolean")
      throw new TypeError(
        "isRetryableError must return a boolean synchronously",
      );
    return { retryable };
  } catch (cause) {
    return {
      retryable: false,
      error: new AggregateError(
        [error, cause],
        "Effect failure classification failed",
      ),
    };
  }
};
