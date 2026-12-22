import {
  dispatch,
  ConfirmedNoEffectError,
  type AuthorizeDispatch,
} from "./dispatch";
import { classifyEffectFailure } from "./failurePolicy";
import { isCheckpointYieldError } from "./checkpointYield";
import type {
  EffectFailureClassifier,
  EffectHandler,
  EffectProviderReconciliationReference,
  EffectStore,
} from "./types";
import { effectProviderReconciliationReferenceFromResult } from "./adapterExecution";
import { renewEffectLease } from "./leaseRenewal";
import {
  recordExecutionCall,
  recordExecutionProblem,
  watchExecutionCalls,
} from "./healthLog";

export class UnknownEffectOutcomeError extends Error {
  readonly reconciliationReference?: EffectProviderReconciliationReference;

  constructor(
    message = "Provider outcome is unknown",
    options?: {
      cause?: unknown;
      reconciliationReference?: EffectProviderReconciliationReference;
    },
  ) {
    super(message, options);
    this.name = "UnknownEffectOutcomeError";
    this.reconciliationReference = options?.reconciliationReference;
  }
}

/** Standalone compatibility worker. Production deployments should schedule
 * effects with `createExecutionOutboxDispatcher` and `@absolutejs/queue` so
 * queue-postgres owns worker leases, retries, delayed work, and dead letters. */
export const createEffectWorker = ({
  handlers,
  authorizeDispatch,
  isRetryableError,
  leaseMs = 30_000,
  maxAttempts = 5,
  now = Date.now,
  store,
  workerId: workerName,
}: {
  handlers: Record<string, EffectHandler>;
  authorizeDispatch: AuthorizeDispatch;
  isRetryableError?: EffectFailureClassifier;
  leaseMs?: number;
  maxAttempts?: number;
  now?: () => number;
  store: EffectStore;
  workerId: string;
}) => {
  // Recorded for `@absolutejs/execution/health`.
  const effects = watchExecutionCalls("store", store, { prefix: "store." });
  return {
    runOnce: async () => {
      const workerId = workerName + ":" + crypto.randomUUID();
      if (!Number.isSafeInteger(leaseMs) || leaseMs < 1)
        throw Error("Invalid lease");
      const effect = await effects.claim(workerId, leaseMs, now());
      if (!effect) return undefined;
      const handler = handlers[effect.handler];
      if (!handler) {
        await effects.fail(
          effect.effectId,
          workerId,
          { error: "Unknown effect handler", status: "dead_letter" },
          now(),
        );
        return effect.effectId;
      }
      const controller = new AbortController();
      /* The handler may outlast the lease: renew it while the handler runs.
       * Once it can't be renewed, another worker may run the effect, so the
       * handler is told to stop and the outcome needs reconciliation. */
      const lease = renewEffectLease({
        effectId: effect.effectId,
        key: "worker",
        leaseMs,
        lost: (cause) =>
          controller.abort(
            new UnknownEffectOutcomeError(
              "Effect lease renewal failed; outcome requires reconciliation",
              { cause },
            ),
          ),
        now,
        owner: workerId,
        store: effects,
      });
      let result: unknown;
      let providerReturned = false;
      try {
        result = await recordExecutionCall(
          "handlers",
          effect.handler,
          () =>
            dispatch(
              effects,
              effect,
              "execute",
              authorizeDispatch,
              now,
              controller.signal,
              (guarded) =>
                handler.execute(effect.input, {
                  actionId: effect.actionId,
                  effectId: effect.effectId,
                  idempotencyKey: effect.idempotencyKey,
                  inputDigest: effect.inputDigest,
                  ...(effect.runId ? { runId: effect.runId } : {}),
                  signal: guarded,
                  tenantId: effect.tenantId,
                }),
            ),
          undefined,
          isCheckpointYieldError,
        );
        providerReturned = true;
        await lease.stop();
        if (
          !(await effects.succeed(effect.effectId, workerId, result, now()))
        ) {
          recordExecutionProblem("leases", "worker", "conflict");
          throw new UnknownEffectOutcomeError(
            "Effect lease lost before completion",
          );
        }
      } catch (caught) {
        await lease.stop();
        if (!providerReturned && isCheckpointYieldError(caught)) {
          let deferred = false;
          let deferralCause: unknown;
          try {
            deferred = await effects.defer(effect.effectId, workerId, now());
          } catch (cause) {
            deferralCause = cause;
          }
          if (deferred) return effect.effectId;
          caught = new UnknownEffectOutcomeError(
            "Checkpoint continuation could not be committed; reconciliation required",
            { cause: deferralCause },
          );
        }
        let error =
          providerReturned && !(caught instanceof UnknownEffectOutcomeError)
            ? new UnknownEffectOutcomeError(
                "Provider returned but local completion could not be confirmed",
              )
            : caught;
        if (
          !(error instanceof ConfirmedNoEffectError) &&
          !(error instanceof UnknownEffectOutcomeError)
        )
          error = new UnknownEffectOutcomeError(
            "Dispatch outcome requires review",
          );
        const classification =
          error instanceof UnknownEffectOutcomeError
            ? { retryable: false }
            : classifyEffectFailure(error, isRetryableError);
        if ("error" in classification && classification.error)
          error = new UnknownEffectOutcomeError(
            "Effect failure classification failed; reconciliation required",
            { cause: classification.error },
          );
        const message =
          error instanceof ConfirmedNoEffectError
            ? "Confirmed not applied"
            : "Dispatch outcome requires review";
        const unknown = error instanceof UnknownEffectOutcomeError;
        const reconciliationReference =
          error instanceof UnknownEffectOutcomeError
            ? (error.reconciliationReference ??
              effectProviderReconciliationReferenceFromResult(result))
            : undefined;
        if (unknown)
          await effects.quarantineUnknown(
            effect.effectId,
            effect.attempts,
            {
              error: message,
              ...(reconciliationReference ? { reconciliationReference } : {}),
            },
            now(),
          );
        else
          await effects.fail(
            effect.effectId,
            workerId,
            !classification.retryable || effect.attempts >= maxAttempts
              ? { error: message, status: "dead_letter" }
              : {
                  availableAt:
                    now() +
                    Math.min(60_000, 1_000 * 2 ** (effect.attempts - 1)),
                  error: message,
                  status: "pending",
                },
            now(),
          );
      }
      return effect.effectId;
    },
  };
};
