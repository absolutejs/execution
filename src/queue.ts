import {
  dispatch,
  ConfirmedNoEffectError,
  type AuthorizeDispatch,
} from "./dispatch";
import { classifyEffectFailure } from "./failurePolicy";
import { isCheckpointYieldError } from "./checkpointYield";
import { Type } from "typebox";
import { effectProviderReconciliationReferenceFromResult } from "./adapterExecution";
import { UnknownEffectOutcomeError } from "./worker";
import { renewEffectLease } from "./leaseRenewal";
import {
  recordExecutionCall,
  recordExecutionProblem,
  recordExecutionSuccess,
  watchExecutionCalls,
} from "./healthLog";
import { DEFAULT_COMPENSATION_LEASE_MS } from "./types";
import type {
  EffectFailureClassifier,
  EffectHandler,
  EffectStore,
  ExecutionQueueHandler,
  ExecutionQueueStore,
} from "./types";

export const executionJobs = {
  "absolutejs.execution.effect": Type.Object({ effectId: Type.String() }),
} as const;

export const createExecutionOutboxDispatcher = ({
  leaseMs = 30_000,
  maxAttempts = 5,
  now = Date.now,
  queue,
  store,
  workerId = crypto.randomUUID(),
}: {
  leaseMs?: number;
  maxAttempts?: number;
  now?: () => number;
  queue: ExecutionQueueStore;
  store: EffectStore;
  workerId?: string;
}) => {
  // Recorded for `@absolutejs/execution/health`.
  const effects = watchExecutionCalls("store", store, { prefix: "store." });
  const jobs = watchExecutionCalls("queue", queue, { prefix: "queue." });
  return {
    runOnce: async () => {
      const event = await effects.claimOutbox(workerId, leaseMs, now());
      if (!event) return undefined;
      try {
        await jobs.enqueue({
          idempotencyKey: event.eventId,
          kind: "absolutejs.execution.effect",
          maxAttempts,
          payload: { effectId: event.effectId },
        });
        if (!(await effects.publishOutbox(event.eventId, workerId))) {
          recordExecutionProblem("leases", "outbox", "conflict");
          throw new Error("Execution outbox lease lost before publish commit");
        }
      } catch (error) {
        await effects.retryOutbox(event.eventId, workerId);
        throw error;
      }
      return event.eventId;
    },
  };
};

export const createExecutionQueueHandler =
  ({
    handlers,
    authorizeDispatch,
    isRetryableError,
    leaseMs = 30_000,
    heartbeatMs = Math.floor(leaseMs / 3),
    now = Date.now,
    store,
    workerId = crypto.randomUUID(),
  }: {
    handlers: Record<string, EffectHandler>;
    authorizeDispatch: AuthorizeDispatch;
    isRetryableError?: EffectFailureClassifier;
    leaseMs?: number;
    heartbeatMs?: number;
    now?: () => number;
    store: EffectStore;
    workerId?: string;
  }): ExecutionQueueHandler =>
  async ({ effectId }, context) => {
    if (
      !Number.isSafeInteger(leaseMs) ||
      !Number.isSafeInteger(heartbeatMs) ||
      heartbeatMs < 1 ||
      heartbeatMs >= leaseMs
    )
      throw new Error("Invalid execution lease renewal interval");
    // Recorded for `@absolutejs/execution/health`.
    const effects = watchExecutionCalls("store", store, { prefix: "store." });
    context.signal.throwIfAborted();
    const current = await effects.get(effectId);
    if (
      !current ||
      current.status === "succeeded" ||
      current.status === "compensated"
    ) {
      return;
    }
    if (
      current.status === "compensation_unknown" ||
      current.status === "unknown" ||
      current.status === "dead_letter"
    ) {
      return;
    }
    const leaseOwner = `${workerId}:${crypto.randomUUID()}`;
    const effect = await effects.claimEffect(
      effectId,
      leaseOwner,
      leaseMs,
      now(),
    );
    if (!effect) {
      if ((await effects.get(effectId))?.status === "unknown") return;
      throw new Error(`Effect ${effectId} is not claimable`);
    }
    const attemptId = crypto.randomUUID();
    await effects.recordAttempt({
      attemptId,
      effectId,
      kind: "execute",
      number: effect.attempts,
      outcome: "running",
      startedAt: now(),
      workerId: leaseOwner,
    });
    const handler = handlers[effect.handler];
    if (!handler) {
      const message = `Unknown effect handler: ${effect.handler}`;
      await effects.finishAttempt(attemptId, "failed", now(), message);
      await effects.fail(
        effectId,
        leaseOwner,
        { error: message, status: "dead_letter" },
        now(),
      );
      return;
    }
    const leaseAbort = new AbortController();
    const signal = AbortSignal.any([context.signal, leaseAbort.signal]);
    let renewal: Promise<void> | undefined;
    const renew = async () => {
      try {
        if (!(await effects.heartbeat(effectId, leaseOwner, leaseMs, now())))
          throw new Error("Execution lease lost");
        recordExecutionSuccess("leases", "queue");
      } catch {
        recordExecutionProblem("leases", "queue", "conflict");
        leaseAbort.abort(
          new UnknownEffectOutcomeError(
            "Execution lease renewal failed; outcome requires reconciliation",
          ),
        );
      }
    };
    const timer = setInterval(() => {
      if (!renewal && !leaseAbort.signal.aborted)
        renewal = renew().finally(() => {
          renewal = undefined;
        });
    }, heartbeatMs);
    const stopRenewal = async () => {
      clearInterval(timer);
      await renewal;
    };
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
            signal,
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
      await stopRenewal();
      if (signal.aborted)
        throw new UnknownEffectOutcomeError(
          "Execution interrupted before completion was committed",
        );
      if (!(await effects.succeed(effectId, leaseOwner, result, now()))) {
        recordExecutionProblem("leases", "queue", "conflict");
        throw new UnknownEffectOutcomeError(
          "Provider succeeded but the local completion lease was lost",
        );
      }
      await effects.finishAttempt(attemptId, "succeeded", now());
    } catch (error) {
      await stopRenewal();
      if (
        !signal.aborted &&
        !providerReturned &&
        isCheckpointYieldError(error)
      ) {
        let deferred = false;
        let deferralCause: unknown;
        try {
          deferred = await effects.defer(effectId, leaseOwner, now());
        } catch (cause) {
          deferralCause = cause;
        }
        if (deferred) {
          await effects.finishAttempt(attemptId, "deferred", now());
          return;
        }
        error = new UnknownEffectOutcomeError(
          "Checkpoint continuation could not be committed; reconciliation required",
          { cause: deferralCause },
        );
      }
      let outcomeError = signal.aborted
        ? new UnknownEffectOutcomeError(
            "Execution interrupted; outcome requires reconciliation",
          )
        : providerReturned && !(error instanceof UnknownEffectOutcomeError)
          ? new UnknownEffectOutcomeError(
              "Provider returned but local completion could not be confirmed",
            )
          : error;
      if (
        !(outcomeError instanceof ConfirmedNoEffectError) &&
        !(outcomeError instanceof UnknownEffectOutcomeError)
      )
        outcomeError = new UnknownEffectOutcomeError(
          "Dispatch outcome requires review",
        );
      const classification =
        outcomeError instanceof UnknownEffectOutcomeError
          ? { retryable: false }
          : classifyEffectFailure(outcomeError, isRetryableError);
      if ("error" in classification && classification.error)
        outcomeError = new UnknownEffectOutcomeError(
          "Effect failure classification failed; reconciliation required",
          { cause: classification.error },
        );
      const message =
        outcomeError instanceof ConfirmedNoEffectError
          ? "Confirmed not applied"
          : "Dispatch outcome requires review";
      if (outcomeError instanceof UnknownEffectOutcomeError) {
        const reconciliationReference =
          outcomeError.reconciliationReference ??
          effectProviderReconciliationReferenceFromResult(result);
        await effects.finishAttempt(attemptId, "unknown", now(), message);
        await effects.quarantineUnknown(
          effectId,
          effect.attempts,
          {
            error: message,
            ...(reconciliationReference ? { reconciliationReference } : {}),
          },
          now(),
        );
        return;
      }
      const dead =
        !classification.retryable ||
        context.attempts + 1 >= context.maxAttempts;
      await effects.finishAttempt(attemptId, "failed", now(), message);
      await effects.fail(
        effectId,
        leaseOwner,
        {
          error: message,
          status: dead ? "dead_letter" : "failed",
        },
        now(),
      );
      if (!dead) throw error;
    } finally {
      await stopRenewal();
    }
  };

export const compensateEffect = async ({
  effectId,
  handlers,
  authorizeDispatch,
  leaseMs = DEFAULT_COMPENSATION_LEASE_MS,
  now = Date.now,
  signal = new AbortController().signal,
  store,
  workerId: workerName = crypto.randomUUID(),
}: {
  effectId: string;
  handlers: Record<string, EffectHandler>;
  authorizeDispatch: AuthorizeDispatch;
  /** How long the compensation holds the effect without renewal. It is
   *  renewed while the handler runs; if this process stops, another call can
   *  recover only a compensation that never started. Default 5 min. */
  leaseMs?: number;
  now?: () => number;
  signal?: AbortSignal;
  store: EffectStore;
  workerId?: string;
}) => {
  // Recorded for `@absolutejs/execution/health`.
  const effects = watchExecutionCalls("store", store, { prefix: "store." });
  const workerId = workerName + ":" + crypto.randomUUID();
  if (!Number.isSafeInteger(leaseMs) || leaseMs < 1)
    throw Error("Invalid compensation lease");
  const effect = await effects.startCompensation(
    effectId,
    workerId,
    now(),
    leaseMs,
  );
  if (!effect) return false;
  const compensate = handlers[effect.handler]?.compensate;
  if (!compensate) {
    await effects.finishCompensation(
      effectId,
      workerId,
      now(),
      `No compensation handler: ${effect.handler}`,
    );
    return false;
  }
  const attemptId = crypto.randomUUID();
  await effects.recordAttempt({
    attemptId,
    effectId,
    kind: "compensate",
    number: effect.attempts + 1,
    outcome: "running",
    startedAt: now(),
    workerId,
  });
  // A lost lease after dispatch requires reviewed reconciliation.
  const leaseAbort = new AbortController();
  const lease = renewEffectLease({
    effectId,
    key: "compensation",
    leaseMs,
    lost: (cause) =>
      leaseAbort.abort(new Error("Compensation lease lost", { cause })),
    now,
    owner: workerId,
    store: effects,
  });
  try {
    await recordExecutionCall("handlers", `${effect.handler}.compensate`, () =>
      dispatch(
        effects,
        effect,
        "compensate",
        authorizeDispatch,
        now,
        AbortSignal.any([signal, leaseAbort.signal]),
        (guarded) =>
          compensate(effect.result, {
            actionId: effect.actionId,
            effectId: effect.effectId,
            idempotencyKey: `${effect.idempotencyKey}:compensate`,
            inputDigest: effect.inputDigest,
            ...(effect.runId ? { runId: effect.runId } : {}),
            signal: guarded,
            tenantId: effect.tenantId,
          }),
      ),
    );
    await lease.stop();
    await effects.finishAttempt(attemptId, "succeeded", now());
    return await effects.finishCompensation(effectId, workerId, now());
  } catch (error) {
    await lease.stop();
    const message = "Compensation requires review";
    await effects.updateDispatch(effectId, (row) =>
      row.leaseOwner === workerId && row.status === "compensating"
        ? {
            ...row,
            leaseOwner: undefined,
            leaseExpiresAt: undefined,
            updatedAt: now(),
            status: row.dispatch
              ? "compensation_unknown"
              : "compensation_failed",
            error: message,
          }
        : undefined,
    );
    await effects.finishAttempt(attemptId, "unknown", now(), message);
    throw Error(message);
  }
};
