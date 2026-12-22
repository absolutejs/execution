import { protectClaims } from "./dispatch";
import type {
  EffectAttempt,
  EffectOutboxRecord,
  EffectRecord,
  EffectReconciliationRecord,
  EffectRecoveryStore,
  EffectStore,
} from "./types";
import { DEFAULT_COMPENSATION_LEASE_MS } from "./types";

export const createMemoryEffectStore = (): EffectStore &
  EffectRecoveryStore => {
  const rows = new Map<string, EffectRecord>();
  const outbox = new Map<string, EffectOutboxRecord>();
  const attempts = new Map<string, EffectAttempt>();
  const reconciliations = new Map<string, EffectReconciliationRecord>();
  let tail = Promise.resolve();
  const locked = async <T>(run: () => T | Promise<T>) => {
    const previous = tail;
    let release = () => {};
    tail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await run();
    } finally {
      release();
    }
  };

  return protectClaims({
    durable: false,
    updateDispatch: (id, change) =>
      locked(() => {
        const row = rows.get(id);
        if (!row) return false;
        const next = change(structuredClone(row));
        if (!next) return false;
        rows.set(id, structuredClone(next));
        return true;
      }),
    enqueue: (effect) =>
      locked(() => {
        if (
          [...rows.values()].some(
            (row) =>
              row.tenantId === effect.tenantId &&
              row.idempotencyKey === effect.idempotencyKey,
          )
        ) {
          return false;
        }
        rows.set(effect.effectId, structuredClone(effect));
        outbox.set(`effect:${effect.effectId}`, {
          attempts: 0,
          effectId: effect.effectId,
          eventId: `effect:${effect.effectId}`,
        });
        return true;
      }),
    claim: (workerId, leaseMs, now) =>
      locked(() => {
        const row = [...rows.values()].find(
          (candidate) =>
            (candidate.status === "pending" ||
              candidate.status === "failed" ||
              (candidate.status === "leased" &&
                (candidate.leaseExpiresAt ?? 0) <= now)) &&
            candidate.availableAt <= now,
        );
        if (!row) return undefined;
        const next: EffectRecord = {
          ...row,
          attempts: row.attempts + 1,
          leaseExpiresAt: now + leaseMs,
          leaseOwner: workerId,
          status: "leased",
          updatedAt: now,
        };
        rows.set(row.effectId, next);
        return structuredClone(next);
      }),
    claimEffect: (effectId, workerId, leaseMs, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          row.availableAt > now ||
          !(
            row.status === "pending" ||
            row.status === "failed" ||
            (row.status === "leased" && (row.leaseExpiresAt ?? 0) <= now)
          )
        ) {
          return undefined;
        }
        const next: EffectRecord = {
          ...row,
          attempts: row.attempts + 1,
          leaseExpiresAt: now + leaseMs,
          leaseOwner: workerId,
          status: "leased",
          updatedAt: now,
        };
        rows.set(effectId, next);
        return structuredClone(next);
      }),
    claimOutbox: (workerId, leaseMs, now) =>
      locked(() => {
        const event = [...outbox.values()].find(
          (candidate) =>
            !candidate.leaseOwner || (candidate.leaseExpiresAt ?? 0) <= now,
        );
        if (!event) return undefined;
        const next = {
          ...event,
          attempts: event.attempts + 1,
          leaseExpiresAt: now + leaseMs,
          leaseOwner: workerId,
        };
        outbox.set(event.eventId, next);
        return structuredClone(next);
      }),
    defer: (effectId, workerId, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          row.status !== "leased" ||
          row.leaseOwner !== workerId ||
          (row.leaseExpiresAt ?? 0) <= now
        )
          return false;
        const { leaseOwner, leaseExpiresAt, error, ...rest } = row;
        rows.set(effectId, {
          ...rest,
          dispatch: undefined,
          status: "pending",
          availableAt: now,
          updatedAt: now,
        });
        const eventId = `effect:${effectId}:checkpoint:${row.attempts}`;
        outbox.set(eventId, { attempts: 0, effectId, eventId });
        return true;
      }),
    fail: (effectId, workerId, update, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          row.status !== "leased" ||
          (row.leaseExpiresAt ?? 0) <= now ||
          row.leaseOwner !== workerId
        ) {
          return false;
        }
        rows.set(effectId, {
          ...row,
          ...update,
          dispatch: undefined,
          availableAt: update.availableAt ?? row.availableAt,
          leaseExpiresAt: undefined,
          leaseOwner: undefined,
          updatedAt: now,
        });
        return true;
      }),
    finishAttempt: (attemptId, outcome, now, error) =>
      locked(() => {
        const attempt = attempts.get(attemptId);
        if (!attempt) return;
        attempts.set(attemptId, {
          ...attempt,
          ...(error === undefined ? {} : { error }),
          finishedAt: now,
          outcome,
        });
      }),
    finishCompensation: (effectId, workerId, now, error) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          row.status !== "compensating" ||
          row.leaseOwner !== workerId ||
          (row.leaseExpiresAt ?? 0) <= now
        ) {
          return false;
        }
        rows.set(effectId, {
          ...row,
          dispatch: undefined,
          ...(error === undefined ? {} : { error }),
          leaseExpiresAt: undefined,
          leaseOwner: undefined,
          status: error === undefined ? "compensated" : "compensation_failed",
          updatedAt: now,
        });
        return true;
      }),
    get: async (effectId) => {
      const row = rows.get(effectId);
      return row ? structuredClone(row) : undefined;
    },
    getByIdempotencyKey: async (tenantId, idempotencyKey) => {
      const row = [...rows.values()].find(
        (candidate) =>
          candidate.tenantId === tenantId &&
          candidate.idempotencyKey === idempotencyKey,
      );
      return row ? structuredClone(row) : undefined;
    },
    heartbeat: (effectId, workerId, leaseMs, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          (row.status !== "leased" && row.status !== "compensating") ||
          row.leaseOwner !== workerId ||
          (row.leaseExpiresAt ?? 0) <= now
        ) {
          return false;
        }
        rows.set(effectId, {
          ...row,
          leaseExpiresAt: now + leaseMs,
          updatedAt: now,
        });
        return true;
      }),
    listAttempts: async (effectId) =>
      [...attempts.values()]
        .filter((attempt) => attempt.effectId === effectId)
        .sort((left, right) => left.startedAt - right.startedAt)
        .map((attempt) => structuredClone(attempt)),
    listReconciliations: async (effectId) =>
      [...reconciliations.values()]
        .filter((reconciliation) => reconciliation.effectId === effectId)
        .sort((left, right) => left.createdAt - right.createdAt)
        .map((reconciliation) => structuredClone(reconciliation)),
    list: async (input) =>
      [...rows.values()]
        .filter(
          (row) =>
            (!input.tenantId || row.tenantId === input.tenantId) &&
            (!input.runId || row.runId === input.runId) &&
            (!input.status || row.status === input.status),
        )
        .sort((left, right) => right.createdAt - left.createdAt)
        .slice(0, input.limit)
        .map((row) => structuredClone(row)),
    publishOutbox: (eventId, workerId) =>
      locked(() => {
        const event = outbox.get(eventId);
        if (!event || event.leaseOwner !== workerId) return false;
        outbox.delete(eventId);
        return true;
      }),
    quarantineUnknown: (effectId, attempt, update, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (!row || row.status !== "leased" || row.attempts !== attempt)
          return false;
        rows.set(effectId, {
          ...row,
          ...update,
          leaseExpiresAt: undefined,
          leaseOwner: undefined,
          status: "unknown",
          updatedAt: now,
        });
        return true;
      }),
    resolveUnknown: ({
      expectedAuthorizationId,
      effectId,
      reconciliation,
      status,
      updatedAt,
      ...update
    }) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          (status === "pending" && row.cancelledAt !== undefined) ||
          row.dispatch?.authorizationId !== expectedAuthorizationId ||
          row.tenantId !== reconciliation.tenantId ||
          row.status !== "unknown"
        )
          return false;
        rows.set(effectId, {
          ...row,
          ...update,
          dispatch: undefined,
          status,
          updatedAt,
        });
        reconciliations.set(
          reconciliation.reconciliationId,
          structuredClone(reconciliation),
        );
        if (status === "pending") {
          const eventId = `effect:${effectId}:recovery:${reconciliation.reconciliationId}`;
          outbox.set(eventId, {
            attempts: 0,
            effectId,
            eventId,
          });
        }
        return true;
      }),
    recordAttempt: (attempt) =>
      locked(() => {
        attempts.set(attempt.attemptId, structuredClone(attempt));
      }),
    retryOutbox: (eventId, workerId) =>
      locked(() => {
        const event = outbox.get(eventId);
        if (!event || event.leaseOwner !== workerId) return false;
        outbox.set(eventId, {
          ...event,
          leaseExpiresAt: undefined,
          leaseOwner: undefined,
        });
        return true;
      }),
    startCompensation: (
      effectId,
      workerId,
      now,
      leaseMs = DEFAULT_COMPENSATION_LEASE_MS,
    ) =>
      locked(() => {
        const row = rows.get(effectId);
        // A compensation from before leases has none: its last update ages out.
        const abandoned =
          row?.status === "compensating" &&
          (row.leaseExpiresAt ?? row.updatedAt + leaseMs) <= now;
        if (
          !row ||
          (row.status !== "succeeded" &&
            row.status !== "compensation_failed" &&
            !abandoned)
        ) {
          return undefined;
        }
        const next: EffectRecord = {
          ...row,
          leaseExpiresAt: now + leaseMs,
          leaseOwner: workerId,
          status: "compensating",
          updatedAt: now,
        };
        rows.set(effectId, next);
        return structuredClone(next);
      }),
    succeed: (effectId, workerId, result, now) =>
      locked(() => {
        const row = rows.get(effectId);
        if (
          !row ||
          row.status !== "leased" ||
          (row.leaseExpiresAt ?? 0) <= now ||
          row.leaseOwner !== workerId
        ) {
          return false;
        }
        rows.set(effectId, {
          ...row,
          leaseExpiresAt: undefined,
          leaseOwner: undefined,
          dispatch: undefined,
          result,
          status: "succeeded",
          updatedAt: now,
        });
        return true;
      }),
  });
};
