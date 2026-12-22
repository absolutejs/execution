import {
  AgentEffectDeferredError,
  AgentEffectNotAppliedError,
  type AgentEffectExecutor,
  type AgentEffectRequest,
} from "@absolutejs/agent-runtime";
import { isDeepStrictEqual } from "node:util";
import { watchExecutionCalls } from "./healthLog";
import type { EffectRecord, EffectStore } from "./types";
import { expireDispatch } from "./dispatch";

export class TerminalEffectError extends Error {
  readonly status: EffectRecord["status"];
  constructor(effect: EffectRecord) {
    super("Effect requires review");
    this.name = "TerminalEffectError";
    this.status = effect.status;
  }
}
const idFor = (input: AgentEffectRequest) =>
  "runtime:" +
  JSON.stringify([
    input.run.actor.tenantId,
    input.run.actor.userId,
    input.run.id,
    input.step.id,
  ]);
const exact = (row: EffectRecord, input: AgentEffectRequest) => {
  if (
    row.effectId !== idFor(input) ||
    row.tenantId !== input.run.actor.tenantId ||
    row.runId !== input.run.id ||
    row.handler !== input.name ||
    row.idempotencyKey !== input.idempotencyKey ||
    !isDeepStrictEqual(row.input, input.payload)
  )
    throw Error("Effect identity mismatch");
};
export const createAgentRuntimeEffectExecutor = (options: {
  authorize: (
    input: AgentEffectRequest,
  ) => Promise<{ actionId: string; inputDigest: string }>;
  now?: () => number;
  pollAfterMs?: number;
  store: EffectStore;
}): AgentEffectExecutor => {
  const now = options.now ?? Date.now,
    delay = options.pollAfterMs ?? 1000;
  if (
    options.store.durable !== true ||
    !Number.isSafeInteger(delay) ||
    delay < 1
  )
    throw Error("Durable effect store and positive poll interval required");
  const store = watchExecutionCalls("store", options.store, {
    prefix: "store.",
  });
  const lookup = async (input: AgentEffectRequest) => {
    const id = idFor(input);
    await expireDispatch(store, id, now());
    const row = await store.get(id);
    if (!row) throw Error("Missing dispatch evidence");
    exact(row, input);
    if (row.status === "succeeded") return row.result;
    if (row.notApplied) throw new AgentEffectNotAppliedError();
    if (["pending", "leased", "failed"].includes(row.status))
      throw new AgentEffectDeferredError(new Date(now() + delay).toISOString());
    throw new TerminalEffectError(row);
  };
  const base = (input: AgentEffectRequest): EffectRecord => ({
    effectId: idFor(input),
    actionId: "cancelled",
    inputDigest: "cancelled",
    tenantId: input.run.actor.tenantId,
    runId: input.run.id,
    handler: input.name,
    idempotencyKey: input.idempotencyKey,
    input: structuredClone(input.payload),
    attempts: 0,
    availableAt: now(),
    createdAt: now(),
    updatedAt: now(),
    status: "pending",
  });
  return {
    durable: true,
    lookup,
    async submit(input) {
      const row = base(input);
      input.signal.throwIfAborted();
      const { actionId, inputDigest } = await options.authorize({
        ...structuredClone({ ...input, signal: undefined }),
        signal: input.signal,
      });
      input.signal.throwIfAborted();
      if (!actionId?.trim() || !inputDigest?.trim())
        throw Error("Invalid dispatch approval");
      if (!(await store.enqueue({ ...row, actionId, inputDigest }))) {
        const existing = await store.get(row.effectId);
        if (
          !existing ||
          (!existing.notApplied &&
            (existing.actionId !== actionId ||
              existing.inputDigest !== inputDigest))
        )
          throw Error("Effect conflict");
      }
      return lookup(input);
    },
    async cancel(input) {
      const row = base(input);
      if (!(await store.get(row.effectId))) {
        if (
          await store.enqueue({
            ...row,
            status: "dead_letter",
            cancelledAt: now(),
            notApplied: true,
          })
        )
          return;
      }
      const ok = await store.updateDispatch(row.effectId, (current) => {
        exact(current, input);
        if (
          current.cancelledAt !== undefined ||
          !["pending", "failed", "leased", "unknown"].includes(current.status)
        )
          return current;
        return {
          ...current,
          cancelledAt: now(),
          updatedAt: now(),
          ...(!current.dispatch && current.status !== "unknown"
            ? {
                status: "dead_letter" as const,
                notApplied: true,
                leaseOwner: undefined,
                leaseExpiresAt: undefined,
              }
            : {}),
        };
      });
      if (!ok) throw Error("Cancellation requires reconciliation");
    },
  };
};
