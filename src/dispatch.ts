import {
  spendCall,
  withSpendRun,
  type SpendPolicy,
} from "@absolutejs/billing/spend";
import type {
  EffectStore,
  EffectRecord,
  EffectRecoveryStore,
  EffectAttemptKind,
} from "./types";

type Proof = { operator: string; evidence: string; reason: string };
export type DispatchState = {
  noEffectEvidence?: Array<{ authorizationId: string; evidence: string }>;
  grants?: string[];
  dispatch?: {
    kind: EffectAttemptKind;
    authorizationId: string;
    startedAt: number;
  };
  cancelledAt?: number;
  notApplied?: boolean;
  compensationReviews?: Array<
    Proof & { at: number; applied: boolean; authorizationId: string }
  >;
};
export type DispatchGrant = {
  authorizationId: string;
  expiresAt: number;
  check: () => Promise<boolean>;
} & ({ kind: "paid"; policy: SpendPolicy } | { kind: "no-cost" });
export type AuthorizeDispatch = (
  effect: Readonly<EffectRecord>,
  kind: EffectAttemptKind,
) => Promise<DispatchGrant>;
type Mutation = (current: EffectRecord) => EffectRecord | undefined;
export type UpdateDispatch = (id: string, change: Mutation) => Promise<boolean>;
const valid = (v: string) =>
  typeof v === "string" && !!v.trim() && v.length <= 512;
const clear = (
  row: EffectRecord,
  status: EffectRecord["status"],
  now: number,
): EffectRecord => ({
  ...row,
  status,
  updatedAt: now,
  leaseOwner: undefined,
  leaseExpiresAt: undefined,
});
const uncertain = (row: EffectRecord, now: number): EffectRecord => ({
  ...clear(
    row,
    row.dispatch?.kind === "compensate" ? "compensation_unknown" : "unknown",
    now,
  ),
  error: "Dispatch requires reviewed reconciliation",
});

export function protectClaims(store: EffectStore & EffectRecoveryStore) {
  // A prior worker may have sent the request. Never return this claim for dispatch.
  async function check(row: EffectRecord | undefined, now: number) {
    if (!row?.dispatch) return row;
    await store.updateDispatch(row.effectId, (current) =>
      current.dispatch &&
      current.leaseOwner === row.leaseOwner &&
      current.status === row.status &&
      current.attempts === row.attempts
        ? uncertain(current, now)
        : undefined,
    );
    return undefined;
  }
  return {
    ...store,
    resolveUnknown: async (
      input: Parameters<EffectRecoveryStore["resolveUnknown"]>[0],
    ) => {
      const r = input.reconciliation;
      const target = {
        confirmed_succeeded: "succeeded",
        confirmed_not_applied: "pending",
        dead_letter: "dead_letter",
      }[r.resolution];
      if (
        !target ||
        target !== input.status ||
        input.effectId !== r.effectId ||
        ![r.tenantId, r.actorId, r.reconciliationId, r.evidenceReference].every(
          valid,
        ) ||
        !["operator", "provider_query", "provider_webhook"].includes(r.source)
      )
        return false;
      if (input.status !== "pending")
        return store.resolveUnknown({ ...input, notApplied: false });
      const current = await store.get(input.effectId);
      if (
        !current ||
        current.tenantId !== r.tenantId ||
        current.dispatch?.authorizationId !== input.expectedAuthorizationId
      )
        return false;
      const cancelled =
        input.status === "pending" && current.cancelledAt !== undefined;
      return store.resolveUnknown({
        ...input,
        status: cancelled ? "dead_letter" : input.status,
        notApplied: cancelled,
      });
    },
    claim: async (w: string, l: number, n: number) =>
      check(await store.claim(w, l, n), n),
    claimEffect: async (id: string, w: string, l: number, n: number) =>
      check(await store.claimEffect(id, w, l, n), n),
    startCompensation: async (id: string, w: string, n: number, l?: number) =>
      check(await store.startCompensation(id, w, n, l), n),
  };
}
export function expireDispatch(
  store: EffectStore,
  id: string,
  now = Date.now(),
) {
  return store.updateDispatch(id, (row) =>
    row.dispatch &&
    ["leased", "compensating"].includes(row.status) &&
    (row.leaseExpiresAt ?? 0) <= now
      ? uncertain(row, now)
      : undefined,
  );
}
export function reviewCompensation(
  store: EffectStore,
  input: Proof & {
    effectId: string;
    tenantId: string;
    authorizationId: string;
    applied: boolean;
  },
) {
  const { operator, evidence, reason, tenantId, authorizationId, applied } =
    input;
  if (
    ![operator, evidence, reason, tenantId, authorizationId].every(valid) ||
    typeof applied !== "boolean"
  )
    throw Error("Invalid compensation review");
  return store.updateDispatch(input.effectId, (row) => {
    if (
      row.tenantId !== tenantId ||
      row.status !== "compensation_unknown" ||
      row.dispatch?.kind !== "compensate" ||
      row.dispatch.authorizationId !== authorizationId
    )
      return;
    const at = Date.now();
    return {
      ...clear(row, applied ? "compensated" : "succeeded", at),
      dispatch: undefined,
      error: undefined,
      compensationReviews: [
        ...(row.compensationReviews ?? []),
        { operator, evidence, reason, at, applied, authorizationId },
      ],
    };
  });
}
/** Only trusted adapters with verified evidence of non-application may throw this. */
export class ConfirmedNoEffectError extends Error {
  constructor(readonly evidence: string) {
    super("Confirmed not applied");
    if (!valid(evidence)) throw Error("Evidence required");
  }
}
export class DispatchUncertain extends Error {}
export async function dispatch<T>(
  store: EffectStore,
  effect: EffectRecord,
  kind: EffectAttemptKind,
  authorize: AuthorizeDispatch,
  now: () => number,
  signal: AbortSignal,
  call: (signal: AbortSignal) => Promise<T>,
) {
  const controller = new AbortController();
  const combined = AbortSignal.any([signal, controller.signal]);
  const grant = await authorize(structuredClone(effect), kind);
  const { authorizationId, expiresAt } = grant;
  const live = async () =>
    valid(authorizationId) &&
    Number.isSafeInteger(expiresAt) &&
    expiresAt > now() &&
    (await grant.check()) === true &&
    expiresAt > now();
  if ((grant.kind !== "no-cost" && grant.kind !== "paid") || !(await live()))
    throw Error("Authorization denied");
  const paid = grant.kind === "paid" ? grant.policy : undefined;
  if (
    grant.kind === "paid" &&
    (!store.durable || !paid || paid.authorizationId !== authorizationId)
  )
    throw Error("Billing grant mismatch");
  combined.throwIfAborted();
  const ok = await store.updateDispatch(effect.effectId, (row) => {
    const at = now();
    if (
      row.tenantId !== effect.tenantId ||
      row.leaseOwner !== effect.leaseOwner ||
      row.attempts !== effect.attempts ||
      row.status !== (kind === "execute" ? "leased" : "compensating") ||
      row.dispatch ||
      row.cancelledAt !== undefined ||
      row.grants?.includes(authorizationId) ||
      expiresAt <= at ||
      (row.leaseExpiresAt ?? 0) <= at
    )
      return;
    return {
      ...row,
      updatedAt: at,
      grants: [...(row.grants ?? []), authorizationId],
      dispatch: { kind, authorizationId, startedAt: at },
    };
  });
  if (!ok) throw Error("Dispatch fenced");
  const verify = async () => {
    if (!(await live())) throw Error("Authorization revoked");
    const row = await store.get(effect.effectId);
    if (
      !row ||
      row.cancelledAt !== undefined ||
      row.dispatch?.authorizationId !== authorizationId ||
      row.leaseOwner !== effect.leaseOwner ||
      (row.leaseExpiresAt ?? 0) <= now() ||
      expiresAt <= now()
    )
      throw Error("Dispatch revoked");
    combined.throwIfAborted();
  };
  let checking = false;
  const timer = setInterval(() => {
    if (checking || combined.aborted) return;
    checking = true;
    void verify()
      .catch(() => controller.abort())
      .finally(() => {
        checking = false;
      });
  }, 100);
  const invoke = async () => {
    await verify();
    return call(combined);
  };
  try {
    if (paid)
      return await withSpendRun(paid, () =>
        spendCall(
          {
            kind: "tool",
            route: effect.handler + "." + kind,
            input: {
              tenantId: effect.tenantId,
              effectId: effect.effectId,
              actionId: effect.actionId,
              idempotencyKey: effect.idempotencyKey,
              input: effect.input,
              inputDigest: effect.inputDigest,
              kind,
              result: effect.result,
            },
          },
          invoke,
        ),
      );
    return await invoke();
  } catch (error) {
    if (paid || combined.aborted)
      throw new DispatchUncertain("Dispatch requires review");
    if (
      error instanceof ConfirmedNoEffectError &&
      !(await store.updateDispatch(effect.effectId, (row) =>
        row.dispatch?.authorizationId === authorizationId &&
        row.leaseOwner === effect.leaseOwner &&
        row.cancelledAt === undefined &&
        (row.leaseExpiresAt ?? 0) > now()
          ? {
              ...row,
              noEffectEvidence: [
                ...(row.noEffectEvidence ?? []),
                { authorizationId, evidence: error.evidence },
              ],
            }
          : undefined,
      ))
    )
      throw new DispatchUncertain("Missing no-effect evidence");
    throw error;
  } finally {
    clearInterval(timer);
  }
}
