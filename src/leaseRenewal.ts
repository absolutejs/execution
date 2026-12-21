import { recordExecutionProblem, recordExecutionSuccess } from "./healthLog";
import type { EffectStore } from "./types";

/**
 * Renew an effect's lease every third of `leaseMs` while work runs, so a
 * handler slower than the lease isn't claimed and run again by another
 * worker. When a renewal is refused or fails, `lost` fires once and renewing
 * stops. Call `stop` when the work settles; it waits for a renewal in flight.
 */
export const renewEffectLease = ({
  effectId,
  key,
  leaseMs,
  lost,
  now,
  owner,
  store,
}: {
  effectId: string;
  /** What holds the lease, for `@absolutejs/execution/health`. */
  key: string;
  leaseMs: number;
  lost: (cause?: unknown) => void;
  now: () => number;
  owner: string;
  store: Pick<EffectStore, "heartbeat">;
}) => {
  let held = true;
  let renewal: Promise<void> | undefined;
  const renew = async () => {
    try {
      if (await store.heartbeat(effectId, owner, leaseMs, now())) {
        recordExecutionSuccess("leases", key);
        return;
      }
      held = false;
      recordExecutionProblem("leases", key, "conflict");
      lost();
    } catch (cause) {
      held = false;
      recordExecutionProblem("leases", key, "conflict");
      lost(cause);
    }
  };
  const timer = setInterval(
    () => {
      if (held && !renewal)
        renewal = renew().finally(() => {
          renewal = undefined;
        });
    },
    Math.max(1, Math.floor(leaseMs / 3)),
  );
  return {
    stop: async () => {
      clearInterval(timer);
      await renewal;
    },
  };
};
