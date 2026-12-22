import { ConfirmedNoEffectError } from "../src";
import { testDispatch } from "./testDispatch";
import { expect, test } from "bun:test";
import {
  createMemoryEffectStore,
  createEffectWorker,
  createExecutionQueueHandler,
  UnknownEffectOutcomeError,
  type EffectFailureClassifier,
  type EffectRecord,
} from "../src";
const effect = (): EffectRecord => ({
  actionId: "a",
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId: "e",
  handler: "send",
  idempotencyKey: "e",
  input: {},
  inputDigest: "digest",
  status: "pending",
  tenantId: "t",
  updatedAt: 0,
});
for (const mode of ["queue", "standalone"] as const) {
  for (const scenario of [
    "terminal",
    "retryable",
    "default",
    "unknown",
    "commit",
    "classifierThrows",
    "invalidClassifier",
  ] as const) {
    test(`${mode}: ${scenario} failure policy`, async () => {
      const retained = createMemoryEffectStore();
      await retained.enqueue(effect());
      const store =
        scenario === "commit"
          ? { ...retained, succeed: async () => false }
          : retained;
      let calls = 0,
        classifications = 0;
      const original = new ConfirmedNoEffectError("verified");
      const handlers = {
        send: {
          execute: async () => {
            calls++;
            if (scenario === "commit") return { providerId: "p" };
            if (scenario === "unknown") throw new UnknownEffectOutcomeError();
            throw original;
          },
        },
      };
      const classify: EffectFailureClassifier = () => {
        classifications++;
        if (scenario === "classifierThrows") throw Error("policy unavailable");
        if (scenario === "invalidClassifier")
          return undefined as unknown as boolean;
        return scenario === "retryable";
      };
      const options = {
        authorizeDispatch: testDispatch,
        handlers,
        store,
        now: () => 1,
        workerId: "w",
        ...(scenario === "default" ? {} : { isRetryableError: classify }),
      };
      const handler = createExecutionQueueHandler(options);
      const worker = createEffectWorker(options);
      const run = () =>
        mode === "queue"
          ? handler(
              { effectId: "e" },
              {
                attempts: 0,
                id: "j",
                kind: "absolutejs.execution.effect",
                maxAttempts: 5,
                signal: new AbortController().signal,
              },
            )
          : worker.runOnce();
      if (
        mode === "queue" &&
        (scenario === "retryable" || scenario === "default")
      )
        await expect(run()).rejects.toBe(original);
      else await run();
      const status =
        scenario === "terminal"
          ? "dead_letter"
          : scenario === "retryable" || scenario === "default"
            ? mode === "queue"
              ? "failed"
              : "pending"
            : "unknown";
      expect((await store.get("e"))?.status).toBe(status);
      if (scenario === "terminal")
        expect((await store.get("e"))?.error).toBe("Confirmed not applied");
      if (scenario === "unknown" || scenario === "commit")
        expect(classifications).toBe(0);
      if (status === "dead_letter" || status === "unknown") {
        await run();
        expect(calls).toBe(1);
      }
    });
  }
}
