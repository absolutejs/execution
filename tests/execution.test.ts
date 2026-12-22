import { testDispatch } from "./testDispatch";
import { describe, expect, test } from "bun:test";
import {
  createAgentRuntime,
  createMemoryAgentRuntimeStore,
} from "@absolutejs/agent-runtime";
import {
  createInMemoryJobStore,
  createJobRegistry,
  createQueueWorker,
} from "@absolutejs/queue";
import {
  compensateEffect,
  createAgentRuntimeEffectExecutor,
  createEffectWorker,
  createExecutionOutboxDispatcher,
  createExecutionQueueHandler,
  createMemoryEffectStore,
  executionJobs,
  UnknownEffectOutcomeError,
  type EffectRecord,
  type ExecutionQueueStore,
} from "../src";

const effect = (id: string): EffectRecord => ({
  actionId: "action-1",
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId: id,
  handler: "send",
  idempotencyKey: id,
  input: { message: "hello" },
  inputDigest: "sha256:digest",
  status: "pending",
  tenantId: "tenant-1",
  updatedAt: 0,
});

describe("standalone effect worker", () => {
  test("does not double claim and records success", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(effect("e1"));
    let calls = 0;
    const worker = createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers: { send: { execute: async () => ({ calls: ++calls }) } },
      now: () => 1,
      store,
      workerId: "worker-1",
    });
    await Promise.all([worker.runOnce(), worker.runOnce()]);
    expect(calls).toBe(1);
    expect((await store.get("e1"))?.status).toBe("succeeded");
  });

  test("quarantines unknown outcomes for reconciliation", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(effect("e2"));
    const worker = createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers: {
        send: {
          execute: async () => {
            throw new UnknownEffectOutcomeError();
          },
        },
      },
      now: () => 1,
      store,
      workerId: "worker-1",
    });
    await worker.runOnce();
    expect((await store.get("e2"))?.status).toBe("unknown");
    expect(
      await store.resolveUnknown({
        expectedAuthorizationId: (await store.get("e2"))?.dispatch
          ?.authorizationId,
        effectId: "e2",
        result: { providerId: "p" },
        status: "succeeded",
        updatedAt: 2,
        reconciliation: {
          effectId: "e2",
          actorId: "operator",
          tenantId: "tenant-1",
          reconciliationId: "r",
          source: "operator",
          resolution: "confirmed_succeeded",
          createdAt: 2,
          evidenceReference: "receipt",
          note: "verified",
        },
      }),
    ).toBe(true);
  });
});

describe("queue bridge and transactional outbox", () => {
  test("dispatches one idempotent queue job and executes it", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(effect("queued-1"));
    const jobs: Parameters<ExecutionQueueStore["enqueue"]>[0][] = [];
    const queue: ExecutionQueueStore = {
      enqueue: async (job) => {
        jobs.push(job);
        return crypto.randomUUID();
      },
    };
    const dispatcher = createExecutionOutboxDispatcher({
      now: () => 1,
      queue,
      store,
      workerId: "outbox-1",
    });
    expect(await dispatcher.runOnce()).toBe("effect:queued-1");
    expect(await dispatcher.runOnce()).toBeUndefined();
    expect(jobs[0]?.idempotencyKey).toBe("effect:queued-1");

    const handler = createExecutionQueueHandler({
      authorizeDispatch: testDispatch,
      handlers: { send: { execute: async () => ({ providerId: "p1" }) } },
      now: () => 2,
      store,
      workerId: "effect-1",
    });
    await handler(
      { effectId: "queued-1" },
      {
        attempts: 0,
        id: crypto.randomUUID(),
        kind: "absolutejs.execution.effect",
        maxAttempts: 5,
        signal: new AbortController().signal,
      },
    );
    expect((await store.get("queued-1"))?.result).toEqual({ providerId: "p1" });
  });

  test("atomically quarantines a lost completion with only its provider reference", async () => {
    const retained = createMemoryEffectStore();
    await retained.enqueue(effect("queued-uncertain"));
    const store = {
      ...retained,
      succeed: async () => false,
    };
    const handler = createExecutionQueueHandler({
      authorizeDispatch: testDispatch,
      handlers: {
        send: {
          execute: async () => ({
            adapterId: "provider.adapter",
            effect: "message.send",
            installationId: "installation-1",
            output: { privateResponse: "never-retain-this" },
            reconciliationReference: {
              adapterId: "provider.adapter",
              provider: "provider",
              resourceId: "provider-resource-1",
            },
          }),
        },
      },
      now: () => 2,
      store,
      workerId: "effect-uncertain",
    });
    await handler(
      { effectId: "queued-uncertain" },
      {
        attempts: 0,
        id: crypto.randomUUID(),
        kind: "absolutejs.execution.effect",
        maxAttempts: 5,
        signal: new AbortController().signal,
      },
    );
    const uncertain = await retained.get("queued-uncertain");
    expect(uncertain?.status).toBe("unknown");
    expect(uncertain?.reconciliationReference).toEqual({
      adapterId: "provider.adapter",
      provider: "provider",
      resourceId: "provider-resource-1",
    });
    expect(JSON.stringify(uncertain)).not.toContain("never-retain-this");
    expect(uncertain?.result).toBeUndefined();
  });

  test("a stale attempt cannot quarantine a newer execution lease", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(effect("stale-uncertain"));
    const first = await store.claimEffect("stale-uncertain", "worker-1", 1, 1);
    const second = await store.claimEffect("stale-uncertain", "worker-2", 1, 2);
    expect(first?.attempts).toBe(1);
    expect(second?.attempts).toBe(2);
    expect(
      await store.quarantineUnknown(
        "stale-uncertain",
        first!.attempts,
        { error: "stale" },
        3,
      ),
    ).toBe(false);
    expect((await store.get("stale-uncertain"))?.status).toBe("leased");
  });

  test("is structurally compatible with the real AbsoluteJS queue worker", async () => {
    const effects = createMemoryEffectStore();
    await effects.enqueue(effect("real-queue"));
    const queueStore = createInMemoryJobStore(executionJobs);
    const dispatcher = createExecutionOutboxDispatcher({
      queue: queueStore,
      store: effects,
    });
    await dispatcher.runOnce();
    const registry = createJobRegistry(executionJobs).on(
      "absolutejs.execution.effect",
      createExecutionQueueHandler({
        authorizeDispatch: testDispatch,
        handlers: { send: { execute: async () => "delivered" } },
        store: effects,
      }),
    );
    await createQueueWorker({ registry, store: queueStore }).runOnce();
    expect((await effects.get("real-queue"))?.status).toBe("succeeded");
  });

  test("returns a failed outbox lease for retry when queue enqueue fails", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(effect("queued-2"));
    let calls = 0;
    const queue: ExecutionQueueStore = {
      enqueue: async () => {
        calls += 1;
        if (calls === 1) throw new Error("queue unavailable");
        return crypto.randomUUID();
      },
    };
    const dispatcher = createExecutionOutboxDispatcher({ queue, store });
    await expect(dispatcher.runOnce()).rejects.toThrow("queue unavailable");
    expect(await dispatcher.runOnce()).toBe("effect:queued-2");
  });
});

test("compensation is explicit, idempotency-scoped, and recorded", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(effect("comp-1"));
  const claimed = await store.claimEffect("comp-1", "execute", 1_000, 1);
  expect(claimed).toBeDefined();
  await store.succeed("comp-1", "execute", { providerId: "p1" }, 2);
  let key = "";
  expect(
    await compensateEffect({
      authorizeDispatch: testDispatch,
      effectId: "comp-1",
      handlers: {
        send: {
          execute: async () => undefined,
          compensate: async (_result, context) => {
            key = context.idempotencyKey;
          },
        },
      },
      now: () => 3,
      store,
      workerId: "compensator",
    }),
  ).toBe(true);
  expect(key).toBe("comp-1:compensate");
  expect((await store.get("comp-1"))?.status).toBe("compensated");
  expect((await store.listAttempts("comp-1"))[0]?.kind).toBe("compensate");
});

for (const cancel of [true, false, "unknown"] as const)
  test("bridges a runtime wait, cancel=" + cancel, async () => {
    let clock = 0;
    const effects = createMemoryEffectStore();
    const runtime = createAgentRuntime({
      driverSpend: () => ({ kind: "no-cost" }),
      driver: {
        next: async ({ steps }) =>
          steps.some(({ kind }) => kind === "effect.completed")
            ? { output: { ok: true }, type: "complete" }
            : {
                idempotencyKey: "simulate-1",
                input: { plan: "preview" },
                name: "simulation.complete",
                type: "effect",
              },
      },
      effects: createAgentRuntimeEffectExecutor({
        authorize: async () => ({
          actionId: "action-simulate-1",
          inputDigest: "sha256:simulate-1",
        }),
        now: () => clock,
        store: { ...effects, durable: true },
      }),
      now: () => clock,
      store: createMemoryAgentRuntimeStore(),
    });
    const run = await runtime.start({
      actor: { agentId: "agent-1", tenantId: "tenant-1", userId: "user-1" },
      agent: {
        descriptorDigest: "sha256:agent",
        descriptorId: "https://agent.example/descriptor",
        descriptorVersion: "1.0.0",
      },
      goal: "Preview",
      input: {},
    });
    expect((await runtime.workOne("runtime-1"))?.status).toBe("waiting");
    expect(await effects.list({ limit: 10, tenantId: "tenant-2" })).toEqual([]);
    const [pending] = await effects.list({ limit: 10, tenantId: "tenant-1" });
    expect(pending?.runId).toBe(run.id);
    if (cancel === "unknown") {
      const effectId = pending!.effectId;
      await createEffectWorker({
        authorizeDispatch: testDispatch,
        store: effects,
        workerId: "w",
        now: () => clock,
        handlers: {
          "simulation.complete": {
            execute: async () => {
              throw Error("unclear");
            },
          },
        },
      }).runOnce();
      const held = await effects.get(effectId);
      expect(held?.status).toBe("unknown");
      await runtime.cancel(run.id, { tenantId: "tenant-1", userId: "user-1" });
      expect((await effects.get(effectId))?.status).toBe("unknown");
      expect(
        await effects.resolveUnknown({
          effectId,
          expectedAuthorizationId: held!.dispatch!.authorizationId,
          status: "pending",
          updatedAt: clock,
          reconciliation: {
            effectId,
            tenantId: "tenant-1",
            actorId: "reviewer",
            source: "operator",
            resolution: "confirmed_not_applied",
            reconciliationId: "review",
            evidenceReference: "case",
            note: "verified",
            createdAt: clock,
          },
        }),
      ).toBe(true);
      expect(await effects.claim("after-review", 1000, clock)).toBeUndefined();
      expect((await effects.get(effectId))?.notApplied).toBe(true);
      return;
    }
    if (cancel) {
      await runtime.cancel(run.id, { tenantId: "tenant-1", userId: "user-1" });
      expect(await effects.claim("w", 1000, clock)).toBeUndefined();
      expect((await effects.get(pending!.effectId))?.notApplied).toBe(true);
      return;
    }
    await createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers: {
        "simulation.complete": {
          execute: async () => ({ simulated: true }),
        },
      },
      now: () => clock,
      store: effects,
      workerId: "effect-1",
    }).runOnce();
    clock = 1_001;
    expect((await runtime.workOne("runtime-2"))?.status).toBe("completed");
  });

test("queue handler renews a long-running effect and stops renewing after completion", async () => {
  const base = createMemoryEffectStore();
  await base.enqueue(effect("long"));
  let renewals = 0;
  const store = {
    ...base,
    heartbeat: async (...args: Parameters<typeof base.heartbeat>) => {
      renewals++;
      return base.heartbeat(...args);
    },
  };
  const handler = createExecutionQueueHandler({
    authorizeDispatch: testDispatch,
    store,
    leaseMs: 60,
    heartbeatMs: 10,
    handlers: {
      send: {
        execute: async () => {
          await Bun.sleep(140);
          return "done";
        },
      },
    },
  });
  await handler(
    { effectId: "long" },
    {
      attempts: 0,
      id: "job",
      kind: "absolutejs.execution.effect",
      maxAttempts: 3,
      signal: new AbortController().signal,
    },
  );
  expect(renewals).toBeGreaterThan(2);
  expect((await base.get("long"))?.status).toBe("succeeded");
  const final = renewals;
  await Bun.sleep(30);
  expect(renewals).toBe(final);
});

for (const mode of ["lost", "error", "abort"] as const) {
  test(`queue handler quarantines ${mode} during provider execution`, async () => {
    const base = createMemoryEffectStore();
    await base.enqueue(effect(mode));
    const abort = new AbortController();
    let calls = 0;
    const store = {
      ...base,
      heartbeat: async () => {
        if (mode === "error") throw new Error("database unavailable");
        if (mode === "abort") abort.abort();
        return false;
      },
    };
    const handler = createExecutionQueueHandler({
      authorizeDispatch: testDispatch,
      store,
      leaseMs: 60,
      heartbeatMs: 5,
      handlers: {
        send: {
          execute: async (_, { signal }) => {
            calls++;
            await new Promise<void>((resolve) =>
              signal.addEventListener("abort", () => resolve(), { once: true }),
            );
            return "provider might have succeeded";
          },
        },
      },
    });
    const context = {
      attempts: 0,
      id: "job",
      kind: "absolutejs.execution.effect" as const,
      maxAttempts: 3,
      signal: abort.signal,
    };
    await handler({ effectId: mode }, context);
    expect((await base.get(mode))?.status).toBe("unknown");
    await handler(
      { effectId: mode },
      { ...context, signal: new AbortController().signal },
    );
    expect(calls).toBe(1);
  });
}

for (const completion of ["lease-lost", "write-failed", "ack-lost"] as const) {
  test(`completion ${completion} never retries the provider or prematurely seals the attempt`, async () => {
    const retained = createMemoryEffectStore();
    const id = `completion-${completion}`;
    await retained.enqueue(effect(id));
    let calls = 0;
    const store = {
      ...retained,
      // Durable stores only finish running attempts. Memory normally permits
      // overwrites, which previously hid a premature success audit entry.
      finishAttempt: async (
        ...args: Parameters<typeof retained.finishAttempt>
      ) => {
        const attempt = (await retained.listAttempts(id)).find(
          (a) => a.attemptId === args[0],
        );
        if (attempt?.outcome === "running")
          await retained.finishAttempt(...args);
      },
      succeed: async (...args: Parameters<typeof retained.succeed>) => {
        if (completion === "lease-lost") return false;
        if (completion === "ack-lost") await retained.succeed(...args);
        throw new Error("completion connection lost");
      },
    };
    const handler = createExecutionQueueHandler({
      authorizeDispatch: testDispatch,
      handlers: {
        send: {
          execute: async () => {
            calls++;
            return { providerId: "sent" };
          },
        },
      },
      store,
    });
    const context = {
      attempts: 0,
      id,
      kind: "absolutejs.execution.effect" as const,
      maxAttempts: 5,
      signal: new AbortController().signal,
    };
    await handler({ effectId: id }, context);
    await handler({ effectId: id }, context);
    expect(calls).toBe(1);
    expect((await retained.get(id))?.status).toBe(
      completion === "ack-lost" ? "succeeded" : "unknown",
    );
    expect((await retained.listAttempts(id)).map((a) => a.outcome)).toEqual([
      "unknown",
    ]);
  });
}

test("standalone completion write failure requires reconciliation", async () => {
  const retained = createMemoryEffectStore();
  await retained.enqueue(effect("standalone-write-failed"));
  let calls = 0;
  const worker = createEffectWorker({
    authorizeDispatch: testDispatch,
    handlers: { send: { execute: async () => ++calls } },
    store: {
      ...retained,
      succeed: async () => {
        throw new Error("connection lost");
      },
    },
    workerId: "standalone",
  });
  await worker.runOnce();
  await worker.runOnce();
  expect(calls).toBe(1);
  expect((await retained.get("standalone-write-failed"))?.status).toBe(
    "unknown",
  );
});
