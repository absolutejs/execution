import { testDispatch } from "./testDispatch";
import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import {
  createEffectWorker,
  createExecutionOutboxDispatcher,
  createMemoryEffectAdapterHealthStore,
  createMemoryEffectReconciliationSchedulerStore,
  createMemoryEffectStore,
  type EffectAdapterRegistryRecord,
  type EffectRecord,
} from "../src";
import {
  clearExecutionHealthLog,
  createExecutionHealthChecks,
  type ExecutionHealthCheckName,
  type ExecutionHealthOptions,
} from "../src/health";

beforeEach(() => clearExecutionHealthLog());
afterEach(() => clearExecutionHealthLog());

const record = (effectId: string, overrides: Partial<EffectRecord> = {}) => ({
  actionId: "a",
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId,
  handler: "send",
  idempotencyKey: effectId,
  input: {},
  inputDigest: "d",
  status: "pending" as const,
  tenantId: "t",
  updatedAt: 0,
  ...overrides,
});

const run = async (
  name: ExecutionHealthCheckName,
  options: ExecutionHealthOptions = {},
) => {
  const check = createExecutionHealthChecks({ graceMs: 0, ...options }).find(
    (entry) => entry.name === name,
  );
  if (!check) throw new Error(`no check ${name}`);
  return check.check();
};

describe("execution health", () => {
  test("names its call checks; durable checks only with their stores", () => {
    expect(createExecutionHealthChecks().map((check) => check.name)).toEqual([
      "execution_store",
      "execution_queue",
      "execution_handlers",
      "execution_adapters",
      "execution_leases",
      "execution_reconciliation",
      "execution_scheduler",
    ]);
    const all = createExecutionHealthChecks({
      adapterHealth: createMemoryEffectAdapterHealthStore(),
      adapters: { list: async () => [] },
      effects: createMemoryEffectStore(),
      scheduler: {
        schedulerId: "s",
        store: createMemoryEffectReconciliationSchedulerStore(),
      },
    });
    expect(all.slice(-3).map((check) => check.name)).toEqual([
      "execution_effects",
      "execution_adapter_freshness",
      "execution_scheduler_due",
    ]);
    expect(all.every((check) => check.describe?.audience === "team")).toBe(
      true,
    );
  });

  test("a worker run records the store, handler and lease; a failing handler counts", async () => {
    const store = Object.freeze(createMemoryEffectStore());
    await store.enqueue(record("e1"));
    await createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers: { send: { execute: async () => "ok" } },
      store,
      workerId: "w",
    }).runOnce();
    expect(await run("execution_store")).toMatchObject({ status: "pass" });
    expect(await run("execution_handlers")).toMatchObject({ status: "pass" });
    await store.enqueue(record("e2", { idempotencyKey: "e2" }));
    await createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers: {
        send: {
          execute: async () => {
            throw Object.assign(new Error("provider down"), { status: 503 });
          },
        },
      },
      store,
      workerId: "w",
    }).runOnce();
    expect(await run("execution_handlers")).toMatchObject({
      message: expect.stringContaining("it can't be reached"),
      observed: { failing: ["send"] },
      status: "warn",
    });
  });

  test("a failing queue is recorded by the outbox dispatcher", async () => {
    const store = createMemoryEffectStore();
    await store.enqueue(record("e1"));
    const dispatcher = createExecutionOutboxDispatcher({
      queue: {
        enqueue: async () => {
          throw new Error("connect ECONNREFUSED");
        },
      },
      store,
    });
    for (let attempt = 0; attempt < 3; attempt += 1)
      await Promise.resolve()
        .then(() => dispatcher.runOnce())
        .catch(() => undefined);
    expect(await run("execution_queue")).toMatchObject({ status: "fail" });
  });

  test("effects reports stuck and failed effects from the store", async () => {
    const store = createMemoryEffectStore();
    const now = 10 * 60 * 60_000;
    expect(
      await run("execution_effects", { effects: store, now: () => now }),
    ).toMatchObject({ status: "pass" });
    await store.enqueue(record("waiting"));
    await store.enqueue(record("dead", { idempotencyKey: "dead" }));
    await store.claim("w", 1_000, now - 60001);
    await store.fail(
      "waiting",
      "w",
      { error: "x", status: "dead_letter" },
      now - 60_000,
    );
    const result = await run("execution_effects", {
      effects: store,
      now: () => now,
    });
    expect(result.status).toBe("warn");
    expect(result.observed).toMatchObject({ deadLettered: 1, waiting: 1 });
  });

  test("adapter freshness fails once provider checks fail past staleAfterMs", async () => {
    const health = createMemoryEffectAdapterHealthStore();
    const adapter = {
      active: true,
      descriptor: {
        adapterId: "pay",
        reconciliation: {
          mode: "query",
          query: { health: { staleAfterMs: 60_000 } },
        },
      },
    } as unknown as EffectAdapterRegistryRecord;
    const options = {
      adapterHealth: health,
      adapters: { list: async () => [adapter] },
      now: () => 200_000,
    };
    const observe = (status: "failed" | "healthy", checkedAt: number) =>
      health.observe({
        adapterId: "pay",
        checkedAt,
        code: status === "healthy" ? "query_succeeded" : "query_failed",
        provider: "pay",
        scopeId: "install-1",
        signal: "provider-query",
        status,
        tenantId: "t",
      });
    await observe("healthy", 100_000);
    await observe("failed", 190_000);
    // The last success was 100 s ago, past the 60 s the adapter allows.
    expect(await run("execution_adapter_freshness", options)).toMatchObject({
      observed: { stale: ["pay"] },
      status: "fail",
    });
    await observe("healthy", 195_000);
    expect(await run("execution_adapter_freshness", options)).toMatchObject({
      status: "pass",
    });
  });

  test("scheduler due warns when an enabled scheduler is overdue", async () => {
    const store = createMemoryEffectReconciliationSchedulerStore();
    await store.initialize({
      enabled: true,
      intervalMs: 60_000,
      now: 0,
      schedulerId: "s",
    });
    const scheduler = { schedulerId: "s", store };
    expect(
      await run("execution_scheduler_due", { now: () => 1_000, scheduler }),
    ).toMatchObject({ status: "pass" });
    expect(
      await run("execution_scheduler_due", {
        now: () => 60 * 60_000,
        scheduler,
      }),
    ).toMatchObject({
      message: expect.stringContaining("overdue"),
      status: "warn",
    });
  });
});
