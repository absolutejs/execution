import { testDispatch } from "./testDispatch";
import { expect, test } from "bun:test";
import {
  CheckpointYieldError,
  createMemoryEffectStore,
  createExecutionQueueHandler,
  createExecutionOutboxDispatcher,
  runCheckpointedSteps,
  type EffectRecord,
  type StepCheckpoint,
  type VersionedStepCheckpoint,
} from "../src";
const effect: EffectRecord = {
  actionId: "batch",
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId: "batch",
  handler: "batch",
  idempotencyKey: "batch",
  input: {},
  inputDigest: "digest",
  status: "pending",
  tenantId: "qa",
  updatedAt: 0,
};

test("checkpoint continuations get fresh jobs without consuming retries or repeating completed work", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(effect);
  let saved: VersionedStepCheckpoint<number> | null = null;
  const calls: number[] = [];
  const jobs: { key?: string; effectId: string }[] = [];
  const dispatch = createExecutionOutboxDispatcher({
    store,
    now: () => 1,
    queue: {
      enqueue: async (job) => {
        jobs.push({ key: job.idempotencyKey, effectId: job.payload.effectId });
      },
    },
  });
  const handler = createExecutionQueueHandler({
    authorizeDispatch: testDispatch,
    store,
    now: () => 1,
    handlers: {
      batch: {
        execute: async (_input, context) =>
          runCheckpointedSteps({
            planKey: "plan",
            steps: [1, 2, 3, 4, 5, 6],
            maxStepsPerAttempt: 1,
            signal: context.signal,
            load: async () => saved,
            save: async (revision, value) => {
              expect(revision).toBe(saved?.revision ?? 0);
              saved = { revision: revision + 1, value };
              return saved.revision;
            },
            beforeStep: async () => true,
            runStep: async (step) => {
              calls.push(step);
              return step;
            },
          }),
      },
    },
  });
  for (let index = 0; index < 6; index++) {
    expect(await dispatch.runOnce()).toBeDefined();
    const job = jobs[index]!;
    await handler(
      { effectId: job.effectId },
      {
        attempts: 0,
        maxAttempts: 1,
        id: String(index),
        kind: "absolutejs.execution.effect",
        signal: new AbortController().signal,
      },
    );
    expect(calls).toEqual([1, 2, 3, 4, 5, 6].slice(0, index + 1));
    expect((await store.get("batch"))?.status).toBe(
      index === 5 ? "succeeded" : "pending",
    );
  }
  expect(new Set(jobs.map((job) => job.key)).size).toBe(6);
  expect(await dispatch.runOnce()).toBeUndefined();
  expect(
    (await store.listAttempts("batch")).map((attempt) => attempt.outcome),
  ).toEqual([
    "deferred",
    "deferred",
    "deferred",
    "deferred",
    "deferred",
    "succeeded",
  ]);
});

test("checkpoint save failure never yields or queues another paid attempt", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(effect);
  const event = await store.claimOutbox("dispatcher", 100, 1);
  await store.publishOutbox(event!.eventId, "dispatcher");
  const handler = createExecutionQueueHandler({
    authorizeDispatch: testDispatch,
    store,
    now: () => 1,
    handlers: {
      batch: {
        execute: async (_input, context) =>
          runCheckpointedSteps({
            planKey: "plan",
            steps: [1, 2],
            maxStepsPerAttempt: 1,
            signal: context.signal,
            load: async () => null,
            save: async (_revision, value: StepCheckpoint<number>) => {
              if (value.completed.length) throw Error("lost save");
              return 1;
            },
            beforeStep: async () => true,
            runStep: async () => 1,
          }),
      },
    },
  });
  await handler(
    { effectId: "batch" },
    {
      attempts: 0,
      maxAttempts: 1,
      id: "job",
      kind: "absolutejs.execution.effect",
      signal: new AbortController().signal,
    },
  );
  expect((await store.get("batch"))?.status).toBe("unknown");
  expect(await store.claimOutbox("dispatcher", 100, 1)).toBeUndefined();
});

test("a lost deferral commit quarantines work instead of reporting success", async () => {
  const base = createMemoryEffectStore();
  await base.enqueue(effect);
  const handler = createExecutionQueueHandler({
    authorizeDispatch: testDispatch,
    store: {
      ...base,
      defer: async () => {
        throw Error("database unavailable");
      },
    },
    now: () => 1,
    handlers: {
      batch: {
        execute: async () => {
          throw new CheckpointYieldError();
        },
      },
    },
  });
  await handler(
    { effectId: "batch" },
    {
      attempts: 0,
      maxAttempts: 1,
      id: "job",
      kind: "absolutejs.execution.effect",
      signal: new AbortController().signal,
    },
  );
  expect((await base.get("batch"))?.status).toBe("unknown");
});

test("expired and foreign leases cannot enqueue a checkpoint continuation", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(effect);
  await store.claimEffect("batch", "owner", 10, 1);
  expect(await store.defer("batch", "other", 2)).toBe(false);
  expect(await store.defer("batch", "owner", 11)).toBe(false);
  expect(await store.defer("batch", "owner", 2)).toBe(true);
  expect(await store.defer("batch", "owner", 2)).toBe(false);
});
