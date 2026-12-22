import { testDispatch } from "./testDispatch";
import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/pglite";
import {
  compensateEffect,
  createDrizzleEffectStore,
  createEffectWorker,
  createMemoryEffectStore,
  createPostgresEffectStore,
  executionPostgresSchemaSql,
  executionTenantInventoryPostgresSchemaSql,
  type EffectRecord,
  type EffectStore,
} from "../src";

const record = (effectId: string): EffectRecord => ({
  actionId: "a",
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId,
  handler: "send",
  idempotencyKey: effectId,
  input: {},
  inputDigest: "d",
  status: "pending",
  tenantId: "t",
  updatedAt: 0,
});

const succeeded = async (store: EffectStore, effectId: string) => {
  await store.enqueue(record(effectId));
  await store.claim("w", 1_000, 10);
  expect(await store.succeed(effectId, "w", { ok: true }, 20)).toBe(true);
};

/* A compensation whose worker stopped can be taken over once its lease
 * expires, renewed while held, and finished by its new owner. */
const takesOverAbandonedCompensation = async (store: EffectStore) => {
  await succeeded(store, "e");
  expect(await store.startCompensation("e", "gone", 1_000, 100)).toMatchObject({
    leaseExpiresAt: 1_100,
    leaseOwner: "gone",
    status: "compensating",
  });
  expect(await store.startCompensation("e", "w2", 1_050, 100)).toBeUndefined();
  expect(await store.startCompensation("e", "w2", 1_200, 100)).toMatchObject({
    leaseOwner: "w2",
    status: "compensating",
  });
  expect(await store.heartbeat("e", "gone", 100, 1_210)).toBe(false);
  expect(await store.heartbeat("e", "w2", 100, 1_250)).toBe(true);
  expect(await store.finishCompensation("e", "gone", 1_260)).toBe(false);
  expect(await store.finishCompensation("e", "w2", 1_270)).toBe(true);
  const finished = await store.get("e");
  expect(finished?.status).toBe("compensated");
  expect(finished?.leaseExpiresAt).toBeUndefined();
};

test("memory: an abandoned compensation is taken over after its lease", () =>
  takesOverAbandonedCompensation(createMemoryEffectStore()));

for (const adapter of ["postgres", "drizzle"] as const)
  test(`${adapter}: an abandoned compensation is taken over after its lease`, async () => {
    const client = new PGlite();
    try {
      await client.exec(
        executionPostgresSchemaSql() +
          executionTenantInventoryPostgresSchemaSql(),
      );
      await takesOverAbandonedCompensation(
        adapter === "postgres"
          ? createPostgresEffectStore({
              client: {
                query: async <Row>(
                  text: string,
                  values?: readonly unknown[],
                ) => ({
                  rows: (
                    await client.query<Row>(text, values ? [...values] : [])
                  ).rows,
                }),
              },
            })
          : createDrizzleEffectStore(drizzle({ client })),
      );
    } finally {
      await client.close();
    }
  });

test("compensateEffect finishes a compensation abandoned by a stopped process", async () => {
  const store = createMemoryEffectStore();
  await succeeded(store, "e");
  await store.startCompensation("e", "gone", 1_000, 100);
  const refunds: string[] = [];
  const compensated = await compensateEffect({
    authorizeDispatch: testDispatch,
    effectId: "e",
    handlers: {
      send: {
        compensate: async (_result, context) => {
          refunds.push(context.idempotencyKey);
        },
        execute: async () => undefined,
      },
    },
    leaseMs: 100,
    now: () => 2_000,
    store,
  });
  expect(compensated).toBe(true);
  expect(refunds).toEqual(["e:compensate"]);
});

test("the standalone worker keeps its lease while a slow handler runs", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(record("slow"));
  let release = () => {};
  const slow = new Promise<void>((resolve) => {
    release = resolve;
  });
  let calls = 0;
  const handlers = {
    send: {
      execute: async () => {
        calls += 1;
        await slow;
        return "done";
      },
    },
  };
  const first = createEffectWorker({
    authorizeDispatch: testDispatch,
    handlers,
    leaseMs: 60,
    store,
    workerId: "w1",
  }).runOnce();
  await Bun.sleep(150);
  // Without renewal the 60 ms lease would have expired twice over.
  expect(
    await createEffectWorker({
      authorizeDispatch: testDispatch,
      handlers,
      leaseMs: 60,
      store,
      workerId: "w2",
    }).runOnce(),
  ).toBeUndefined();
  release();
  await first;
  expect(calls).toBe(1);
  expect((await store.get("slow"))?.status).toBe("succeeded");
});
