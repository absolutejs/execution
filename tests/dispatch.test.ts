import { testDispatch } from "./testDispatch";
import { expect, test } from "bun:test";
import { drizzle } from "drizzle-orm/bun-sql";
import {
  compensateEffect,
  createDrizzleEffectStore,
  createEffectWorker,
  createMemoryEffectStore,
  createPostgresEffectStore,
  executionPostgresMigrations,
  reviewCompensation,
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
import { SQL } from "bun";
for (const type of ["memory", "postgres", "drizzle"]) {
  test.skipIf(type !== "memory" && !process.env.EXECUTION_TEST_DATABASE_URL)(
    type + " prevents duplicate dispatch and binds compensation review",
    async () => {
      const pg =
        type === "memory"
          ? undefined
          : new SQL(process.env.EXECUTION_TEST_DATABASE_URL!);
      try {
        const namespace = "fenced_" + type;
        if (pg)
          for (const m of executionPostgresMigrations(namespace))
            await pg.unsafe(m.sql).simple();
        const store = !pg
          ? createMemoryEffectStore()
          : type === "drizzle"
            ? createDrizzleEffectStore(drizzle({ client: pg }), { namespace })
            : createPostgresEffectStore({
                namespace,
                client: {
                  query: async <Row>(
                    q: string,
                    args: readonly unknown[] = [],
                  ) => ({ rows: (await pg.unsafe(q, [...args])) as Row[] }),
                },
              });
        let now = 1,
          calls = 0;
        const worker = () =>
          createEffectWorker({
            store,
            authorizeDispatch: testDispatch,
            workerId: "w",
            leaseMs: 1000,
            now: () => now,
            handlers: {
              send: {
                execute: async (): Promise<string> => {
                  calls++;
                  now += 2000;
                  await worker().runOnce();
                  return "sent";
                },
              },
            },
          });
        await store.enqueue(record("one"));
        await worker().runOnce();
        expect(calls).toBe(1);
        const first = await store.get("one");
        expect(first?.status).toBe("unknown");
        expect(first?.dispatch?.authorizationId).toBeTruthy();
        const review = {
          effectId: "one",
          status: "succeeded" as const,
          updatedAt: now,
          result: "sent",
          reconciliation: {
            effectId: "one",
            tenantId: "t",
            actorId: "reviewer",
            source: "operator" as const,
            resolution: "confirmed_succeeded" as const,
            reconciliationId: "r",
            evidenceReference: "receipt",
            note: "verified",
            createdAt: now,
          },
        };
        expect(
          await store.resolveUnknown({
            ...review,
            expectedAuthorizationId: "stale",
          }),
        ).toBe(false);
        expect(
          await store.resolveUnknown({
            ...review,
            expectedAuthorizationId: first?.dispatch?.authorizationId,
          }),
        ).toBe(true);
        let undo = 0;
        const compensate = () =>
          compensateEffect({
            authorizeDispatch: testDispatch,
            store,
            effectId: "one",
            leaseMs: 1000,
            now: () => now,
            handlers: {
              send: {
                execute: async () => {},
                compensate: async () => {
                  undo++;
                  if (undo === 1) throw Error("private");
                },
              },
            },
          });
        await expect(compensate()).rejects.toThrow();
        expect(await compensate()).toBe(false);
        const row = await store.get("one");
        expect(row?.status).toBe("compensation_unknown");
        expect(JSON.stringify(row)).not.toContain("private");
        const resolution = {
          operator: "op",
          evidence: "verified",
          reason: "checked",
          applied: false,
          authorizationId: row!.dispatch!.authorizationId,
          effectId: "one",
          tenantId: "t",
        };
        expect(
          await reviewCompensation(store, { ...resolution, tenantId: "x" }),
        ).toBe(false);
        expect(await reviewCompensation(store, resolution)).toBe(true);
        expect(await compensate()).toBe(true);
        expect(undo).toBe(2);
        await store.enqueue(record("stopped"));
        await worker().runOnce();
        const stopped = await store.get("stopped");
        expect(stopped?.status).toBe("unknown");
        await store.updateDispatch("stopped", (row) => ({
          ...row,
          cancelledAt: now,
        }));
        expect(
          await store.resolveUnknown({
            effectId: "stopped",
            status: "pending",
            updatedAt: now,
            expectedAuthorizationId: stopped?.dispatch?.authorizationId,
            reconciliation: {
              ...review.reconciliation,
              effectId: "stopped",
              reconciliationId: "cancelled-review",
              resolution: "confirmed_not_applied",
            },
          }),
        ).toBe(true);
        expect(
          await store.claimEffect("stopped", "again", 10, now),
        ).toBeUndefined();
        expect(await store.get("stopped")).toMatchObject({
          status: "dead_letter",
          notApplied: true,
        });
        await store.enqueue(record("late"));
        await store.claimEffect("late", "w", 10, now);
        expect(await store.succeed("late", "w", "sent", now + 10)).toBe(false);
      } finally {
        await pg?.close();
      }
    },
  );
}
test("revocation interrupts a started handler and preserves uncertainty", async () => {
  const store = createMemoryEffectStore();
  await store.enqueue(record("revoked"));
  let allowed = true;
  await createEffectWorker({
    store,
    workerId: "w",
    authorizeDispatch: async (...args) => ({
      ...(await testDispatch(...args)),
      check: async () => allowed,
    }),
    handlers: {
      send: {
        execute: async (_, ctx) => {
          allowed = false;
          await new Promise((resolve) =>
            ctx.signal.addEventListener("abort", resolve, { once: true }),
          );
          throw Error("sensitive detail");
        },
      },
    },
  }).runOnce();
  expect((await store.get("revoked"))?.status).toBe("unknown");
});
