import { ConfirmedNoEffectError } from "../src";
import { testDispatch } from "./testDispatch";
import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/pglite";
import {
  createDrizzleEffectStore,
  createExecutionQueueHandler,
  createPostgresEffectStore,
  executionPostgresSchemaSql,
  executionTenantInventoryPostgresSchemaSql,
  type EffectRecord,
} from "../src";
for (const adapter of ["postgres", "drizzle"] as const) {
  test(`${adapter}: terminal rejection persists once with original attempt evidence`, async () => {
    const client = new PGlite();
    try {
      await client.exec(
        executionPostgresSchemaSql() +
          executionTenantInventoryPostgresSchemaSql(),
      );
      const store =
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
          : createDrizzleEffectStore(drizzle({ client }));
      const record: EffectRecord = {
        actionId: "a",
        attempts: 0,
        availableAt: 0,
        createdAt: 0,
        effectId: "e",
        handler: "send",
        idempotencyKey: "e",
        input: {},
        inputDigest: "d",
        status: "pending",
        tenantId: "t",
        updatedAt: 0,
      };
      await store.enqueue(record);
      let calls = 0;
      const handler = createExecutionQueueHandler({
        authorizeDispatch: testDispatch,
        store,
        now: () => 1,
        workerId: "w",
        isRetryableError: () => false,
        handlers: {
          send: {
            execute: async () => {
              calls++;
              throw new ConfirmedNoEffectError("verified");
            },
          },
        },
      });
      const context = {
        attempts: 0,
        id: "j",
        kind: "absolutejs.execution.effect" as const,
        maxAttempts: 5,
        signal: new AbortController().signal,
      };
      await handler({ effectId: "e" }, context);
      await handler({ effectId: "e" }, context);
      expect(calls).toBe(1);
      expect(await store.get("e")).toMatchObject({
        status: "dead_letter",
        attempts: 1,
        error: "Confirmed not applied",
      });
      const attempts = await client.query(
        "select outcome, error from execution.effect_attempts",
      );
      expect(attempts.rows).toEqual([
        { outcome: "failed", error: "Confirmed not applied" },
      ]);
    } finally {
      await client.close();
    }
  });
}
