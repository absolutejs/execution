import { expect, test } from "bun:test";
import { PGlite } from "@electric-sql/pglite";
import { drizzle } from "drizzle-orm/pglite";
import {
  createDrizzleEffectStore,
  createPostgresEffectStore,
  executionPostgresSchemaSql,
  executionTenantInventoryPostgresSchemaSql,
  type EffectRecord,
} from "../src";
for (const adapter of ["postgres", "drizzle"] as const) {
  test(`${adapter}: checkpoint transition and new outbox event commit atomically`, async () => {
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
      const effect: EffectRecord = {
        actionId: "qa",
        attempts: 0,
        availableAt: 0,
        createdAt: 0,
        effectId: "qa",
        handler: "test",
        idempotencyKey: "qa",
        input: {},
        inputDigest: "sha",
        status: "pending",
        tenantId: "qa",
        updatedAt: 0,
      };
      await store.enqueue(effect);
      const event = await store.claimOutbox("dispatch", 100, 1);
      await store.publishOutbox(event!.eventId, "dispatch");
      await store.claimEffect("qa", "owner", 100, 1);
      expect(await store.defer("qa", "foreign", 2)).toBe(false);
      await client.exec(
        "CREATE FUNCTION reject_continuation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'outbox unavailable'; END $$; CREATE TRIGGER reject_continuation BEFORE INSERT ON execution.effect_outbox FOR EACH ROW EXECUTE FUNCTION reject_continuation();",
      );
      await expect(store.defer("qa", "owner", 2)).rejects.toThrow();
      expect(await store.get("qa")).toMatchObject({
        status: "leased",
        leaseOwner: "owner",
      });
      expect(await store.claimOutbox("dispatch", 100, 2)).toBeUndefined();
      await client.exec(
        "DROP TRIGGER reject_continuation ON execution.effect_outbox; DROP FUNCTION reject_continuation();",
      );
      expect(await store.defer("qa", "owner", 2)).toBe(true);
      expect(await store.defer("qa", "owner", 2)).toBe(false);
      const deferred = await store.get("qa");
      expect(deferred).toMatchObject({
        status: "pending",
        availableAt: 2,
        attempts: 1,
      });
      expect(deferred?.leaseOwner).toBeUndefined();
      expect(await store.claimOutbox("dispatch", 100, 2)).toMatchObject({
        effectId: "qa",
        eventId: "effect:qa:checkpoint:1",
      });
      await store.claimEffect("qa", "next", 10, 3);
      expect(await store.defer("qa", "next", 13)).toBe(false);
      expect(await store.defer("qa", "next", 4)).toBe(true);
      expect(
        (
          await client.query<{ count: number }>(
            "select count(*)::int as count from execution.effect_outbox",
          )
        ).rows[0]?.count,
      ).toBe(2);
    } finally {
      await client.close();
    }
  });
}
