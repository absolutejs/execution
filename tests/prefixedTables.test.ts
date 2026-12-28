import { expect, test } from "bun:test";
import type { SQL } from "bun";
import { getTableConfig, type PgTable } from "drizzle-orm/pg-core";
import { drizzle } from "drizzle-orm/bun-sql";
import {
  createDrizzleEffectStore,
  createPostgresEffectAdapterInstallationStore,
  createPostgresEffectAdapterRegistryStore,
  createPostgresEffectStore,
  executionDrizzleSchema,
  executionPostgresMigrations,
  type EffectRecord,
} from "../src";
import { queryClientOf, withTenantDatabase } from "./tenantDatabase";

const databaseUrl = process.env.DATABASE_URL;
const namespace = { prefix: "app_execution" };

/** Every table and column the Drizzle schema names, as the SQL made them. */
const expectTablesMatch = async (sql: SQL, tables: PgTable[], own: string) => {
  for (const table of tables) {
    const { columns, name, schema } = getTableConfig(table);
    expect(schema).toBeUndefined();
    const made =
      await sql`select column_name from information_schema.columns where table_schema = ${own} and table_name = ${name}`;
    const names = made.map((row: { column_name: string }) => row.column_name);
    for (const column of columns) expect(names).toContain(column.name);
  }
};

const effect = (id: string): EffectRecord => ({
  actionId: `action-${id}`,
  attempts: 0,
  availableAt: 0,
  createdAt: 0,
  effectId: id,
  handler: "simulation.complete",
  idempotencyKey: `key-${id}`,
  input: { native: true },
  inputDigest: `digest-${id}`,
  status: "pending",
  tenantId: "tenant",
  updatedAt: 0,
});

test.skipIf(!databaseUrl)(
  "an app that may not create schemas keeps its effects under a prefix",
  () =>
    withTenantDatabase(databaseUrl!, async (sql, own) => {
      const migrations = executionPostgresMigrations(namespace);
      expect(JSON.stringify(migrations)).not.toContain("CREATE SCHEMA");
      for (const { sql: text } of [...migrations, ...migrations])
        await sql.unsafe(text);
      await expectTablesMatch(
        sql,
        Object.values(executionDrizzleSchema(namespace)),
        own,
      );
      // One installation per tenant and adapter was dropped by name.
      const kept =
        await sql`select conname from pg_constraint where conrelid = 'app_execution_adapter_installations'::regclass and contype = 'u'`;
      expect([...kept]).toEqual([]);
      const client = queryClientOf(sql);
      const stores = [
        createPostgresEffectStore({ client, namespace }),
        createDrizzleEffectStore(drizzle({ client: sql }), { namespace }),
      ];
      for (const [index, store] of stores.entries()) {
        const record = effect(`effect-${index}`);
        expect(await store.enqueue(record)).toBe(true);
        expect(await store.enqueue(record)).toBe(false);
        expect(
          await store.claimEffect(record.effectId, "worker", 100, 1),
        ).toMatchObject({ attempts: 1, status: "leased" });
      }
      expect(
        await createPostgresEffectAdapterRegistryStore({
          client,
          namespace,
        }).list(),
      ).toEqual([]);
      expect(
        await createPostgresEffectAdapterInstallationStore({
          client,
          namespace,
        }).list({ tenantId: "tenant" }),
      ).toEqual([]);
    }),
);
