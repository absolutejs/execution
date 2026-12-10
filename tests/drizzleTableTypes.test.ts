import { expect, test } from "bun:test";
import { is } from "drizzle-orm";
import { PgTable } from "drizzle-orm/pg-core";
import { executionDrizzleSchema } from "../src";

// Typecheck-level proof: every exported table must stay assignable to the
// installed drizzle-orm's PgTable (rc.6 added `isAlias` to the table config).
const schema = executionDrizzleSchema();
const tables: Record<keyof typeof schema, PgTable> = schema;

test("every execution table is a drizzle PgTable", () => {
  for (const [name, table] of Object.entries(tables)) {
    expect({ name, pgTable: is(table, PgTable) }).toEqual({
      name,
      pgTable: true,
    });
  }
});
