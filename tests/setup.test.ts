import { describe, expect, test } from "bun:test";
import {
  effectAdapterQueryReconciliation,
  effectAdapterWebhookCallbackPath,
  effectAdapterWebhookReconciliation,
} from "../src";
import * as setup from "../src/setup";

describe("setup entry", () => {
  test("builds for the browser with nothing imported", async () => {
    const built = await Bun.build({
      entrypoints: [`${import.meta.dir}/../src/setup.ts`],
      target: "browser",
    });
    expect(built.success).toBe(true);
    const code = await built.outputs[0]!.text();
    expect(new Bun.Transpiler().scanImports(code)).toEqual([]);
  });

  test("offers the same helpers as the main entry", () => {
    expect(setup).toMatchObject({
      effectAdapterQueryReconciliation,
      effectAdapterWebhookCallbackPath,
      effectAdapterWebhookReconciliation,
    });
  });
});
