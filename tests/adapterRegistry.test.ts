import { completeAdapterReports } from "./adapterReports";
import { describe, expect, test } from "bun:test";
import {
  agentCertificationDigest,
  createAgentCertification,
} from "@absolutejs/agent-conformance";
import {
  createEffectAdapterRegistry,
  createMemoryEffectAdapterRegistryStore,
  effectAdapterDescriptorDigest,
  EffectAdapterActivationError,
  type EffectAdapterDescriptor,
} from "../src";

const descriptor = (version = "1.0.0"): EffectAdapterDescriptor => ({
  adapterId: "simulation",
  compensation: { supported: false },
  credentialBindings: [],
  destinations: [],
  effects: ["simulation.complete"],
  idempotency: { scope: "tenant-effect", supported: true },
  reconciliation: { mode: "manual" },
  spendAuthority: { canSpend: false, currencies: [], requiresMandate: false },
  title: "Simulation",
  version,
});

const certificate = async (
  value: EffectAdapterDescriptor,
  issuedAt = "2026-07-20T00:00:00.000Z",
) => ({
  adapterId: value.adapterId,
  adapterVersion: value.version,
  certificate: await createAgentCertification({
    issuedAt,
    issuer: "test",
    expiresAt: "2099-01-01T00:00:00.000Z",
    evidenceReference: "drill:record-hash",
    reports: completeAdapterReports(Date.parse(issuedAt)),
    subject: {
      descriptorDigest: await effectAdapterDescriptorDigest(value),
      name: value.adapterId,
      version: value.version,
    },
  }),
  descriptorDigest: await effectAdapterDescriptorDigest(value),
  evidenceReference: "drill:record-hash",
});

describe("effect adapter certification registry", () => {
  test("rechecks retained active adapters and accepts replacement evidence", async () => {
    const value = descriptor();
    const store = createMemoryEffectAdapterRegistryStore();
    const registry = createEffectAdapterRegistry({
      now: () => Date.parse("2026-07-20T01:00:00.000Z"),
      store,
      verifyEvidence: async () => true,
    });
    await registry.register(value);
    const full = await certificate(value);
    const reports = full.certificate.reports.map((row) => ({
      ...row,
      results: row.results.slice(0, 1),
      passed: 1,
    }));
    const payload = { ...full.certificate, reports };
    const legacy = {
      ...full,
      certificate: {
        ...payload,
        digest: await agentCertificationDigest(payload),
      },
    };
    const reason = "required_suite_missing_or_failed";
    await expect(registry.certify(legacy)).rejects.toThrow(reason);
    await store.save(
      {
        ...(await store.get(value.adapterId))!,
        active: true,
        certification: legacy,
        updatedAt: (await store.get(value.adapterId))!.updatedAt + 1,
      },
      (await store.get(value.adapterId))!.updatedAt,
    );
    expect((await registry.inventory())[0]).toMatchObject({
      active: true,
      eligible: false,
      reasons: [reason],
    });
    await expect(
      registry.authorize(value.adapterId, "simulation.complete"),
    ).rejects.toThrow(reason);
    await expect(registry.activate(value.adapterId)).rejects.toThrow(reason);
    await registry.certify(full);
    await registry.activate(value.adapterId);
    expect(
      (await registry.authorize(value.adapterId, "simulation.complete"))
        .adapterId,
    ).toBe(value.adapterId);
  });
  test("blocks activation until exact fresh evidence passes", async () => {
    const value = descriptor();
    let evidenceValid = true;
    const registry = createEffectAdapterRegistry({
      now: () => Date.parse("2026-07-20T01:00:00.000Z"),
      store: createMemoryEffectAdapterRegistryStore(),
      verifyEvidence: async () => evidenceValid,
    });
    await registry.register(value);
    await expect(registry.activate(value.adapterId)).rejects.toBeInstanceOf(
      EffectAdapterActivationError,
    );
    await registry.certify(await certificate(value));
    await registry.activate(value.adapterId);
    expect(
      (await registry.authorize(value.adapterId, "simulation.complete"))
        .adapterId,
    ).toBe(value.adapterId);
    evidenceValid = false;
    await expect(
      registry.authorize(value.adapterId, "simulation.complete"),
    ).rejects.toThrow("evidence_unverified");
  });

  test("descriptor drift revokes activation and certification", async () => {
    const store = createMemoryEffectAdapterRegistryStore();
    const registry = createEffectAdapterRegistry({
      now: () => Date.parse("2026-07-20T01:00:00.000Z"),
      store,
      verifyEvidence: async () => true,
    });
    const first = descriptor();
    await registry.register(first);
    await registry.certify(await certificate(first));
    await registry.activate(first.adapterId);
    await registry.register(descriptor("1.1.0"));
    const [posture] = await registry.inventory();
    expect(posture?.active).toBe(false);
    expect(posture?.certification).toBeUndefined();
    expect(posture?.reasons).toEqual(["certification_missing"]);
  });

  test("rejects undeclared credential destinations and unmandated spend", async () => {
    const registry = createEffectAdapterRegistry({
      store: createMemoryEffectAdapterRegistryStore(),
      verifyEvidence: async () => true,
    });
    await expect(
      registry.register({
        ...descriptor(),
        credentialBindings: [
          {
            alias: "TOKEN",
            destination: "https://api.example",
            mode: "http-header",
          },
        ],
      }),
    ).rejects.toThrow("undeclared destination");
    await expect(
      registry.register({
        ...descriptor(),
        spendAuthority: {
          canSpend: true,
          currencies: ["USD"],
          requiresMandate: false,
        },
      }),
    ).rejects.toThrow("require a mandate");
    await expect(
      registry.register({
        ...descriptor(),
        idempotency: { scope: "tenant-effect", supported: false },
        reconciliation: { mode: "unsupported" },
      }),
    ).rejects.toThrow("idempotency or reconciliation");
  });

  test("rejects incomplete or unsafe reconciliation setup", async () => {
    const registry = createEffectAdapterRegistry({
      store: createMemoryEffectAdapterRegistryStore(),
      verifyEvidence: async () => true,
    });
    await expect(
      registry.register({
        ...descriptor(),
        reconciliation: {
          mode: "webhook",
          webhook: {
            callback: {
              body: "raw",
              mediaType: "application/json",
              method: "POST",
              pathTemplate: "https://attacker.test/{tenantId}",
              signatureHeaders: ["provider-signature"],
            },
            events: ["effect.completed"],
            health: { strategy: "last-verified-event" },
            provider: "provider",
            secret: {
              alias: "PROVIDER_WEBHOOK_SECRET",
              rotation: { mode: "replace", verification: "signed-event" },
            },
          },
        },
      }),
    ).rejects.toThrow("relative template");
    await expect(
      registry.register({
        ...descriptor(),
        reconciliation: {
          mode: "webhook",
          webhook: {
            callback: {
              body: "raw",
              mediaType: "application/json",
              method: "POST",
              pathTemplate: "/effects/{tenantId}/provider",
              signatureHeaders: ["provider-signature"],
            },
            events: ["effect.completed"],
            health: { strategy: "last-verified-event" },
            provider: "provider",
            secret: {
              alias: "invalid-secret-alias",
              rotation: { mode: "replace", verification: "signed-event" },
            },
          },
        },
      }),
    ).rejects.toThrow("secret alias is invalid");
  });
});
import {
  createPostgresEffectAdapterRegistryStore,
  type EffectAdapterRegistryStore,
} from "../src";
import { SQL } from "bun";
async function race(store: EffectAdapterRegistryStore) {
  const value = descriptor(),
    start = Promise.withResolvers<void>(),
    resume = Promise.withResolvers<void>();
  let hold = false;
  const r = createEffectAdapterRegistry({
    store,
    now: () => Date.parse("2026-07-20T01:00:00.000Z"),
    verifyEvidence: async () => {
      if (hold) {
        start.resolve();
        await resume.promise;
      }
      return true;
    },
  });
  await r.register(value);
  const old = await certificate(value);
  await r.certify(old);
  hold = true;
  const paused = r.activate(value.adapterId);
  await start.promise;
  const changed = { ...value, title: "different" };
  const digest = await r.register(changed);
  resume.resolve();
  await expect(paused).rejects.toThrow("Stale");
  await expect(r.certify({ ...old, descriptorDigest: digest })).rejects.toThrow(
    "binding",
  );
  expect(await store.get(value.adapterId)).toMatchObject({
    active: false,
    descriptor: changed,
  });
}
test("delayed activation cannot replace a newer descriptor", () =>
  race(createMemoryEffectAdapterRegistryStore()));
const url = process.env.EXECUTION_TEST_DATABASE_URL;
test.skipIf(!url)(
  "postgres revision survives same millisecond updates",
  async () => {
    const db = new SQL(url!);
    try {
      await race(
        createPostgresEffectAdapterRegistryStore({
          client: {
            async query<Row>(s: string, args: readonly unknown[] = []) {
              return { rows: (await db.unsafe(s, [...args])) as Row[] };
            },
          },
        }),
      );
    } finally {
      await db.close();
    }
  },
);
test("verification cannot run past expiry", async () => {
  const value = descriptor(),
    c = await certificate(value);
  let now = Date.parse(c.certificate.issuedAt);
  const r = createEffectAdapterRegistry({
    store: createMemoryEffectAdapterRegistryStore(),
    now: () => now,
    verifyEvidence: async () => {
      now += 100;
      return true;
    },
    certificateMaxAgeMs: 100,
  });
  await r.register(value);
  await expect(r.certify(c)).rejects.toThrow();
});

describe("registering adapters at start", () => {
  test("registering an unchanged adapter leaves its record alone", async () => {
    const value = descriptor();
    const store = createMemoryEffectAdapterRegistryStore();
    const registry = createEffectAdapterRegistry({
      now: () => Date.parse("2026-07-20T01:00:00.000Z"),
      store,
      verifyEvidence: async () => true,
    });
    await registry.register(value);
    await registry.certify(await certificate(value));
    await registry.activate(value.adapterId);
    const before = await store.get(value.adapterId);
    await registry.register(value);
    expect(await store.get(value.adapterId)).toEqual(before!);
  });

  test("hosts starting together all register the same adapter", async () => {
    const store = createMemoryEffectAdapterRegistryStore();
    const start = (version?: string) =>
      createEffectAdapterRegistry({
        store,
        verifyEvidence: async () => true,
      }).register(descriptor(version));
    const digests = await Promise.all([start(), start(), start()]);
    expect(new Set(digests).size).toBe(1);
    await Promise.all([start("1.1.0"), start("1.1.0")]);
    expect((await store.get("simulation"))?.descriptor.version).toBe("1.1.0");

    // A host that read the record before another one changed it.
    const outdated = await store.get("simulation");
    await start("1.2.0");
    const late = (version: string) => {
      let reads = 0;
      return createEffectAdapterRegistry({
        store: {
          ...store,
          get: async (id) => (reads++ ? store.get(id) : outdated),
        },
        verifyEvidence: async () => true,
      }).register(descriptor(version));
    };
    await late("1.2.0");
    await expect(late("1.3.0")).rejects.toThrow("Stale adapter revision");
    expect((await store.get("simulation"))?.descriptor.version).toBe("1.2.0");
  });
});
