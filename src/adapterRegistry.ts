export function checkRevision(next: number, expected: number | null) {
  if (
    !Number.isSafeInteger(next) ||
    next < 0 ||
    (expected !== null && (!Number.isSafeInteger(expected) || next <= expected))
  )
    throw new Error("Invalid adapter revision");
}
const stale = () => new EffectAdapterActivationError("Stale adapter revision");
import {
  currentAgentCertification,
  type AgentCertification,
  passesExecutionAdapterConformance,
} from "@absolutejs/agent-conformance";
import type { ExecutionSqlClient } from "./postgres";

export type EffectAdapterDestination = {
  kind:
    | "custom"
    | "https-origin"
    | "merchant"
    | "message-recipient"
    | "storage";
  value: string;
};

export type EffectAdapterSecretRotation =
  | {
      mode: "overlap";
      overlapMs: number;
      verification: "signed-event" | "successful-query";
    }
  | {
      mode: "replace";
      verification: "signed-event" | "successful-query";
    };

export type EffectAdapterQueryReconciliation = {
  credentialAlias: string;
  health: {
    staleAfterMs: number;
    strategy: "last-successful-query";
  };
  pollingIntervalMs: number;
  provider: string;
  requiresReference: boolean;
  rotation: EffectAdapterSecretRotation;
  supportedOutcomes: ReadonlyArray<string>;
};

export type EffectAdapterWebhookReconciliation = {
  callback: {
    body: "raw";
    mediaType: "application/json";
    method: "POST";
    pathTemplate: string;
    signatureHeaders: ReadonlyArray<string>;
  };
  events: ReadonlyArray<string>;
  health: {
    staleAfterMs?: number;
    strategy: "last-verified-event";
  };
  provider: string;
  secret: {
    alias: string;
    rotation: EffectAdapterSecretRotation;
  };
};

export type EffectAdapterReconciliation =
  | { mode: "manual" }
  | { mode: "unsupported" }
  | {
      mode: "query";
      query: EffectAdapterQueryReconciliation;
    }
  | {
      mode: "webhook";
      webhook: EffectAdapterWebhookReconciliation;
    }
  | {
      mode: "webhook-query";
      query: EffectAdapterQueryReconciliation;
      webhook: EffectAdapterWebhookReconciliation;
    };

export type EffectAdapterDescriptor = {
  adapterId: string;
  compensation: { supported: boolean };
  credentialBindings: ReadonlyArray<{
    alias: string;
    destination: string;
    mode: "http-header" | "provider-sdk" | "request-field";
  }>;
  destinations: ReadonlyArray<EffectAdapterDestination>;
  effects: ReadonlyArray<string>;
  idempotency: { scope: "effect" | "tenant-effect"; supported: boolean };
  reconciliation: EffectAdapterReconciliation;
  spendAuthority: {
    canSpend: boolean;
    currencies: ReadonlyArray<string>;
    requiresMandate: boolean;
  };
  title: string;
  version: string;
};

export type EffectAdapterConformanceCertificate = AgentCertification;
export type EffectAdapterCertification = {
  adapterId: string;
  adapterVersion: string;
  certificate: EffectAdapterConformanceCertificate;
  descriptorDigest: string;
  evidenceReference: string;
};

export type EffectAdapterRegistryRecord = {
  active: boolean;
  certification?: EffectAdapterCertification;
  descriptor: EffectAdapterDescriptor;
  descriptorDigest: string;
  registeredAt: number;
  updatedAt: number;
};

export type EffectAdapterRegistryStore = {
  get: (adapterId: string) => Promise<EffectAdapterRegistryRecord | undefined>;
  list: () => Promise<EffectAdapterRegistryRecord[]>;
  save: (
    record: EffectAdapterRegistryRecord,
    expected: number | null,
  ) => Promise<void>;
};

export type EffectAdapterRegistryPosture = EffectAdapterRegistryRecord & {
  eligible: boolean;
  reasons: string[];
};

export class EffectAdapterActivationError extends Error {}

const DEFAULT_CERTIFICATE_MAX_AGE_MS = 7 * 24 * 60 * 60 * 1_000;
const REQUIRED_PROFILE = "absolutejs-agent-first-2";
const SECRET_ALIAS_PATTERN = /^[A-Z][A-Z0-9_]{0,63}$/;
const stable = (value: unknown): string =>
  JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.entries(item).sort(([a], [b]) => a.localeCompare(b)),
        )
      : item,
  );

export const effectAdapterDescriptorDigest = async (
  descriptor: EffectAdapterDescriptor,
) =>
  `sha256:${Buffer.from(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(stable(descriptor)))).toString("hex")}`;

const duplicates = (values: ReadonlyArray<string>) =>
  new Set(values).size !== values.length;

const validStrings = (values: ReadonlyArray<string>) =>
  values.length > 0 &&
  !duplicates(values) &&
  values.every((value) => value.trim() === value && value.length > 0);

const validDuration = (value: number) =>
  Number.isSafeInteger(value) && value > 0;

const validateRotation = (rotation: EffectAdapterSecretRotation) => {
  if (rotation.mode === "overlap" && !validDuration(rotation.overlapMs))
    throw new Error("Effect adapter rotation overlap must be positive");
};

const validateReconciliation = (descriptor: EffectAdapterDescriptor) => {
  const { reconciliation } = descriptor;
  if (
    reconciliation.mode === "webhook" ||
    reconciliation.mode === "webhook-query"
  ) {
    const { webhook } = reconciliation;
    const { pathTemplate, signatureHeaders } = webhook.callback;
    if (
      !pathTemplate.startsWith("/") ||
      pathTemplate.includes("://") ||
      pathTemplate.includes("..") ||
      pathTemplate.includes("?") ||
      pathTemplate.includes("#") ||
      pathTemplate.split("{tenantId}").length !== 2
    )
      throw new Error(
        "Effect adapter webhook path must be a relative template with one {tenantId}",
      );
    if (
      !validStrings(signatureHeaders) ||
      signatureHeaders.some((header) => header !== header.toLowerCase())
    )
      throw new Error(
        "Effect adapter webhook signature headers must be unique lowercase names",
      );
    if (!validStrings(webhook.events))
      throw new Error(
        "Effect adapter webhook events must be non-empty and unique",
      );
    if (!webhook.provider.trim())
      throw new Error("Effect adapter webhook provider is required");
    if (!SECRET_ALIAS_PATTERN.test(webhook.secret.alias))
      throw new Error("Effect adapter webhook secret alias is invalid");
    if (
      webhook.health.staleAfterMs !== undefined &&
      !validDuration(webhook.health.staleAfterMs)
    )
      throw new Error(
        "Effect adapter webhook health duration must be positive",
      );
    validateRotation(webhook.secret.rotation);
  }
  if (
    reconciliation.mode === "query" ||
    reconciliation.mode === "webhook-query"
  ) {
    const { query } = reconciliation;
    if (!query.provider.trim() || !query.credentialAlias.trim())
      throw new Error(
        "Effect adapter query provider and credential alias are required",
      );
    if (
      !descriptor.credentialBindings.some(
        ({ alias }) => alias === query.credentialAlias,
      )
    )
      throw new Error(
        "Effect adapter query credential targets an undeclared binding",
      );
    if (!validStrings(query.supportedOutcomes))
      throw new Error(
        "Effect adapter query outcomes must be non-empty and unique",
      );
    if (!validDuration(query.health.staleAfterMs))
      throw new Error("Effect adapter query health duration must be positive");
    if (!validDuration(query.pollingIntervalMs))
      throw new Error("Effect adapter query polling interval must be positive");
    if (typeof query.requiresReference !== "boolean")
      throw new Error(
        "Effect adapter query reference requirement must be explicit",
      );
    validateRotation(query.rotation);
  }
  if (
    reconciliation.mode === "webhook-query" &&
    reconciliation.webhook.provider !== reconciliation.query.provider
  )
    throw new Error(
      "Effect adapter webhook and query providers must be identical",
    );
};

export const effectAdapterQueryReconciliation = (
  reconciliation: EffectAdapterReconciliation,
) =>
  reconciliation.mode === "query" || reconciliation.mode === "webhook-query"
    ? reconciliation.query
    : undefined;

export const effectAdapterWebhookReconciliation = (
  reconciliation: EffectAdapterReconciliation,
) =>
  reconciliation.mode === "webhook" || reconciliation.mode === "webhook-query"
    ? reconciliation.webhook
    : undefined;

export const effectAdapterWebhookCallbackPath = (
  reconciliation: Extract<
    EffectAdapterReconciliation,
    { webhook: EffectAdapterWebhookReconciliation }
  >,
  tenantId: string,
) =>
  reconciliation.webhook.callback.pathTemplate.replace(
    "{tenantId}",
    encodeURIComponent(tenantId),
  );

const validateDescriptor = (descriptor: EffectAdapterDescriptor) => {
  if (!descriptor.adapterId.trim() || !descriptor.version.trim())
    throw new Error("Effect adapter identity and version are required");
  if (descriptor.effects.length === 0 || duplicates(descriptor.effects))
    throw new Error("Effect adapter effects must be non-empty and unique");
  if (duplicates(descriptor.destinations.map(({ value }) => value)))
    throw new Error("Effect adapter destinations must be unique");
  const destinations = new Set(
    descriptor.destinations.map(({ value }) => value),
  );
  if (
    descriptor.credentialBindings.some(
      ({ destination }) => !destinations.has(destination),
    )
  )
    throw new Error("Credential binding targets an undeclared destination");
  if (
    descriptor.spendAuthority.canSpend &&
    (!descriptor.spendAuthority.requiresMandate ||
      descriptor.spendAuthority.currencies.length === 0)
  )
    throw new Error("Spending adapters require a mandate and currencies");
  if (
    !descriptor.spendAuthority.canSpend &&
    descriptor.spendAuthority.currencies.length > 0
  )
    throw new Error("Non-spending adapters cannot declare currencies");
  if (
    !descriptor.idempotency.supported &&
    descriptor.reconciliation.mode === "unsupported"
  )
    throw new Error(
      "Effect adapters require idempotency or reconciliation support",
    );
  validateReconciliation(descriptor);
};

export const createMemoryEffectAdapterRegistryStore =
  (): EffectAdapterRegistryStore => {
    const records = new Map<string, EffectAdapterRegistryRecord>();
    return {
      get: async (adapterId) => structuredClone(records.get(adapterId)),
      list: async () => structuredClone([...records.values()]),
      save: async (record, expected) => {
        checkRevision(record.updatedAt, expected);
        if (
          (records.get(record.descriptor.adapterId)?.updatedAt ?? null) !==
          expected
        )
          throw stale();
        records.set(record.descriptor.adapterId, structuredClone(record));
      },
    };
  };

const parseRecord = (row: {
  active: boolean;
  certification: EffectAdapterCertification | string | null;
  descriptor: EffectAdapterDescriptor | string;
  descriptor_digest: string;
  registered_at: number | string;
  updated_at: number | string;
}): EffectAdapterRegistryRecord => ({
  active: row.active,
  ...(row.certification
    ? {
        certification:
          typeof row.certification === "string"
            ? JSON.parse(row.certification)
            : row.certification,
      }
    : {}),
  descriptor:
    typeof row.descriptor === "string"
      ? JSON.parse(row.descriptor)
      : row.descriptor,
  descriptorDigest: row.descriptor_digest,
  registeredAt: Number(row.registered_at),
  updatedAt: Number(row.updated_at),
});

export const effectAdapterRegistryPostgresSchemaSql = (
  namespace = "execution",
) => {
  if (!/^[a-z_][a-z0-9_]*$/.test(namespace))
    throw new Error("Execution namespace must be a simple identifier");
  return `CREATE TABLE IF NOT EXISTS ${namespace}.adapter_registry (
  adapter_id text PRIMARY KEY,
  version text NOT NULL,
  descriptor_digest text NOT NULL,
  descriptor jsonb NOT NULL,
  certification jsonb,
  active boolean NOT NULL DEFAULT false,
  registered_at bigint NOT NULL,
  updated_at bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS adapter_registry_active_idx ON ${namespace}.adapter_registry (active, adapter_id);`;
};

export const createPostgresEffectAdapterRegistryStore = (options: {
  client: ExecutionSqlClient;
  namespace?: string;
}): EffectAdapterRegistryStore => {
  const namespace = options.namespace ?? "execution";
  if (!/^[a-z_][a-z0-9_]*$/.test(namespace))
    throw new Error("Execution namespace must be a simple identifier");
  const columns =
    "active, certification, descriptor, descriptor_digest, registered_at, updated_at";
  return {
    get: async (adapterId) => {
      const result = await options.client.query(
        `SELECT ${columns} FROM ${namespace}.adapter_registry WHERE adapter_id = $1`,
        [adapterId],
      );
      const row = result.rows[0];
      return row
        ? parseRecord(row as Parameters<typeof parseRecord>[0])
        : undefined;
    },
    list: async () => {
      const result = await options.client.query(
        `SELECT ${columns} FROM ${namespace}.adapter_registry ORDER BY adapter_id`,
      );
      return result.rows.map((row) =>
        parseRecord(row as Parameters<typeof parseRecord>[0]),
      );
    },
    save: async (record, expected) => {
      checkRevision(record.updatedAt, expected);
      const saved = await options.client.query(
        `INSERT INTO ${namespace}.adapter_registry
          (adapter_id, version, descriptor_digest, descriptor, certification, active, registered_at, updated_at)
         SELECT $1, $2, $3, $4::text::jsonb, $5::text::jsonb, $6, $7, $8 WHERE $9::bigint IS NULL OR EXISTS (SELECT 1 FROM ${namespace}.adapter_registry WHERE adapter_id=$1 AND updated_at=$9)
         ON CONFLICT (adapter_id) DO UPDATE SET
          version = excluded.version,
          descriptor_digest = excluded.descriptor_digest,
          descriptor = excluded.descriptor,
          certification = excluded.certification,
          active = excluded.active,
          registered_at = excluded.registered_at,
          updated_at = excluded.updated_at WHERE ${namespace}.adapter_registry.updated_at=$9 RETURNING adapter_id`,
        [
          record.descriptor.adapterId,
          record.descriptor.version,
          record.descriptorDigest,
          JSON.stringify(record.descriptor),
          record.certification ? JSON.stringify(record.certification) : null,
          record.active,
          record.registeredAt,
          record.updatedAt,
          expected,
        ],
      );
      if (saved.rows.length !== 1) throw stale();
    },
  };
};

export const createEffectAdapterRegistry = (options: {
  certificateMaxAgeMs?: number;
  now?: () => number;
  store: EffectAdapterRegistryStore;
  verifyEvidence: (
    certification: EffectAdapterCertification,
  ) => boolean | Promise<boolean>;
}) => {
  const now = options.now ?? Date.now;
  const maximumAge =
    options.certificateMaxAgeMs ?? DEFAULT_CERTIFICATE_MAX_AGE_MS;
  if (!Number.isSafeInteger(maximumAge) || maximumAge <= 0)
    throw new Error("Certificate maximum age must be positive");

  const posture = async (
    record: EffectAdapterRegistryRecord,
  ): Promise<EffectAdapterRegistryPosture> => {
    const reasons: string[] = [];
    const certification = record.certification;
    if (!certification) reasons.push("certification_missing");
    if (certification) {
      try {
        if (
          (await effectAdapterDescriptorDigest(record.descriptor)) !==
            record.descriptorDigest ||
          certification.certificate.subject.descriptorDigest !==
            record.descriptorDigest ||
          certification.certificate.evidenceReference !==
            certification.evidenceReference
        )
          reasons.push("certification_binding_invalid");

        const issuedAt = Date.parse(certification.certificate.issuedAt);
        if (
          certification.adapterId !== record.descriptor.adapterId ||
          certification.adapterVersion !== record.descriptor.version ||
          certification.descriptorDigest !== record.descriptorDigest ||
          certification.certificate.subject.name !==
            record.descriptor.adapterId ||
          certification.certificate.subject.version !==
            record.descriptor.version
        )
          reasons.push("certification_identity_mismatch");
        if (
          certification.certificate.profile !== REQUIRED_PROFILE ||
          certification.certificate.passed !== true
        )
          reasons.push("certification_failed");
        if (
          !Number.isFinite(issuedAt) ||
          issuedAt > now() ||
          now() - issuedAt > maximumAge
        )
          reasons.push("certification_stale");
        if (
          !passesExecutionAdapterConformance(certification.certificate.reports)
        )
          reasons.push("required_suite_missing_or_failed");
        if (
          !reasons.length &&
          (await options.verifyEvidence(structuredClone(certification))) !==
            true
        )
          reasons.push("evidence_unverified");
        if (!certification.evidenceReference.trim())
          reasons.push("evidence_reference_missing");
        if (
          !reasons.length &&
          !(await currentAgentCertification(
            certification.certificate,
            now(),
            maximumAge,
          ))
        )
          reasons.push("certification_digest_invalid_or_expired");
      } catch {
        reasons.push("evidence_unverified");
      }
    }
    return { ...record, eligible: reasons.length === 0, reasons };
  };

  const requireEligible = async (adapterId: string) => {
    const record = await options.store.get(adapterId);
    if (!record)
      throw new EffectAdapterActivationError("Effect adapter not found");
    const evaluated = await posture(record);
    if (!evaluated.eligible)
      throw new EffectAdapterActivationError(
        `Effect adapter is not certifiable: ${evaluated.reasons.join(", ")}`,
      );
    if ((await options.store.get(adapterId))?.updatedAt !== record.updatedAt)
      throw stale();
    if (
      !(await currentAgentCertification(
        record.certification!.certificate,
        now(),
        maximumAge,
      ))
    )
      throw stale();
    return evaluated;
  };

  return {
    activate: async (adapterId: string) => {
      const {
        eligible: _eligible,
        reasons: _reasons,
        ...record
      } = await requireEligible(adapterId);
      await options.store.save(
        {
          ...record,
          active: true,
          updatedAt: Math.max(now(), record.updatedAt + 1),
        },
        record.updatedAt,
      );
    },
    authorize: async (adapterId: string, effect: string) => {
      const record = await requireEligible(adapterId);
      if (!record.active)
        throw new EffectAdapterActivationError("Effect adapter is inactive");
      if (!record.descriptor.effects.includes(effect))
        throw new EffectAdapterActivationError(
          "Effect is outside adapter scope",
        );
      return record.descriptor;
    },
    certify: async (certification: EffectAdapterCertification) => {
      certification = structuredClone(certification);
      const record = await options.store.get(certification.adapterId);
      if (!record)
        throw new EffectAdapterActivationError("Effect adapter not found");
      const candidate = {
        ...record,
        certification,
        updatedAt: Math.max(now(), record.updatedAt + 1),
      };
      const evaluated = await posture(candidate);
      if (!evaluated.eligible)
        throw new EffectAdapterActivationError(
          `Effect adapter certification rejected: ${evaluated.reasons.join(", ")}`,
        );
      await options.store.save(candidate, record.updatedAt);
    },
    deactivate: async (adapterId: string) => {
      const record = await options.store.get(adapterId);
      if (!record)
        throw new EffectAdapterActivationError("Effect adapter not found");
      await options.store.save(
        {
          ...record,
          active: false,
          updatedAt: Math.max(now(), record.updatedAt + 1),
        },
        record.updatedAt,
      );
    },
    inventory: async () =>
      Promise.all((await options.store.list()).map(posture)),
    register: async (descriptor: EffectAdapterDescriptor) => {
      descriptor = structuredClone(descriptor);
      validateDescriptor(descriptor);
      const descriptorDigest = await effectAdapterDescriptorDigest(descriptor);
      const existing = await options.store.get(descriptor.adapterId);
      // Every host registers its adapters when it starts. Writing an unchanged
      // one would move its revision under work that is being authorized.
      if (existing?.descriptorDigest === descriptorDigest)
        return descriptorDigest;
      const timestamp = Math.max(now(), (existing?.updatedAt ?? -1) + 1);
      try {
        await options.store.save(
          {
            active: false,
            descriptor,
            descriptorDigest,
            registeredAt: existing?.registeredAt ?? timestamp,
            updatedAt: timestamp,
          },
          existing?.updatedAt ?? null,
        );
      } catch (error) {
        // Another host starting at the same time may have registered it first.
        const current = await options.store.get(descriptor.adapterId);
        if (current?.descriptorDigest !== descriptorDigest) throw error;
      }
      return descriptorDigest;
    },
  };
};
