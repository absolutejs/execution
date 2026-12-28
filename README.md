# @absolutejs/execution

Crash-safe external effects for AI agents. Execution separates an agent's
durable intent from the fallible provider call that fulfills it.

The production path is PostgreSQL-first and reuses AbsoluteJS Queue:

1. `store.enqueue(effect)` atomically inserts the effect and an outbox event.
2. `createExecutionOutboxDispatcher()` idempotently moves that event into an
   `@absolutejs/queue` store (use `@absolutejs/queue-postgres` in production).
3. Queue owns scheduling, worker leases, retries, backoff, and dead letters.
4. `createExecutionQueueHandler()` owns provider idempotency, attempt history,
   results, unknown-outcome quarantine, and reconciliation.

Redis is not required. A process crash before outbox publish leaves the event
claimable; a crash after queue enqueue is harmless because the event id is also
the queue idempotency key.

```ts
import {
  createExecutionOutboxDispatcher,
  createExecutionQueueHandler,
  createPostgresEffectStore,
  executionJobs,
  executionPostgresSchemaSql,
  executionTenantInventoryPostgresSchemaSql,
} from "@absolutejs/execution";
import { createJobRegistry, createQueueWorker } from "@absolutejs/queue";

await sql.unsafe(executionPostgresSchemaSql());
await sql.unsafe(executionTenantInventoryPostgresSchemaSql());
const effects = createPostgresEffectStore({ client });
const dispatch = createExecutionOutboxDispatcher({
  store: effects,
  queue: queueStore,
});
const registry = createJobRegistry(executionJobs).on(
  "absolutejs.execution.effect",
  createExecutionQueueHandler({
    store: effects,
    handlers: {
      "email.send": {
        execute: (input, { idempotencyKey, signal }) =>
          email.send(input, { idempotencyKey, signal }),
      },
    },
  }),
);
const worker = createQueueWorker({ registry, store: queueStore });
```

`ExecutionSqlClient` accepts serialized JSON values as ordinary query
parameters. Execution explicitly parses those values through PostgreSQL
`text` before converting them to `jsonb`, so adapters for Bun SQL,
postgres.js, and Neon must pass the provided values through unchanged rather
than JSON-encoding them again.

If a provider times out after accepting a request, throw
`UnknownEffectOutcomeError`. Execution will not retry blindly: it quarantines
the effect as `unknown` until an authorized operator, provider query, or
provider webhook resolves it through `createEffectRecoveryOperations()`.
Recovery verifies evidence before one atomic status transition, retains an
append-only actor/source/evidence record, tenant-fences every case, and permits
retry only when evidence confirms the provider did not apply the effect. That
transition atomically creates a reconciliation-scoped outbox event so Queue can
actually schedule the safe retry after the original event was consumed. Apply
`effectRecoveryPostgresSchemaSql()` before using the PostgreSQL recovery API.
Successful effects can be reversed explicitly with
`compensateEffect()` when the handler provides `compensate`.

Verified provider webhooks and query results can enter recovery through
`createEffectEvidenceIngestion()`. The ingestion boundary retains only
normalized, tenant-bound evidence, authorizes that binding before persistence,
deduplicates provider delivery IDs, rejects
attempts to rebind an existing delivery to another effect, and resumes
reconciliation when a provider retries after a host crash. Production hosts
should apply `effectEvidencePostgresSchemaSql()` and use
`createPostgresEffectEvidenceStore()`. Raw webhook payloads and provider
credentials do not belong in the evidence store.

Agent Runtime hosts should use `createAgentRuntimeEffectExecutor()` rather than
returning an enqueue result as if it were a completed effect. The bridge stores
one tenant/run-fenced effect and asks Runtime to wait until the queue handler
records a terminal result. Its `authorize` callback must return the exact
Agency action ID and input digest retained for execution-time lease issuance.

## Certified adapters and tenant installations

`createEffectAdapterRegistry()` is the global fail-closed boundary. Adapter
descriptors declare effects, destinations, credential slots, idempotency,
reconciliation, compensation, and spend authority. Activation requires a fresh
certificate for the exact descriptor digest and host-verified evidence.
Webhook reconciliation descriptors must also declare their relative
`{tenantId}` callback template, raw-body signature headers, project secret
alias, provider event set, health signal, and replacement or overlap rotation
behavior. Query reconciliation descriptors bind their provider query to a
declared credential slot and declare outcomes, polling cadence, health
freshness, and rotation verification. Registration rejects incomplete or unsafe setup, and
`effectAdapterWebhookCallbackPath()` renders a tenant-safe callback without
provider-specific host branching.

`createEffectAdapterReconciliationRuntime()` scans quarantined effects and
claims a durable per-effect lease before any provider query. It authorizes the
tenant installation before resolving the exact credential alias, gives query
drivers only effect identity metadata rather than the original payload, and
passes normalized evidence back through `createEffectEvidenceIngestion()`.
Use `createPostgresEffectReconciliationLeaseStore()` and
`createPostgresEffectAdapterHealthStore()` after applying
`effectAdapterReconciliationPostgresSchemaSql()`. Health is a bounded upserted
signal containing safe codes and counters; raw provider errors and credentials
are never retained.
Operator-triggered owner flows must call `runOnce({ tenantId })`; the tenant
filter is passed into the durable effect inventory before any lease,
installation authorization, credential resolution, or provider query occurs.

Adapters that use a signed webhook as the primary path and a provider query as
a fallback declare `mode: "webhook-query"`. Query contracts explicitly state
whether a provider reference is required. An execution driver may extract only
the bounded `{ provider, resourceId }` reference from a successful provider
result; Execution adds the certified adapter ID and never exposes the arbitrary
result or original payload to a query driver. If local completion loses its
lease, `quarantineUnknown()` compares the exact attempt number before retaining
that reference. A stale worker therefore cannot overwrite a newer attempt or a
terminal effect. Fallbacks that require a reference are skipped before
credential resolution when an ambiguous provider call never returned one.

`createManagedEffectReconciliationScheduler()` adds a durable, explicitly
default-off control-plane schedule around that runtime. Its store retains the
interval, next run, replica lease, bounded counters, and a safe error code. A
policy survives restarts, and `initialize()` never overwrites an operator's
existing choice. Use `createPostgresEffectReconciliationSchedulerStore()`
after applying `effectReconciliationSchedulerPostgresSchemaSql()`. The local
polling loop may run on every replica because only the durable due claim can
start a reconciliation pass.

`createEffectAdapterInstallationRegistry()` narrows that certified authority for
one tenant. Every installation pins the adapter version and digest, starts
disabled, selects an effect and destination subset, maps required adapter
credential slots to host-owned secret aliases without storing values, and can
bind a per-effect spend ceiling to a mandate. Enabling and every authorization
recheck the global adapter, descriptor pin, credential aliases, mandate,
destination, effect, tenant, and spend ceiling. Descriptor drift or revoked
evidence therefore stops every dependent installation without a rollout.

Production hosts should apply
`effectAdapterRegistryPostgresSchemaSql()` and
`effectAdapterInstallationsPostgresSchemaSql()`, then use the corresponding
PostgreSQL stores. The host callbacks remain responsible for resolving secret
aliases and validating mandates; raw credentials never enter either registry.

`createEffectAdapterExecutionHandler()` is the final provider boundary. It
accepts an installation envelope, reauthorizes the exact tenant, effect,
destination, and spend, first recomputes the canonical authorized input digest,
verifies that the runtime driver's identity, version,
idempotency, reconciliation, and compensation capabilities match the certified
descriptor, and only then resolves the authorized secret aliases. Credential
values exist only in the driver context and are never placed in the durable
installation record or bridge result. Unknown provider outcomes should be
raised as `UnknownEffectOutcomeError` so the queue quarantines them for
reconciliation instead of retrying an ambiguous side effect.

When an authorized envelope carries positive spend, the bridge requires a
settlement callback and runs it only after provider success, before returning a
successful effect result. The normalized result retains the mandate, currency,
and amount needed for a post-compensation refund without retaining credentials.
Spending envelopes carry that same mandate and currency explicitly, so an
unknown effect retains its original settlement authority even if installation
policy changes before provider evidence arrives. The mandate's spend binding is
the canonical durable effect-input digest.
Confirmed-success webhook, provider-query, and operator reconciliation paths
also require settlement before making an unknown effect terminal. Settlement
and refund callbacks must be idempotent under the effect identity so a crash at
either boundary can be retried safely.

## Bounded background steps

`runCheckpointedSteps` runs an immutable finite plan under a caller-owned, renewed
execution lease. Its adapter must atomically save the full checkpoint using the
expected revision. Save a unique plan key that covers every execution input.
Completed steps are reused. An in-flight marker on recovery throws
`UnknownEffectOutcomeError`: do not retry that provider operation blindly.
Return from `runStep` only after known usage writes drain. A false `beforeStep`
result durably stops the plan (for example, at the agreed credit ceiling).

`createExecutionQueueHandler` renews its effect lease (30 seconds by default,
renewed every 10 seconds), forwards shutdown/lease loss through the handler's
signal, and quarantines uncertain completion. Each invocation has a unique lease
owner. The queue job lease must also exceed the bounded job duration or be renewed
by the queue worker. This API does not make arbitrary providers idempotent.

### Resumable funding pauses

Return `{ pause: "funding" }` from `runCheckpointedSteps.beforeStep` to persist
a resumable stop before the next provider call. After funding is verified and
an exclusive execution lease is acquired, pass `resume: { expectedRevision,
reason: "funding" }`. The runner checks the exact checkpoint revision, immutable
plan and pause reason, preserves completed results, and rejects any in-flight
uncertain operation. A plain `false` remains a terminal stop. Never reset a
checkpoint or create a new plan just to retry a funding interruption.

### Terminal effect failures

Both `createExecutionQueueHandler` and `createEffectWorker` accept an optional
synchronous `isRetryableError(error)` classifier. Return `false` for a known
terminal rejection (for example, denied approval) to persist `dead_letter`
immediately; return `true` to retain normal retry limits. Without a classifier,
existing retry behavior is unchanged. The original error remains in the effect
record and, for queued effects, the attempt ledger. A terminal queued effect is
acknowledged rather than thrown again; applications should retain their error
telemetry at the handler boundary.

Unknown provider outcomes, interrupted queue executions, and uncertain completion
writes always require reconciliation and bypass this classifier. A throwing or
invalid classifier also quarantines the effect instead of risking a duplicate
external operation. Checkpoint continuations retain their existing defer behavior.

## Health checks

`@absolutejs/execution/health` gives checks for `@absolutejs/health` (an
optional peer):

```ts
import { createHealthChecker } from "@absolutejs/health";
import { createExecutionHealthChecks } from "@absolutejs/execution/health";

const checker = createHealthChecker({
  checks: createExecutionHealthChecks({
    effects: store,
    adapters: registryStore,
    adapterHealth: adapterHealthStore,
    scheduler: { store: schedulerStore, schedulerId: "reconcile" },
  }),
});
```

| Check                         | Fails when                                                                                                                      |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `execution_store`             | The effect store keeps failing. Missing tables fail at once.                                                                    |
| `execution_queue`             | Enqueuing outbox events keeps failing.                                                                                          |
| `execution_handlers`          | Effect handlers or their compensations keep failing. A checkpoint yield doesn't count.                                          |
| `execution_adapters`          | An adapter's driver, credential, settlement or refund keeps failing. A missing credential or refused key fails at once.         |
| `execution_leases`            | Workers keep losing leases on effects, compensations or outbox events.                                                          |
| `execution_reconciliation`    | Reconciliation queries keep failing, including before the adapter is known.                                                     |
| `execution_scheduler`         | Reconciliation scheduler runs keep failing.                                                                                     |
| `execution_effects`           | With `effects`: effects wait for a worker, are abandoned, stay unknown too long, or were dead-lettered or failed to compensate. |
| `execution_adapter_freshness` | With `adapters` and `adapterHealth`: an adapter's provider checks have failed past its declared `staleAfterMs`.                 |
| `execution_scheduler_due`     | With `scheduler`: the enabled scheduler is overdue, or its last run failed.                                                     |

The worker, dispatcher, queue handler, compensation, runtime executor,
adapter execution handler, reconciliation runtime and scheduler record their
calls; nothing to wire. Messages carry handler and adapter names and counts,
never an effect's input, result, tenant or idempotency key. Options:
`stalledAfterMs` (5 min), `reconcileWithinMs` (1 h), `failedWithinMs`
(24 h), `windowMs` (15 min), `failAfter` (3), `graceMs` (2 min), `exclude`,
`describe`, `group`.

Leases: the standalone `createEffectWorker` renews an effect's lease every
`leaseMs / 3` while its handler runs, as the queue handler does.
`compensateEffect` takes a lease (`leaseMs`, default 5 min), renews it while
the compensation runs, and reclaims expired leases only before dispatch. A started compensation requires reviewed evidence before another attempt.

## Upgrading adapter certification to 0.16

Before rolling out workers, inventory retained adapters in staging. Rerun the full durable execution boundary, adapter registry, adapter installations, adapter execution and reconciliation runtime suites against each implementation. Sign fresh reports with the existing evidence process, call certify, check eligibility and activate. Check tenant installations separately. Drain older workers before resuming traffic so they cannot apply the previous rules.

Even a stored active adapter is ineligible when reports are incomplete, duplicated, inconsistent or failing. Look for required_suite_missing_or_failed in inventory. A replacement certificate for an active adapter can restore authorization immediately. Deactivate it first if a separate approval is required. Evidence verification must return boolean true. Keep affected workers paused if re-certification fails.

## Migrating to 0.17

Stop old workers and drain their queues. Reconcile every unresolved lease and compensation against provider records before enabling new workers. Legacy rows have no dispatch marker. Never infer that a provider did nothing from an expired lease. Keep the existing schema and history. Finish or explicitly reconcile legacy Runtime effects under the old IDs before cutover. New IDs include tenant, user, run and step. Never resubmit a missing legacy effect.

Use Agent Runtime 0.4 and a durable PostgreSQL or Drizzle store for createAgentRuntimeEffectExecutor. Supply authorize for the action and input digest. Use submit once and lookup for recovery. Custom stores must implement atomic updateDispatch, preserve dispatch markers through expiry and unknown outcomes, compare authorization IDs during resolution and reject stale lease writes. Memory is for tests.

Supply authorizeDispatch(effect, kind) to createEffectWorker, createExecutionQueueHandler and compensateEffect. Issue a fresh single-use authorizationId, expiresAt in epoch milliseconds, kind "no-cost" or "paid" and an async check that revalidates the exact tenant, action, payload, live run and revocation state. Paid grants require a matching durable Billing spend policy for the bounded call. Honor the handler signal. Cancellation cannot undo an accepted provider request.

Only throw ConfirmedNoEffectError with trusted proof of non-application. Any uncertain send requires reconciliation. Use expireDispatch for abandoned work and the recovery operations with evidence for unknown effects. Direct resolveUnknown calls must pass expectedAuthorizationId from the reviewed dispatch. For compensation_unknown use reviewCompensation with tenantId, effectId, authorizationId, operator, reason, evidence and applied. Verified non-application permits a fresh grant. Reconcile Billing separately before authorizing more paid work.

When upgrading from 0.17.0, reconcile outstanding Runtime cancellations against unknown effects before starting workers. Reissue cancellation for each unresolved canceled run. A verified no-effect decision then closes that effect without scheduling a retry.

## Upgrade to 0.18

Stop all 0.17 writers before switching. Back up the registry and installations for read-only reconciliation. No schema rewrite is required. Keep prior effects, references and operator history. Active flags alone never enable new sends. Retain lookup workers while you recertify every live descriptor and verify installation policy.

1. Rerun the full Execution profile with Conformance 0.17. Bind subject.name, version and descriptorDigest to the exact registered adapter. Record the original observation time, issuer, expiry and matching evidenceReference. Independently authenticate all claims and the report digest in verifyEvidence on every check. Reject unavailable evidence and check current revocation.
2. Deactivate old registrations, certify, activate and enable reviewed installations. Store implementations must atomically compare the second save argument to updatedAt. Null means insert only. Use a strictly increasing safe integer revision even within a millisecond. On conflict reload and review. Never blindly retry.
3. Pass createReputationGate from @absolutejs/agent-reputation 0.5 as the optional reputation callback on createEffectAdapterExecutionHandler. Assess the verified tenant, adapter ID, version, digest and effect. This gate can only deny. Use the same policy on every installed worker. Both sends and compensation reauthorize after credential resolution. Keep all policy and mandate checks read-only and safe to repeat. Provider lookups remain available during review.

## Apps that may not create schemas

On a shared database an app usually owns one schema and may not make more. Pass
a prefix instead of a schema name, to the SQL and to every store:

```ts
const tables = { prefix: "execution" };

executionPostgresMigrations(tables);
// and `namespace: tables` when you create a store
```

The tables are then made in the connection's own schema, as `execution_…`. A prefix
is at most 16 lowercase letters, digits and underscores.
