/**
 * `@absolutejs/execution/health` — the health checks of effect execution,
 * for `@absolutejs/health`. Each check is described, so a status page can
 * import it. All of them are for the team.
 *
 *   const checker = createHealthChecker({
 *     checks: createExecutionHealthChecks({
 *       effects: store,                       // stuck and failed effects
 *       adapters: registryStore,              // with adapterHealth: freshness
 *       adapterHealth: adapterHealthStore,
 *       scheduler: { store: schedulerStore, schedulerId: "reconcile" },
 *     }),
 *   });
 *
 * Nothing to wire for the call checks: the worker, outbox dispatcher, queue
 * handler, compensation, runtime executor, adapter execution handler,
 * reconciliation runtime and scheduler record each call to the stores,
 * queue, handlers and adapters they are given, and each lease they keep or
 * lose. A checkpoint yield doesn't count. Pass stores to also read durable
 * state. Messages name dependencies, handlers, adapters and counts only:
 * never an effect's input, result, tenant or idempotency key.
 */
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import type { EffectAdapterRegistryStore } from "./adapterRegistry";
import {
  executionCounts,
  executionHealthEvents,
  type ExecutionFailureKind,
  type ExecutionHealthEvent,
  type ExecutionHealthSeries,
} from "./healthLog";
import type { EffectAdapterHealthStore } from "./reconciliation";
import type { EffectReconciliationSchedulerStore } from "./scheduler";
import {
  DEFAULT_COMPENSATION_LEASE_MS,
  type EffectRecord,
  type EffectStatus,
  type EffectStore,
} from "./types";

export {
  clearExecutionHealthLog,
  type ExecutionHealthEvent,
} from "./healthLog";

export type ExecutionHealthCheckName =
  | "execution_store"
  | "execution_queue"
  | "execution_handlers"
  | "execution_adapters"
  | "execution_leases"
  | "execution_reconciliation"
  | "execution_scheduler"
  | "execution_effects"
  | "execution_adapter_freshness"
  | "execution_scheduler_due";

export type ExecutionHealthOptions = {
  /** The effect store, to check for stuck and failed effects. */
  effects?: Pick<EffectStore, "list">;
  /** How long a due effect may wait for a worker, or an abandoned lease go
   *  unclaimed, before it counts as stuck. Default 5 min. */
  stalledAfterMs?: number;
  /** How long an effect may wait for reconciliation (status `unknown`).
   *  Default 1 h. */
  reconcileWithinMs?: number;
  /** How far back a dead-lettered or failed compensation warns. Default 24 h. */
  failedWithinMs?: number;
  /** The adapter registry store and the adapter health store, to judge each
   *  adapter's declared `staleAfterMs`. Both are needed. */
  adapters?: Pick<EffectAdapterRegistryStore, "list">;
  adapterHealth?: Pick<EffectAdapterHealthStore, "list">;
  /** The reconciliation scheduler's store and id, to check it still runs. */
  scheduler?: {
    schedulerId: string;
    store: Pick<EffectReconciliationSchedulerStore, "read">;
  };
  /** Suggested status page heading, for checks you make public. */
  group?: string;
  /** The window failures are counted over. Default 15 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check. Default 3. */
  failAfter?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly ExecutionHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<
    Record<ExecutionHealthCheckName, Partial<HealthDescription>>
  >;
  /** Clock, for tests. */
  now?: () => number;
};

const SOURCE = "@absolutejs/execution";
/* Effect lists return at most this many rows per status. */
const ROWS_READ = 200;
const HOUR = 60 * 60_000;
const MINUTE = 60_000;
const DEFAULT_WINDOW_MS = 15 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_FAIL_AFTER = 3;
/* Half of them failing is broken, even when others get through. */
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;

/* Refused credentials or missing tables stop everything until fixed. */
const LASTING: readonly ExecutionHealthEvent["kind"][] = [
  "credentials",
  "schema",
];
const REASONS: Partial<Record<ExecutionFailureKind, string>> = {
  invalid: ": it returns values it can't use",
  busy: ": it is rate limiting or out of capacity",
  conflict: ": writes keep colliding",
  credentials: ": it refuses the app's credentials",
  down: ": it can't be reached",
  full: ": it is out of space",
  permission: ": it refuses the app's role",
  readonly: ": it only accepts reads",
  rejected: ": it refuses the request",
  schema: ": its tables are missing or out of date",
  timeout: ": it doesn't answer in time",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly ExecutionHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, one: string, many: string) =>
  `${count} ${count === 1 ? one : many}`;
const times = (count: number) => plural(count, "time", "times");

const reason = (events: readonly ExecutionHealthEvent[]) => {
  const [first] = events;
  return first &&
    first.kind !== "success" &&
    events.every((event) => event.kind === first.kind)
    ? (REASONS[first.kind] ?? "")
    : "";
};

export const createExecutionHealthChecks = (
  options: ExecutionHealthOptions = {},
): HealthCheckDefinition[] => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const excluded = new Set(options.exclude ?? []);
  const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: ExecutionHealthCheckName,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    const audience =
      options.describe?.[name]?.audience ?? description.audience ?? "team";
    checks.push({
      check: async () => graced(await check()),
      describe: {
        impact: "degraded",
        ...(options.group && audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        audience,
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each part is judged by itself, so one that always fails can't hide behind
   * the others. */
  const judge = (
    series: ExecutionHealthSeries,
    words: { failed: string; working: string },
    settings: { quiet?: ExecutionFailureKind; share?: number } = {},
  ) => {
    const since = now() - windowMs;
    const tolerated = settings.share ?? 0;
    const events = executionHealthEvents(series).filter(
      (event) => event.at >= since,
    );
    const byPart = Map.groupBy(events, (event) => event.key);
    const parts = [...byPart].map(([key, own]) => {
      const counts = executionCounts(series, key, since);
      return {
        counts,
        failures: own.filter((event) => !event.ok),
        key,
        row: failuresInRow(own),
        share: counts.failed / Math.max(1, counts.failed + counts.ok),
      };
    });
    const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
    const observed = {
      failing: parts
        .filter((part) => part.failures.length > 0)
        .map((part) => part.key),
      failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
      failuresInRow: worst[0]?.row.length ?? 0,
      successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
      windowMs,
    };
    const stays = worst.find(({ row }) => {
      const last = row.at(-1);
      return last !== undefined && LASTING.includes(last.kind);
    });
    if (stays)
      return verdict(
        "fail",
        `${words.failed}${reason(stays.row.slice(-1))}`,
        observed,
      );
    const [longest] = worst;
    if (longest && longest.row.length >= failAfter)
      return verdict(
        "fail",
        `${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`,
        observed,
      );
    const message = (part: (typeof parts)[number]) =>
      `${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`;
    const broken = parts.find(
      ({ counts, share }) =>
        counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE && share >= BROKEN_SHARE,
    );
    if (broken) return verdict("fail", message(broken), observed);
    // A quiet kind only counts in a row or as a broken share: anyone can
    // send one forged request.
    const some = parts.find(
      ({ failures, share }) =>
        failures.some((event) => event.kind !== settings.quiet) &&
        share >= tolerated,
    );
    if (some) return verdict("warn", message(some), observed);
    return verdict("pass", words.working, observed);
  };

  const part = (
    name: ExecutionHealthCheckName,
    series: ExecutionHealthSeries,
    description: Omit<HealthDescription, "impact"> &
      Partial<Pick<HealthDescription, "impact">>,
    words: { failed: string; working: string },
    settings?: { quiet?: ExecutionFailureKind },
  ) =>
    add(name, { impact: "partial_outage", ...description }, () =>
      judge(series, words, settings),
    );

  part(
    "execution_store",
    "store",
    {
      summary:
        "The effect store fails, so effects can't be enqueued, claimed, completed or compensated. Missing tables fail at once.",
      title: "Execution store",
    },
    { failed: "The effect store failed", working: "The effect store answers" },
  );

  part(
    "execution_queue",
    "queue",
    {
      summary:
        "The job queue fails, so the outbox can't hand effects to workers and they wait.",
      title: "Execution queue",
    },
    { failed: "Enqueuing effects failed", working: "The job queue answers" },
  );

  part(
    "execution_handlers",
    "handlers",
    {
      impact: "degraded",
      summary:
        "Effect handlers (or their compensations) keep failing, so those effects retry, dead-letter or need reconciliation.",
      title: "Effect handlers",
    },
    { failed: "An effect handler failed", working: "Effect handlers succeed" },
  );

  part(
    "execution_adapters",
    "adapters",
    {
      summary:
        "An installed adapter's driver, credential, settlement or refund fails, so its effects fail. A missing credential or a refused key fails at once.",
      title: "Effect adapters",
    },
    { failed: "An effect adapter failed", working: "Effect adapters answer" },
  );

  part(
    "execution_leases",
    "leases",
    {
      impact: "degraded",
      summary:
        "Workers lose their lease on effects or outbox events, so the outcome needs reconciliation or the work is redone.",
      title: "Execution leases",
    },
    { failed: "A worker lost its lease", working: "Workers keep their leases" },
  );

  part(
    "execution_reconciliation",
    "reconciliation",
    {
      impact: "degraded",
      summary:
        "Reconciliation queries fail (including before the adapter is known: envelope, authorization or credential), so effects with an unknown outcome stay unknown.",
      title: "Effect reconciliation",
    },
    {
      failed: "Reconciling effects failed",
      working: "Reconciliation queries answer",
    },
  );

  part(
    "execution_scheduler",
    "scheduler",
    {
      impact: "degraded",
      summary:
        "Reconciliation scheduler runs fail, so unknown outcomes aren't reconciled on schedule.",
      title: "Reconciliation scheduler",
    },
    {
      failed: "Reconciliation scheduler runs failed",
      working: "Reconciliation scheduler runs succeed",
    },
  );

  const stalledAfterMs = options.stalledAfterMs ?? 5 * 60_000;
  const minutes = (ms: number) =>
    ms >= HOUR
      ? `${Math.round(ms / HOUR)} h`
      : `${Math.round(ms / 60_000)} min`;

  /* Durable state: holds across restarts, and finds work no process is
   * doing anymore. */
  const effects = options.effects;
  if (effects) {
    const reconcileWithinMs = options.reconcileWithinMs ?? HOUR;
    const failedWithinMs = options.failedWithinMs ?? 24 * HOUR;
    add(
      "execution_effects",
      {
        impact: "degraded",
        summary: `Effects are stuck or failed for good: due effects no worker took for ${minutes(stalledAfterMs)}, leases or compensations abandoned by a stopped worker, outcomes unknown for over ${minutes(reconcileWithinMs)}, or effects dead-lettered or failing to compensate in the last ${minutes(failedWithinMs)}.`,
        title: "Effects",
      },
      async () => {
        const current = now();
        const stale = current - stalledAfterMs;
        const count = async (
          status: EffectStatus,
          stuck: (effect: EffectRecord) => boolean,
        ) => {
          const found = await effects.list({ limit: ROWS_READ, status });
          return found.filter(stuck).length;
        };
        try {
          const [
            waiting,
            abandoned,
            compensating,
            unknown,
            deadLettered,
            uncompensated,
          ] = await Promise.all([
            count("pending", (effect) => effect.availableAt <= stale),
            count(
              "leased",
              (effect) => (effect.leaseExpiresAt ?? effect.updatedAt) <= stale,
            ),
            count(
              "compensating",
              (effect) =>
                (effect.leaseExpiresAt ??
                  effect.updatedAt + DEFAULT_COMPENSATION_LEASE_MS) <= stale,
            ),
            Promise.all(
              (["unknown", "compensation_unknown"] as const).map((status) =>
                count(
                  status,
                  (effect) => effect.updatedAt <= current - reconcileWithinMs,
                ),
              ),
            ).then(([a = 0, b = 0]) => a + b),
            count(
              "dead_letter",
              (effect) => effect.updatedAt > current - failedWithinMs,
            ),
            count(
              "compensation_failed",
              (effect) => effect.updatedAt > current - failedWithinMs,
            ),
          ]);
          const observed = {
            abandonedCompensations: compensating,
            abandonedLeases: abandoned,
            deadLettered,
            failedCompensations: uncompensated,
            unreconciled: unknown,
            waiting,
          };
          const problems = [
            waiting > 0 &&
              `${plural(waiting, "effect has", "effects have")} waited over ${minutes(stalledAfterMs)} for a worker`,
            abandoned > 0 &&
              `${plural(abandoned, "effect was", "effects were")} abandoned by a stopped worker`,
            compensating > 0 &&
              `${plural(compensating, "compensation was", "compensations were")} abandoned mid-way`,
            unknown > 0 &&
              `${plural(unknown, "effect has", "effects have")} had an unknown outcome for over ${minutes(reconcileWithinMs)}`,
            deadLettered > 0 &&
              `${plural(deadLettered, "effect", "effects")} dead-lettered in the last ${minutes(failedWithinMs)}`,
            uncompensated > 0 &&
              `${plural(uncompensated, "compensation", "compensations")} failed in the last ${minutes(failedWithinMs)}`,
          ].filter((problem) => typeof problem === "string");
          return problems.length === 0
            ? verdict("pass", "No effects are stuck or failed", observed)
            : verdict("warn", problems.join("; "), observed);
        } catch {
          return verdict("warn", "The effect store couldn't be read");
        }
      },
    );
  }

  /* Each adapter declares how stale its provider health may get. It is
   * stale when its latest check failed and nothing has succeeded within
   * that time. */
  const adapters = options.adapters;
  const adapterHealth = options.adapterHealth;
  if (adapters && adapterHealth)
    add(
      "execution_adapter_freshness",
      {
        summary:
          "An adapter's provider checks (reconciliation queries or verified webhooks) have failed for longer than the adapter's declared staleAfterMs, so its outcomes can't be confirmed.",
        title: "Effect adapter freshness",
      },
      async () => {
        const current = now();
        try {
          const stale: string[] = [];
          const warning: string[] = [];
          for (const record of await adapters.list()) {
            if (!record.active) continue;
            const { adapterId, reconciliation } = record.descriptor;
            const limits = new Map<string, number>();
            if ("query" in reconciliation && reconciliation.query)
              limits.set(
                "provider-query",
                reconciliation.query.health.staleAfterMs,
              );
            if (
              "webhook" in reconciliation &&
              reconciliation.webhook?.health.staleAfterMs !== undefined
            )
              limits.set(
                "provider-webhook",
                reconciliation.webhook.health.staleAfterMs,
              );
            if (limits.size === 0) continue;
            const rows = await adapterHealth.list({
              adapterId,
              limit: ROWS_READ,
            });
            for (const row of rows) {
              const limit = limits.get(row.signal);
              if (limit === undefined) continue;
              if (
                row.status === "failed" &&
                (row.lastSuccessAt ?? Number.NEGATIVE_INFINITY) <=
                  current - limit
              )
                stale.push(adapterId);
              else if (row.status === "warning") warning.push(adapterId);
            }
          }
          const unique = (items: string[]) => [...new Set(items)].toSorted();
          const observed = { stale: unique(stale), warning: unique(warning) };
          if (observed.stale.length > 0)
            return verdict(
              "fail",
              `Provider checks for ${observed.stale.join(", ")} have failed past ${observed.stale.length === 1 ? "its" : "their"} declared staleness`,
              observed,
            );
          if (observed.warning.length > 0)
            return verdict(
              "warn",
              `Provider checks for ${observed.warning.join(", ")} report a warning`,
              observed,
            );
          return verdict("pass", "Adapter provider checks are fresh", observed);
        } catch {
          return verdict("warn", "Adapter health couldn't be read");
        }
      },
    );

  const scheduler = options.scheduler;
  if (scheduler)
    add(
      "execution_scheduler_due",
      {
        impact: "degraded",
        summary:
          "The reconciliation scheduler is enabled but hasn't run when due (no process is running it), or its last run failed.",
        title: "Reconciliation scheduler schedule",
      },
      async () => {
        try {
          const record = await scheduler.store.read(scheduler.schedulerId);
          if (!record)
            return verdict("warn", "The reconciliation scheduler isn't set up");
          const observed = {
            enabled: record.enabled,
            lastErrorCode: record.lastErrorCode,
            nextRunAt: record.nextRunAt,
          };
          if (!record.enabled)
            return verdict(
              "pass",
              "The reconciliation scheduler is off",
              observed,
            );
          const late = now() - record.nextRunAt;
          if (late > Math.max(record.intervalMs, stalledAfterMs))
            return verdict(
              "warn",
              `The reconciliation scheduler is ${minutes(late)} overdue`,
              observed,
            );
          if (record.lastErrorCode)
            return verdict(
              "warn",
              "The reconciliation scheduler's last run failed",
              observed,
            );
          return verdict(
            "pass",
            "The reconciliation scheduler runs on time",
            observed,
          );
        } catch {
          return verdict("warn", "The scheduler store couldn't be read");
        }
      },
    );

  return checks;
};
