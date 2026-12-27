/* What a settings page needs to show how an adapter reports back. It imports
 * nothing at run time, so browser code can use it; the package's main entry
 * brings server-only code with it. */
import type {
  EffectAdapterReconciliation,
  EffectAdapterWebhookReconciliation,
} from "./adapterRegistry";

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
