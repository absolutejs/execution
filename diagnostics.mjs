// Package-owned offline checks. Only static call metadata is inspected.
const targets = [
  { from: "@absolutejs/execution", name: "createAgentRuntimeEffectExecutor" },
];
function inspect(input, { absent, unknown }) {
  function executor(r) {
    callbacks(r, "store", ["get", "enqueue", "updateDispatch"]);
    if (r.get("store.durable") === unknown) r.pending.add("store.durable");
    else if (r.get("store.durable") !== true)
      r.errors.add("Use a durable effect store");
    r.callback("authorize");
    r.callback("now", true);
    r.limit("pollAfterMs");
  }
  function callbacks(r, key, names) {
    if (r.object(key)) for (const name of names) r.callback(key + "." + name);
  }
  executor(input, input.call);
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "execution diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspect);
  },
};
