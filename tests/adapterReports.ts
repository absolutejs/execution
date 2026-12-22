import {
  executionAdapterSuites,
  conformanceSuites,
} from "@absolutejs/agent-conformance";
// Synthetic passing reports for registry tests only.
export const completeAdapterReports = (observedAt: number) =>
  executionAdapterSuites.map((suite) => {
    const results = conformanceSuites[suite]!.map((name) => ({
      name,
      passed: true,
    }));
    return { observedAt, suite, results, passed: results.length, failed: 0 };
  });
