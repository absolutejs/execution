import type { AuthorizeDispatch } from "../src";
export const testDispatch: AuthorizeDispatch = async () => ({
  kind: "no-cost",
  authorizationId: crypto.randomUUID(),
  expiresAt: Date.now() + 60000,
  check: async () => true,
});
