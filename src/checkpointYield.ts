const checkpointYieldBrand = Symbol.for(
  "@absolutejs/execution/checkpoint-yield",
);
/** Internal control flow emitted only after durable checkpoints, with no step in flight. */
export class CheckpointYieldError extends Error {
  readonly [checkpointYieldBrand] = true;
  constructor() {
    super("Checkpoint saved; continue in a new execution attempt");
    this.name = "CheckpointYieldError";
  }
}
export const isCheckpointYieldError = (
  value: unknown,
): value is CheckpointYieldError =>
  value instanceof Error && Reflect.get(value, checkpointYieldBrand) === true;
