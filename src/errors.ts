/**
 * Structured errors with stable codes and exit codes for the CLI.
 *
 * Built by Retsumdk.
 */

export type WarmerErrorCode =
  | "CONFIG"
  | "VALIDATION"
  | "SOURCE"
  | "LOADER"
  | "ABORT"
  | "IO";

export class WarmerError extends Error {
  readonly code: WarmerErrorCode;
  readonly cause?: unknown;

  constructor(code: WarmerErrorCode, message: string, cause?: unknown) {
    super(message);
    this.name = "WarmerError";
    this.code = code;
    this.cause = cause;
  }
}

export function describeError(err: unknown): string {
  if (err instanceof WarmerError) return `[${err.code}] ${err.message}`;
  if (err instanceof Error) return err.message;
  return String(err);
}

/** Exit code for a CLI: 0 ok, 2 usage/config problems, 1 runtime failure. */
export function errorExitCode(err: unknown): number {
  if (err instanceof WarmerError) {
    return err.code === "CONFIG" || err.code === "VALIDATION" ? 2 : 1;
  }
  return 1;
}
