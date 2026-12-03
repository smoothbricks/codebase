import { Code } from '@smoothbricks/lmao/errors/CodeError';
export const OPERATION_FAILED = Code<{ operation: string; reason: string }>('TG_AGY_OPERATION_FAILED');
export class ProviderError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable = false
  ) {
    super(message);
    this.name = 'ProviderError';
  }
}
export function reason(error: unknown): string {
  return error instanceof ProviderError
    ? error.message
    : error instanceof Error
      ? error.name
      : 'Operation failed';
}
