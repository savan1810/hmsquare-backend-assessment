import { setTimeout as sleep } from 'node:timers/promises';

const TRANSIENT_POSTGRES_CODES = new Set([
  '40001',
  '40P01',
  '53300',
  '57P01',
  '57P02',
  '57P03',
  '08000',
  '08003',
  '08006',
]);

const TRANSIENT_NETWORK_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ETIMEDOUT',
  'EPIPE',
  'EAI_AGAIN',
]);

export interface RetryOptions {
  retries?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  shouldRetry?: (error: unknown) => boolean;
  onRetry?: (error: unknown, attempt: number, delayMs: number) => void;
}

// Check if an error is temporary (like a lost connection), so it is worth trying again
export function isTransientError(error: unknown): boolean {
  if (!(error instanceof Error)) return false;

  const code = (error as NodeJS.ErrnoException).code;
  if (code && (TRANSIENT_POSTGRES_CODES.has(code) || TRANSIENT_NETWORK_CODES.has(code))) {
    return true;
  }
  return /connection terminated|timeout exceeded when trying to connect/i.test(error.message);
}

// Calculate the wait time before a retry: doubles each attempt, plus a little randomness
export function exponentialBackoff(
  attempt: number,
  baseDelayMs: number,
  maxDelayMs = 60_000,
): number {
  const exponential = Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1));
  const jitter = Math.random() * exponential * 0.2;
  return Math.round(exponential + jitter);
}

// Run an operation and retry it a few times if it fails with a temporary error
export async function withRetry<T>(
  operation: (attempt: number) => Promise<T>,
  options: RetryOptions = {},
): Promise<T> {
  const {
    retries = 3,
    baseDelayMs = 200,
    maxDelayMs = 5_000,
    shouldRetry = isTransientError,
    onRetry,
  } = options;

  for (let attempt = 1; ; attempt += 1) {
    try {
      return await operation(attempt);
    } catch (error) {
      if (attempt > retries || !shouldRetry(error)) throw error;

      const delayMs = exponentialBackoff(attempt, baseDelayMs, maxDelayMs);
      onRetry?.(error, attempt, delayMs);
      await sleep(delayMs);
    }
  }
}
