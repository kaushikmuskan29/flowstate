/**
 * Calculates retry delay using capped exponential backoff with full jitter.
 * attemptNumber is 1-indexed (the attempt that just failed).
 */
export function computeBackoffMs(
  attemptNumber: number,
  baseMs = 1000,
  maxMs = 30000,
  randomFn: () => number = Math.random
): number {
  const safeAttempt = Math.max(1, Math.floor(attemptNumber));
  const exponential = Math.min(maxMs, baseMs * Math.pow(2, safeAttempt - 1));
  const jitter = Math.floor(randomFn() * exponential);
  return Math.max(50, jitter);
}
