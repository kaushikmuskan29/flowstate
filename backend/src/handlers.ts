import type { JobRow } from "./jobs.repo.js";

export type JobHandler = (
  job: JobRow,
  signal: AbortSignal
) => Promise<Record<string, unknown>>;

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(resolve, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new Error("job aborted due to timeout or shutdown"));
    };
    if (signal.aborted) {
      onAbort();
      return;
    }
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Built-in handlers for demos, tests, and load testing.
 * Handlers receive (job, signal) so they are cooperative on timeout and can
 * use job.id / job.attempt_count for idempotent side effects.
 */
export const handlers: Record<string, JobHandler> = {
  echo: async (job) => {
    return { echoed: job.payload, handledJobId: job.id };
  },

  sleep: async (job, signal) => {
    const ms = Number(job.payload.ms ?? 1000);
    await sleep(Math.min(Math.max(ms, 0), 300_000), signal);
    return { sleptMs: ms, handledJobId: job.id };
  },

  fail: async (job) => {
    const failUntilAttempt = Number(job.payload.failUntilAttempt ?? 999);
    if (job.attempt_count <= failUntilAttempt) {
      throw new Error(
        String(job.payload.message ?? `Simulated failure on attempt ${job.attempt_count}`)
      );
    }
    return { recoveredOnAttempt: job.attempt_count };
  },

  "email.send": async (job, signal) => {
    await sleep(150, signal);
    return {
      sent: true,
      to: job.payload.to ?? "user@example.com",
      idempotencyRef: `email:${job.id}`,
    };
  },

  "workflow.step": async (job, signal) => {
    const ms = Number(job.payload.ms ?? 250);
    await sleep(Math.min(Math.max(ms, 0), 30_000), signal);
    return {
      step: job.payload.step ?? "default",
      parentJobId: job.parent_job_id,
      completedAt: new Date().toISOString(),
    };
  },
};

export function resolveHandler(type: string): JobHandler {
  return (
    handlers[type] ??
    (async (job, signal) => {
      await sleep(50, signal);
      return { ok: true, type: job.type, payload: job.payload };
    })
  );
}
