import os from "node:os";
import { computeBackoffMs } from "./backoff.js";
import { config } from "./config.js";
import { resolveHandler } from "./handlers.js";
import { JobsRepository, type JobRow } from "./jobs.repo.js";
import { logger } from "./logger.js";
import { RedisQueue } from "./queue.js";

function delay(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export class Worker {
  private readonly workerId: string;
  private readonly hostname = os.hostname();
  private readonly concurrency: number;
  private readonly pollMs: number;
  private readonly heartbeatMs: number;
  private readonly leaseMs: number;
  private stopping = false;
  private activeCount = 0;
  private readonly activeJobs = new Set<string>();
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private loops: Promise<void>[] = [];

  constructor(
    private readonly repo: JobsRepository,
    private readonly queue: RedisQueue,
    options?: {
      workerId?: string;
      concurrency?: number;
      pollMs?: number;
      heartbeatMs?: number;
      leaseMs?: number;
    }
  ) {
    this.workerId = options?.workerId ?? config.WORKER_ID;
    this.concurrency = options?.concurrency ?? config.WORKER_CONCURRENCY;
    this.pollMs = options?.pollMs ?? config.WORKER_POLL_MS;
    this.heartbeatMs = options?.heartbeatMs ?? config.WORKER_HEARTBEAT_MS;
    this.leaseMs = options?.leaseMs ?? config.WORKER_LEASE_MS;
  }

  async start(): Promise<void> {
    this.stopping = false;
    logger.info("worker starting", {
      workerId: this.workerId,
      concurrency: this.concurrency,
      leaseMs: this.leaseMs,
    });

    await this.sendHeartbeat("active");
    this.heartbeatTimer = setInterval(() => {
      void this.sendHeartbeat(this.stopping ? "draining" : "active");
    }, this.heartbeatMs);

    for (let i = 0; i < this.concurrency; i++) {
      this.loops.push(this.runLoop(i));
    }
  }

  async stop(gracePeriodMs = 10_000): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;
    logger.info("worker draining", {
      workerId: this.workerId,
      activeCount: this.activeCount,
    });
    await this.sendHeartbeat("draining");

    const deadline = Date.now() + gracePeriodMs;
    await Promise.race([
      Promise.allSettled(this.loops),
      (async () => {
        while (this.activeCount > 0 && Date.now() < deadline) {
          await delay(100);
        }
      })(),
    ]);

    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    await this.sendHeartbeat("dead").catch(() => {});
    logger.info("worker stopped", { workerId: this.workerId });
  }

  private async sendHeartbeat(status: "active" | "draining" | "dead"): Promise<void> {
    try {
      await this.repo.upsertWorkerHeartbeat(
        this.workerId,
        this.hostname,
        status,
        this.activeJobs.values().next().value ?? null
      );
      if (status === "active" && this.activeJobs.size > 0) {
        await Promise.allSettled([...this.activeJobs].flatMap((jobId) => [
          this.repo.extendLease(jobId, this.workerId, this.leaseMs),
          this.queue.extendLease(jobId, this.leaseMs),
        ]));
      }
    } catch (err) {
      logger.warn("heartbeat failed", {
        workerId: this.workerId,
        err: (err as Error).message,
      });
    }
  }

  private async runLoop(slot: number): Promise<void> {
    while (!this.stopping) {
      let jobId: string | null = null;
      try {
        jobId = await this.queue.claim(this.leaseMs);
      } catch (err) {
        logger.warn("claim failed", {
          workerId: this.workerId,
          slot,
          err: (err as Error).message,
        });
        await delay(this.pollMs * 2);
        continue;
      }

      if (!jobId) {
        await delay(this.pollMs);
        continue;
      }

      this.activeCount++;
      try {
        await this.processJob(jobId);
      } catch (err) {
        logger.error("job processing failed unexpectedly", {
          workerId: this.workerId, jobId, slot, err: (err as Error).message,
        });
      } finally {
        this.activeCount--;
      }
    }
  }

  private async processJob(jobId: string): Promise<void> {
    const job = await this.repo.markRunning(jobId, this.workerId, this.leaseMs);
    if (!job) {
      // Stale or already handled in PostgreSQL; clean up Redis lease
      await this.queue.ack(jobId).catch(() => {});
      return;
    }

    this.activeJobs.add(job.id);
    logger.info("job started", {
      workerId: this.workerId,
      jobId: job.id,
      type: job.type,
      attempt: job.attempt_count,
    });

    const controller = new AbortController();
    let timedOut = false;
    const timeoutHandle = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, job.timeout_ms);

    try {
      const handler = resolveHandler(job.type);
      const result = await handler(job, controller.signal);
      clearTimeout(timeoutHandle);

      const unlockedChildren = await this.repo.markSucceeded(
        job.id,
        job.attempt_count,
        this.workerId,
        result
      );
      if (!unlockedChildren) return;
      await this.queue.ack(job.id);

      // Enqueue any workflow child jobs unlocked by this parent completing
      for (const child of unlockedChildren) {
        try {
          await this.queue.enqueue(child.id, child.priority, child.run_at.getTime());
          await this.repo.markEnqueued(child.id);
        } catch (err) {
          logger.warn("child enqueue failed; reconciler will recover", {
            childId: child.id,
            err: (err as Error).message,
          });
        }
      }

      logger.info("job succeeded", {
        workerId: this.workerId,
        jobId: job.id,
        unlockedChildren: unlockedChildren.length,
      });
    } catch (err) {
      clearTimeout(timeoutHandle);
      await this.handleFailure(job, err as Error, timedOut);
    } finally {
      this.activeJobs.delete(job.id);
    }
  }

  private async handleFailure(
    job: JobRow,
    err: Error,
    timedOut: boolean
  ): Promise<void> {
    const errorMessage = timedOut
      ? `Job timed out after ${job.timeout_ms}ms`
      : err?.message ?? "Unknown error";

    const backoffMs = computeBackoffMs(
      job.attempt_count,
      config.BACKOFF_BASE_MS,
      config.BACKOFF_MAX_MS
    );
    const exhausted = job.attempt_count >= job.max_attempts;
    const nextRunAt = exhausted ? null : new Date(Date.now() + backoffMs);

    const outcome = await this.repo.markFailedOrDead(
      job,
      errorMessage,
      timedOut,
      nextRunAt,
      this.workerId,
      job.attempt_count
    );

    if (!outcome) return;
    const { newStatus, updatedJob } = outcome;

    try {
      if (newStatus === "dead") {
        await this.queue.pushToDlq(job.id);
      } else {
        await this.queue.ack(job.id);
        await this.queue.enqueue(
          updatedJob.id,
          updatedJob.priority,
          updatedJob.run_at.getTime()
        );
        await this.repo.markEnqueued(updatedJob.id);
      }
    } catch (redisErr) {
      logger.warn("redis update after failure failed; reconciler will recover", {
        jobId: job.id,
        err: (redisErr as Error).message,
      });
    }

    logger.warn("job failed", {
      workerId: this.workerId,
      jobId: job.id,
      attempt: job.attempt_count,
      maxAttempts: job.max_attempts,
      newStatus,
      retryInMs: exhausted ? null : backoffMs,
      error: errorMessage,
    });
  }
}
