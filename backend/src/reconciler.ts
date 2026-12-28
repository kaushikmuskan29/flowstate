import { config } from "./config.js";
import { JobsRepository } from "./jobs.repo.js";
import { logger } from "./logger.js";
import { RedisQueue } from "./queue.js";

export interface ReconcilerStats {
  promotedDelayed: number;
  reenqueuedMissing: number;
  recoveredExpired: number;
  markedDeadWorkers: number;
}

/**
 * Periodically reconciles PostgreSQL (source of truth) with Redis (dispatcher):
 * 1. Promotes delayed jobs whose run_at <= now into ready priority queues.
 * 2. Finds queued jobs with enqueued_at IS NULL (Redis write failed/restarted)
 *    and pushes them to Redis.
 * 3. Finds running jobs whose worker lease expired (worker crashed mid-job)
 *    and requeues or dead-letters them.
 * 4. Marks stale workers as dead for the dashboard.
 */
export class Reconciler {
  private timer: NodeJS.Timeout | null = null;
  private running = false;

  constructor(
    private readonly repo: JobsRepository,
    private readonly queue: RedisQueue,
    private readonly onTick?: (stats: ReconcilerStats) => void
  ) {}

  start(intervalMs = config.RECONCILER_INTERVAL_MS): void {
    if (this.timer) return;
    logger.info("reconciler started", { intervalMs });
    this.timer = setInterval(() => {
      void this.runOnce();
    }, intervalMs);
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async runOnce(): Promise<ReconcilerStats> {
    const stats: ReconcilerStats = {
      promotedDelayed: 0,
      reenqueuedMissing: 0,
      recoveredExpired: 0,
      markedDeadWorkers: 0,
    };
    if (this.running) return stats;
    this.running = true;

    try {
      // 1. Promote due delayed jobs in Redis
      try {
        const promoted = await this.queue.promoteDelayed(100);
        stats.promotedDelayed = promoted.length;
      } catch (err) {
        logger.warn("reconciler promoteDelayed failed", {
          err: (err as Error).message,
        });
      }

      // 2. Recover jobs whose PostgreSQL write succeeded but Redis write failed
      const missing = await this.repo.findQueuedJobs(500);
      for (const job of missing) {
        try {
          const added = await this.queue.ensureEnqueued(job.id, job.priority, job.run_at.getTime());
          if (added || job.enqueued_at === null) await this.repo.markEnqueued(job.id);
          if (added) stats.reenqueuedMissing++;
        } catch (err) {
          logger.warn("reconciler re-enqueue failed", {
            jobId: job.id,
            err: (err as Error).message,
          });
        }
      }

      // 3. Recover running jobs with expired leases (crashed workers)
      const expiredJobs = await this.repo.findExpiredRunningJobs(100);
      for (const job of expiredJobs) {
        const recovered = await this.repo.recoverExpiredJob(job.id);
        if (!recovered) continue;
        stats.recoveredExpired++;
        try {
          if (recovered.status === "queued") {
            await this.queue.releaseToQueue(recovered.id, recovered.priority);
            await this.repo.markEnqueued(recovered.id);
          } else {
            await this.queue.pushToDlq(recovered.id);
          }
        } catch (err) {
          logger.warn("reconciler redis update for recovered job failed", {
            jobId: recovered.id,
            err: (err as Error).message,
          });
        }
      }

      // 4. Clean any stale entries in Redis processing zset
      try {
        await this.queue.popExpiredLeases(100);
      } catch {
        // non-fatal
      }

      // 5. Mark workers with stale heartbeats as dead
      stats.markedDeadWorkers = await this.repo.markStaleWorkersDead(15);

      if (
        stats.promotedDelayed > 0 ||
        stats.reenqueuedMissing > 0 ||
        stats.recoveredExpired > 0 ||
        stats.markedDeadWorkers > 0
      ) {
        logger.info("reconciler tick", { ...stats });
      }
      this.onTick?.(stats);
    } catch (err) {
      logger.error("reconciler error", { err: (err as Error).message });
    } finally {
      this.running = false;
    }

    return stats;
  }
}
