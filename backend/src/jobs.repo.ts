import crypto from "node:crypto";
import type { Pool, PoolClient } from "pg";
import type { CreateJobInput } from "./validation.js";

export type JobStatus =
  | "pending"
  | "queued"
  | "running"
  | "succeeded"
  | "failed"
  | "dead";

export interface JobRow {
  id: string;
  type: string;
  payload: Record<string, unknown>;
  idempotency_key: string | null;
  status: JobStatus;
  priority: number;
  run_at: Date;
  timeout_ms: number;
  max_attempts: number;
  attempt_count: number;
  parent_job_id: string | null;
  worker_id: string | null;
  lease_expires_at: Date | null;
  enqueued_at: Date | null;
  last_error: string | null;
  result: Record<string, unknown> | null;
  created_at: Date;
  updated_at: Date;
  completed_at: Date | null;
}

export interface JobAttemptRow {
  id: string;
  job_id: string;
  attempt_number: number;
  worker_id: string;
  status: "running" | "succeeded" | "failed" | "timed_out";
  error: string | null;
  started_at: Date;
  finished_at: Date | null;
}

export interface WorkerRow {
  id: string;
  hostname: string;
  status: "active" | "draining" | "dead";
  current_job_id: string | null;
  last_heartbeat_at: Date;
  started_at: Date;
}

export function hashApiKey(rawKey: string): string {
  return crypto.createHash("sha256").update(rawKey).digest("hex");
}

export class JobsRepository {
  constructor(private readonly pool: Pool) {}

  async isValidApiKey(rawKey: string): Promise<boolean> {
    const hash = hashApiKey(rawKey);
    const res = await this.pool.query(
      `SELECT 1 FROM api_keys WHERE key_hash = $1 AND revoked_at IS NULL LIMIT 1`,
      [hash]
    );
    return (res.rowCount ?? 0) > 0;
  }

  async createApiKey(name: string, rawKey: string): Promise<void> {
    const hash = hashApiKey(rawKey);
    await this.pool.query(
      `INSERT INTO api_keys (name, key_hash) VALUES ($1, $2) ON CONFLICT (key_hash) DO NOTHING`,
      [name, hash]
    );
  }

  async createJob(
    input: CreateJobInput
  ): Promise<{ job: JobRow; deduplicated: boolean }> {
    const runAt = input.runAt
      ? new Date(input.runAt)
      : new Date(Date.now() + (input.delayMs ?? 0));

    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      let initialStatus: JobStatus = "queued";
      if (input.parentJobId) {
        const parentRes = await client.query<Pick<JobRow, "id" | "status">>(
          `SELECT id, status FROM jobs WHERE id = $1 FOR UPDATE`, [input.parentJobId]
        );
        if (parentRes.rowCount === 0) throw new Error(`Parent job ${input.parentJobId} not found`);
        if (parentRes.rows[0].status !== "succeeded") initialStatus = "pending";
      }
      if (input.idempotencyKey) {
        const existing = await client.query<JobRow>(`SELECT * FROM jobs WHERE idempotency_key = $1`, [input.idempotencyKey]);
        if ((existing.rowCount ?? 0) > 0) { await client.query("COMMIT"); return { job: existing.rows[0], deduplicated: true }; }
      }
      const res = await client.query<JobRow>(
      `INSERT INTO jobs (
         type, payload, idempotency_key, status, priority, run_at,
         timeout_ms, max_attempts, parent_job_id
       )
       VALUES ($1, $2::jsonb, $3, $4, $5, $6, $7, $8, $9)
       ON CONFLICT (idempotency_key) DO NOTHING
       RETURNING *`,
      [
        input.type,
        JSON.stringify(input.payload ?? {}),
        input.idempotencyKey ?? null,
        initialStatus,
        input.priority,
        runAt.toISOString(),
        input.timeoutMs,
        input.maxAttempts,
        input.parentJobId ?? null,
      ]
      );

      if ((res.rowCount ?? 0) === 0 && input.idempotencyKey) {
        const existing = await client.query<JobRow>(
        `SELECT * FROM jobs WHERE idempotency_key = $1`,
        [input.idempotencyKey]
        );
        await client.query("COMMIT");
        return { job: existing.rows[0], deduplicated: true };
      }
      await client.query("COMMIT");
      return { job: res.rows[0], deduplicated: false };
    } catch (err) { await client.query("ROLLBACK"); throw err; }
    finally { client.release(); }
  }

  async markEnqueued(jobId: string): Promise<void> {
    await this.pool.query(
      `UPDATE jobs SET enqueued_at = NOW(), updated_at = NOW() WHERE id = $1 AND status = 'queued'`,
      [jobId]
    );
  }

  async getJobById(jobId: string): Promise<JobRow | null> {
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs WHERE id = $1`,
      [jobId]
    );
    return res.rows[0] ?? null;
  }

  async getJobAttempts(jobId: string): Promise<JobAttemptRow[]> {
    const res = await this.pool.query<JobAttemptRow>(
      `SELECT * FROM job_attempts WHERE job_id = $1 ORDER BY attempt_number DESC`,
      [jobId]
    );
    return res.rows;
  }

  async getChildJobs(parentJobId: string): Promise<JobRow[]> {
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs WHERE parent_job_id = $1 ORDER BY created_at ASC`,
      [parentJobId]
    );
    return res.rows;
  }

  async listJobs(status?: JobStatus, limit = 50): Promise<JobRow[]> {
    if (status) {
      const res = await this.pool.query<JobRow>(
        `SELECT * FROM jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2`,
        [status, limit]
      );
      return res.rows;
    }
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs ORDER BY created_at DESC LIMIT $1`,
      [limit]
    );
    return res.rows;
  }

  async getStatusCounts(): Promise<Record<JobStatus, number>> {
    const counts: Record<JobStatus, number> = {
      pending: 0,
      queued: 0,
      running: 0,
      succeeded: 0,
      failed: 0,
      dead: 0,
    };
    const res = await this.pool.query<{ status: JobStatus; count: string }>(
      `SELECT status, COUNT(*)::text AS count FROM jobs GROUP BY status`
    );
    for (const row of res.rows) {
      counts[row.status] = Number(row.count);
    }
    return counts;
  }

  /**
   * Atomically transitions a queued job to running and records an attempt row.
   * Returns null if the job was already claimed, completed, or cancelled.
   */
  async markRunning(
    jobId: string,
    workerId: string,
    leaseMs: number
  ): Promise<JobRow | null> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const leaseExpiresAt = new Date(Date.now() + leaseMs);
      const res = await client.query<JobRow>(
        `UPDATE jobs
         SET status = 'running',
             worker_id = $2,
             attempt_count = attempt_count + 1,
             lease_expires_at = $3,
             updated_at = NOW()
         WHERE id = $1 AND status = 'queued'
         RETURNING *`,
        [jobId, workerId, leaseExpiresAt.toISOString()]
      );
      if ((res.rowCount ?? 0) === 0) {
        await client.query("ROLLBACK");
        return null;
      }
      const job = res.rows[0];
      await client.query(
        `INSERT INTO job_attempts (job_id, attempt_number, worker_id, status)
         VALUES ($1, $2, $3, 'running')`,
        [job.id, job.attempt_count, workerId]
      );
      await client.query("COMMIT");
      return job;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async extendLease(jobId: string, workerId: string, leaseMs: number): Promise<void> {
    const leaseExpiresAt = new Date(Date.now() + leaseMs);
    await this.pool.query(
      `UPDATE jobs
       SET lease_expires_at = $3, updated_at = NOW()
       WHERE id = $1 AND status = 'running' AND worker_id = $2`,
      [jobId, workerId, leaseExpiresAt.toISOString()]
    );
  }

  /**
   * Marks job succeeded and unlocks any pending child jobs in one transaction.
   * Returns the unlocked child jobs so the worker can enqueue them into Redis.
   */
  async markSucceeded(
    jobId: string,
    attemptNumber: number,
    workerId: string,
    result: Record<string, unknown>
  ): Promise<JobRow[] | null> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const completed = await client.query(
        `UPDATE jobs
         SET status = 'succeeded',
             result = $2::jsonb,
             last_error = NULL,
             worker_id = NULL,
             lease_expires_at = NULL,
             completed_at = NOW(),
             updated_at = NOW()
         WHERE id = $1 AND status = 'running' AND worker_id = $3 AND attempt_count = $4`,
        [jobId, JSON.stringify(result), workerId, attemptNumber]
      );
      if ((completed.rowCount ?? 0) === 0) { await client.query("ROLLBACK"); return null; }
      await client.query(
        `UPDATE job_attempts
         SET status = 'succeeded', finished_at = NOW()
         WHERE job_id = $1 AND attempt_number = $2`,
        [jobId, attemptNumber]
      );
      const unlocked = await client.query<JobRow>(
        `UPDATE jobs
         SET status = 'queued',
             enqueued_at = NULL,
             updated_at = NOW()
         WHERE parent_job_id = $1 AND status = 'pending'
         RETURNING *`,
        [jobId]
      );
      await client.query("COMMIT");
      return unlocked.rows;
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async markFailedOrDead(
    job: JobRow,
    errorMessage: string,
    timedOut: boolean,
    nextRunAt: Date | null,
    workerId: string,
    attemptNumber: number
  ): Promise<{ newStatus: "queued" | "dead"; updatedJob: JobRow } | null> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const exhausted = job.attempt_count >= job.max_attempts;
      const newStatus: "queued" | "dead" = exhausted ? "dead" : "queued";

      const res = await client.query<JobRow>(
        `UPDATE jobs
         SET status = $2,
             last_error = $3,
             worker_id = NULL,
             lease_expires_at = NULL,
             run_at = COALESCE($4, run_at),
             enqueued_at = NULL,
             completed_at = CASE WHEN $2 = 'dead' THEN NOW() ELSE NULL END,
             updated_at = NOW()
         WHERE id = $1 AND status = 'running' AND worker_id = $5 AND attempt_count = $6
         RETURNING *`,
        [job.id, newStatus, errorMessage.slice(0, 2000), nextRunAt?.toISOString() ?? null, workerId, attemptNumber]
      );
      if ((res.rowCount ?? 0) === 0) { await client.query("ROLLBACK"); return null; }

      await client.query(
        `UPDATE job_attempts
         SET status = $3,
             error = $4,
             finished_at = NOW()
         WHERE job_id = $1 AND attempt_number = $2`,
        [
          job.id,
          job.attempt_count,
          timedOut ? "timed_out" : "failed",
          errorMessage.slice(0, 2000),
        ]
      );

      await client.query("COMMIT");
      return { newStatus, updatedJob: res.rows[0] };
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  /**
   * Manual retry from Dead-Letter Queue (DLQ).
   */
  async retryDeadJob(jobId: string): Promise<JobRow | null> {
    const res = await this.pool.query<JobRow>(
      `UPDATE jobs
       SET status = 'queued',
           attempt_count = 0,
           last_error = NULL,
           worker_id = NULL,
           lease_expires_at = NULL,
           run_at = NOW(),
           enqueued_at = NULL,
           completed_at = NULL,
           updated_at = NOW()
       WHERE id = $1 AND status = 'dead'
       RETURNING *`,
      [jobId]
    );
    return res.rows[0] ?? null;
  }

  /**
   * Finds queued jobs whose Redis enqueue failed or was lost (e.g. Redis restart).
   */
  async findUnenqueuedJobs(limit = 100): Promise<JobRow[]> {
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs
       WHERE status = 'queued' AND enqueued_at IS NULL
       ORDER BY priority DESC, run_at ASC
       LIMIT $1`,
      [limit]
    );
    return res.rows;
  }

  async findQueuedJobs(limit = 500): Promise<JobRow[]> {
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs WHERE status = 'queued' AND run_at <= NOW()
       ORDER BY priority DESC, run_at ASC LIMIT $1`, [limit]
    );
    return res.rows;
  }

  /**
   * Finds running jobs whose worker lease expired (worker crashed mid-job).
   */
  async findExpiredRunningJobs(limit = 100): Promise<JobRow[]> {
    const res = await this.pool.query<JobRow>(
      `SELECT * FROM jobs
       WHERE status = 'running' AND lease_expires_at < NOW()
       ORDER BY lease_expires_at ASC
       LIMIT $1`,
      [limit]
    );
    return res.rows;
  }

  async recoverExpiredJob(
    jobId: string,
    reason = "worker lease expired (crash recovery)"
  ): Promise<JobRow | null> {
    const client: PoolClient = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const current = await client.query<JobRow>(
        `SELECT * FROM jobs WHERE id = $1 AND status = 'running' AND lease_expires_at < NOW() FOR UPDATE`,
        [jobId]
      );
      if ((current.rowCount ?? 0) === 0) {
        await client.query("ROLLBACK");
        return null;
      }
      const job = current.rows[0];
      const nextStatus: JobStatus =
        job.attempt_count >= job.max_attempts ? "dead" : "queued";

      const res = await client.query<JobRow>(
        `UPDATE jobs
         SET status = $2,
             last_error = $3,
             worker_id = NULL,
             lease_expires_at = NULL,
             run_at = NOW(),
             enqueued_at = NULL,
             completed_at = CASE WHEN $2 = 'dead' THEN NOW() ELSE NULL END,
             updated_at = NOW()
         WHERE id = $1
         RETURNING *`,
        [job.id, nextStatus, reason]
      );
      await client.query(
        `UPDATE job_attempts
         SET status = 'failed', error = $3, finished_at = NOW()
         WHERE job_id = $1 AND attempt_number = $2 AND status = 'running'`,
        [job.id, job.attempt_count, reason]
      );
      await client.query("COMMIT");
      return res.rows[0];
    } catch (err) {
      await client.query("ROLLBACK");
      throw err;
    } finally {
      client.release();
    }
  }

  async upsertWorkerHeartbeat(
    workerId: string,
    hostname: string,
    status: "active" | "draining" | "dead",
    currentJobId: string | null
  ): Promise<void> {
    await this.pool.query(
      `INSERT INTO workers (id, hostname, status, current_job_id, last_heartbeat_at)
       VALUES ($1, $2, $3, $4, NOW())
       ON CONFLICT (id) DO UPDATE
       SET status = EXCLUDED.status,
           current_job_id = EXCLUDED.current_job_id,
           last_heartbeat_at = NOW()`,
      [workerId, hostname, status, currentJobId]
    );
  }

  async markStaleWorkersDead(staleSeconds = 15): Promise<number> {
    const res = await this.pool.query(
      `UPDATE workers
       SET status = 'dead', current_job_id = NULL
       WHERE status = 'active'
         AND last_heartbeat_at < NOW() - ($1::text || ' seconds')::interval`,
      [staleSeconds]
    );
    return res.rowCount ?? 0;
  }

  async listWorkers(): Promise<WorkerRow[]> {
    const res = await this.pool.query<WorkerRow>(
      `SELECT * FROM workers ORDER BY last_heartbeat_at DESC LIMIT 100`
    );
    return res.rows;
  }
}
