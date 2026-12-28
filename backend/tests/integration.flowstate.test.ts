/**
 * Integration tests requiring live PostgreSQL and Redis instances.
 * Run via: npm --prefix backend run test:integration
 */
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import { pool, runMigrations } from "../src/db.js";
import { JobsRepository } from "../src/jobs.repo.js";
import { QUEUE_KEYS, RedisQueue } from "../src/queue.js";
import { Reconciler } from "../src/reconciler.js";
import { createRedisClient, redis } from "../src/redis.js";
import { Worker } from "../src/worker.js";

function sleep(ms: number) {
  return new Promise((r) => setTimeout(r, ms));
}

describe("FlowState integration (PostgreSQL + Redis)", () => {
  const repo = new JobsRepository(pool);
  const queue = new RedisQueue(redis);
  const reconciler = new Reconciler(repo, queue);

  before(async () => {
    await runMigrations();
  });

  after(async () => {
    reconciler.stop();
    await pool.end();
    redis.disconnect();
  });

  it("deduplicates jobs by idempotencyKey", async () => {
    const key = `idem-${Date.now()}`;
    const first = await repo.createJob({
      type: "echo",
      payload: { step: 1 },
      priority: 1,
      timeoutMs: 5000,
      maxAttempts: 3,
      idempotencyKey: key,
    });
    const second = await repo.createJob({
      type: "echo",
      payload: { step: 2 },
      priority: 1,
      timeoutMs: 5000,
      maxAttempts: 3,
      idempotencyKey: key,
    });
    assert.equal(first.deduplicated, false);
    assert.equal(second.deduplicated, true);
    assert.equal(first.job.id, second.job.id);
  });

  it("recovers a job when PostgreSQL write succeeds but Redis enqueue was skipped", async () => {
    const { job } = await repo.createJob({
      type: "echo",
      payload: { recovered: true },
      priority: 2,
      timeoutMs: 5000,
      maxAttempts: 3,
    });
    // Simulate Redis failure: we do NOT call queue.enqueue()
    const stats = await reconciler.runOnce();
    assert.ok(stats.reenqueuedMissing >= 1);

    const updated = await repo.getJobById(job.id);
    assert.ok(updated?.enqueued_at !== null);
  });

  it("runs a child workflow job only after its parent succeeds", async () => {
    const worker = new Worker(repo, queue, {
      workerId: "it-workflow-worker",
      concurrency: 1,
      pollMs: 50,
      heartbeatMs: 1000,
      leaseMs: 5000,
    });
    await worker.start();
    try {
      const { job: parent } = await repo.createJob({
        type: "workflow.step",
        payload: { step: "parent", ms: 200 },
        priority: 2,
        timeoutMs: 5000,
        maxAttempts: 2,
      });
      const { job: child } = await repo.createJob({
        type: "workflow.step",
        payload: { step: "child", ms: 50 },
        priority: 2,
        timeoutMs: 5000,
        maxAttempts: 2,
        parentJobId: parent.id,
      });
      assert.equal(child.status, "pending");

      await queue.enqueue(parent.id, parent.priority, parent.run_at.getTime());
      await repo.markEnqueued(parent.id);

      let childFinal = await repo.getJobById(child.id);
      const deadline = Date.now() + 5000;
      while (childFinal?.status !== "succeeded" && Date.now() < deadline) {
        await sleep(100);
        childFinal = await repo.getJobById(child.id);
      }
      assert.equal(childFinal?.status, "succeeded");
    } finally {
      await worker.stop(2000);
    }
  });

  it("recovers a job after a simulated worker crash mid-job", async () => {
    const { job } = await repo.createJob({
      type: "echo",
      payload: { crashTest: true },
      priority: 2,
      timeoutMs: 5000,
      maxAttempts: 3,
    });
    // Simulate a worker claiming the job with a very short lease and crashing without ack
    const claimed = await repo.markRunning(job.id, "crashed-worker", 100);
    assert.equal(claimed?.status, "running");

    await sleep(200);
    const stats = await reconciler.runOnce();
    assert.ok(stats.recoveredExpired >= 1);

    const recovered = await repo.getJobById(job.id);
    assert.equal(recovered?.status, "queued");
    assert.equal(recovered?.worker_id, null);
  });

  it("renews both leases for two concurrent jobs longer than their lease", async () => {
    const worker = new Worker(repo, queue, { workerId: `it-concurrent-${Date.now()}`, concurrency: 2,
      pollMs: 50, heartbeatMs: 100, leaseMs: 500 });
    await worker.start();
    try {
      const jobs = await Promise.all([1, 2].map((n) => repo.createJob({ type: "sleep",
        payload: { ms: 1400 }, priority: 2, timeoutMs: 5000, maxAttempts: 2 })));
      for (const { job } of jobs) { await queue.enqueue(job.id, job.priority, Date.now()); await repo.markEnqueued(job.id); }
      await sleep(800);
      for (const { job } of jobs) {
        const active = await repo.getJobById(job.id);
        assert.equal(active?.status, "running");
        assert.ok(active?.lease_expires_at && active.lease_expires_at.getTime() > Date.now());
      }
      for (const { job } of jobs) {
        let current = await repo.getJobById(job.id);
        const deadline = Date.now() + 3000;
        while (current?.status !== "succeeded" && Date.now() < deadline) { await sleep(50); current = await repo.getJobById(job.id); }
        assert.equal(current?.status, "succeeded");
      }
    } finally { await worker.stop(2000); }
  });

  it("recovers after killing a real worker process mid-job", async () => {
    const { job } = await repo.createJob({ type: "crash.process", payload: {}, priority: 2,
      timeoutMs: 20000, maxAttempts: 3 });
    const isolatedRedisUrl = new URL(process.env.REDIS_URL ?? "redis://localhost:6379");
    isolatedRedisUrl.pathname = "/15";
    const crashRedis = createRedisClient(isolatedRedisUrl.toString());
    const crashQueue = new RedisQueue(crashRedis);
    await crashRedis.flushdb();
    await crashQueue.enqueue(job.id, job.priority, Date.now()); await repo.markEnqueued(job.id);
    const child = spawn(process.execPath, [fileURLToPath(new URL("./worker-crash-child.mjs", import.meta.url))], {
      cwd: process.cwd(), env: { ...process.env, REDIS_URL: isolatedRedisUrl.toString(), WORKER_ID: `it-killed-${Date.now()}` },
      stdio: "ignore",
    });
    const childExit = new Promise<void>((resolve) => child.once("exit", () => resolve()));
    try {
      const deadline = Date.now() + 8000;
      let running = await repo.getJobById(job.id);
      while (running?.status !== "running" && Date.now() < deadline) { await sleep(50); running = await repo.getJobById(job.id); }
      assert.equal(running?.status, "running");
      child.kill("SIGKILL");
      await childExit;
      let recovered = await repo.getJobById(job.id);
      const recoverDeadline = Date.now() + 5000;
      while (recovered?.status === "running" && Date.now() < recoverDeadline) {
        await sleep(150);
        await reconciler.runOnce();
        recovered = await repo.getJobById(job.id);
      }
      assert.notEqual(recovered?.status, "running");
      const attempts = await repo.getJobAttempts(job.id);
      assert.ok(attempts.some((attempt) => attempt.attempt_number === 1 && attempt.status === "failed"));
    } finally {
      if (child.exitCode === null) {
        child.kill("SIGKILL");
      }
      await crashRedis.flushdb();
      crashRedis.disconnect();
    }
  });

  it("recovers queued jobs with stale enqueued_at after Redis data loss", async () => {
    const { job } = await repo.createJob({ type: "echo", payload: {}, priority: 1, timeoutMs: 5000, maxAttempts: 2 });
    await queue.enqueue(job.id, job.priority, Date.now()); await repo.markEnqueued(job.id);
    await redis.flushdb();
    const stats = await reconciler.runOnce();
    assert.ok(stats.reenqueuedMissing >= 1);
    const present = await Promise.all([QUEUE_KEYS.p0, QUEUE_KEYS.p1, QUEUE_KEYS.p2].map((key) => redis.lpos(key, job.id)));
    assert.ok(present.some((index) => index !== null));
  });

  it("re-enqueues a claim whose worker died before PostgreSQL marked it running", async () => {
    const isolatedRedisUrl = new URL(process.env.REDIS_URL ?? "redis://localhost:6379");
    isolatedRedisUrl.pathname = "/14";
    const isolatedRedis = createRedisClient(isolatedRedisUrl.toString());
    const isolatedQueue = new RedisQueue(isolatedRedis);
    const isolatedReconciler = new Reconciler(repo, isolatedQueue);
    await isolatedRedis.flushdb();
    const { job } = await repo.createJob({ type: "echo", payload: {}, priority: 2, timeoutMs: 5000, maxAttempts: 2 });
    try {
      await isolatedQueue.enqueue(job.id, job.priority, Date.now()); await repo.markEnqueued(job.id);
      assert.equal(await isolatedQueue.claim(100), job.id);
      await sleep(150);
      await isolatedReconciler.runOnce();
      await isolatedReconciler.runOnce();
      const current = await repo.getJobById(job.id);
      assert.equal(current?.status, "queued");
      assert.ok(await isolatedRedis.lpos(QUEUE_KEYS.p2, job.id) !== null);
    } finally {
      await isolatedRedis.flushdb();
      isolatedRedis.disconnect();
    }
  });

  it("does not complete a job when worker or attempt ownership does not match", async () => {
    await redis.flushdb();
    const { job } = await repo.createJob({ type: "echo", payload: {}, priority: 1, timeoutMs: 5000, maxAttempts: 2 });
    await queue.enqueue(job.id, job.priority, Date.now());
    assert.equal(await queue.claim(5000), job.id);
    const running = await repo.markRunning(job.id, "owner-a", 5000);
    assert.ok(running);
    const { job: child } = await repo.createJob({ type: "echo", payload: {}, priority: 1, timeoutMs: 5000,
      maxAttempts: 2, parentJobId: job.id });
    assert.equal(child.status, "pending");
    const wrongOwner = await repo.markSucceeded(job.id, running!.attempt_count, "owner-b", { ok: true });
    assert.equal(wrongOwner, null);
    const wrongAttempt = await repo.markFailedOrDead(running!, "oops", false, null, "owner-a", running!.attempt_count + 1);
    assert.equal(wrongAttempt, null);
    assert.equal((await repo.getJobById(job.id))?.status, "running");
    assert.equal((await repo.getJobById(child.id))?.status, "pending");
    assert.ok(await redis.zscore(QUEUE_KEYS.processing, job.id));
  });

  it("does not leave a child pending when its parent succeeds during child insertion", async () => {
    await pool.query(`CREATE OR REPLACE FUNCTION flowstate_test_delay_child_insert() RETURNS trigger AS $$
      BEGIN IF NEW.parent_job_id IS NOT NULL THEN PERFORM pg_sleep(0.5); END IF; RETURN NEW; END;
      $$ LANGUAGE plpgsql`);
    await pool.query(`CREATE TRIGGER flowstate_test_delay_child BEFORE INSERT ON jobs
      FOR EACH ROW EXECUTE FUNCTION flowstate_test_delay_child_insert()`);
    try {
      const { job: parent } = await repo.createJob({ type: "echo", payload: {}, priority: 2, timeoutMs: 5000, maxAttempts: 2 });
      await queue.enqueue(parent.id, parent.priority, Date.now());
      const running = await repo.markRunning(parent.id, "race-parent-worker", 5000);
      assert.ok(running);
      const childPromise = repo.createJob({ type: "echo", payload: {}, priority: 2, timeoutMs: 5000,
        maxAttempts: 2, parentJobId: parent.id });
      await sleep(100);
      const succeeded = await repo.markSucceeded(parent.id, running!.attempt_count, "race-parent-worker", { ok: true });
      assert.ok(succeeded);
      const { job: child } = await childPromise;
      const finalChild = await repo.getJobById(child.id);
      assert.equal(finalChild?.status, "queued");
    } finally {
      await pool.query("DROP TRIGGER IF EXISTS flowstate_test_delay_child ON jobs");
      await pool.query("DROP FUNCTION IF EXISTS flowstate_test_delay_child_insert()");
    }
  });
});
