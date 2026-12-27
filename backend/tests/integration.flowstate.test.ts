/**
 * Integration tests requiring live PostgreSQL and Redis instances.
 * Run via: npm --prefix backend run test:integration
 */
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { pool, runMigrations } from "../src/db.js";
import { JobsRepository } from "../src/jobs.repo.js";
import { RedisQueue } from "../src/queue.js";
import { Reconciler } from "../src/reconciler.js";
import { redis } from "../src/redis.js";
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
});
