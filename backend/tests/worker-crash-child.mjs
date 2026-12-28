import { pool } from "../dist/db.js";
import { handlers } from "../dist/handlers.js";
import { JobsRepository } from "../dist/jobs.repo.js";
import { RedisQueue } from "../dist/queue.js";
import { redis } from "../dist/redis.js";
import { Worker } from "../dist/worker.js";

handlers["crash.process"] = async () => {
  setTimeout(() => process.kill(process.pid, "SIGKILL"), 50);
  return new Promise(() => {});
};

const worker = new Worker(new JobsRepository(pool), new RedisQueue(redis), {
  workerId: process.env.WORKER_ID,
  concurrency: 1,
  pollMs: 50,
  heartbeatMs: 500,
  leaseMs: 2000,
});
await worker.start();
