import { pool, runMigrations } from "./db.js";
import { JobsRepository } from "./jobs.repo.js";
import { logger } from "./logger.js";
import { RedisQueue } from "./queue.js";
import { redis } from "./redis.js";
import { Worker } from "./worker.js";

async function main() {
  await runMigrations();

  const repo = new JobsRepository(pool);
  const queue = new RedisQueue(redis);
  const worker = new Worker(repo, queue);

  await worker.start();

  const shutdown = async (signal: string) => {
    logger.info("worker received signal", { signal });
    await worker.stop(10_000);
    await pool.end().catch(() => {});
    redis.disconnect();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((err) => {
  logger.error("worker fatal startup error", { err: (err as Error).message });
  process.exit(1);
});
