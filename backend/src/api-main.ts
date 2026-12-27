import { config } from "./config.js";
import { pool, runMigrations } from "./db.js";
import { JobsRepository } from "./jobs.repo.js";
import { logger } from "./logger.js";
import { RedisQueue } from "./queue.js";
import { Reconciler } from "./reconciler.js";
import { redis } from "./redis.js";
import { createApp } from "./server.js";

async function main() {
  await runMigrations();

  const repo = new JobsRepository(pool);
  const queue = new RedisQueue(redis);

  // Seed default API key in PostgreSQL for convenience
  await repo.createApiKey("default-env-key", config.FLOWSTATE_API_KEY);

  const { server, wsHub } = createApp(repo, queue);

  const reconciler = new Reconciler(repo, queue);
  reconciler.start(config.RECONCILER_INTERVAL_MS);

  // Broadcast live snapshot every 1.5s to connected dashboard clients
  const broadcastTimer = setInterval(async () => {
    try {
      const [counts, queueDepth, workers, jobs] = await Promise.all([
        repo.getStatusCounts(),
        queue.getDepth().catch(() => ({
          high: 0,
          normal: 0,
          low: 0,
          delayed: 0,
          processing: 0,
          dlq: 0,
          totalReady: 0,
        })),
        repo.listWorkers(),
        repo.listJobs(undefined, 50),
      ]);
      wsHub.broadcast("snapshot", { counts, queueDepth, workers, jobs });
    } catch (err) {
      logger.debug("ws snapshot broadcast failed", { err: (err as Error).message });
    }
  }, 1500);

  server.listen(config.PORT, () => {
    logger.info("flowstate api listening", { port: config.PORT });
  });

  const shutdown = async (signal: string) => {
    logger.info("api shutting down", { signal });
    clearInterval(broadcastTimer);
    reconciler.stop();
    wsHub.close();
    server.close();
    await pool.end().catch(() => {});
    redis.disconnect();
    process.exit(0);
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));
}

main().catch((err) => {
  logger.error("api fatal startup error", { err: (err as Error).message });
  process.exit(1);
});
