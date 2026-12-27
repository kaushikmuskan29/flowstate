import http from "node:http";
import express, { type Request, type Response, type NextFunction } from "express";
import cors from "cors";
import { config } from "./config.js";
import { JobsRepository } from "./jobs.repo.js";
import { logger } from "./logger.js";
import { RedisQueue } from "./queue.js";
import { createJobSchema, listJobsQuerySchema } from "./validation.js";
import { WsHub } from "./ws.js";

export function createApp(repo: JobsRepository, queue: RedisQueue) {
  const app = express();
  app.use(cors());
  app.use(express.json({ limit: "256kb" }));

  // Simple request logger
  app.use((req, res, next) => {
    const start = Date.now();
    res.on("finish", () => {
      logger.debug("http request", {
        method: req.method,
        path: req.path,
        status: res.statusCode,
        ms: Date.now() - start,
      });
    });
    next();
  });

  // Public health check
  app.get("/health", async (_req, res) => {
    try {
      await repo.getStatusCounts();
      const depth = await queue.getDepth();
      res.json({ status: "ok", queue: depth });
    } catch (err) {
      res.status(503).json({ status: "degraded", error: (err as Error).message });
    }
  });

  // API-key auth middleware
  const requireApiKey = async (req: Request, res: Response, next: NextFunction) => {
    const headerKey =
      req.header("x-api-key") ??
      req.header("authorization")?.replace(/^Bearer\s+/i, "").trim();

    if (!headerKey) {
      res.status(401).json({ error: "Missing API key (use x-api-key header)" });
      return;
    }

    if (headerKey === config.FLOWSTATE_API_KEY) {
      next();
      return;
    }

    try {
      const valid = await repo.isValidApiKey(headerKey);
      if (!valid) {
        res.status(401).json({ error: "Invalid API key" });
        return;
      }
      next();
    } catch (err) {
      next(err);
    }
  };

  app.use("/api", requireApiKey);

  // Create a job (supports priority, delay, idempotencyKey, parentJobId workflow)
  app.post("/api/jobs", async (req, res, next) => {
    try {
      const parsed = createJobSchema.safeParse(req.body);
      if (!parsed.success) {
        res.status(400).json({
          error: "Validation failed",
          details: parsed.error.flatten(),
        });
        return;
      }

      const { job, deduplicated } = await repo.createJob(parsed.data);

      // If newly created and ready to dispatch (no unfinished parent), push to Redis.
      // If Redis fails, we still return 202 because PostgreSQL persisted the job
      // and the reconciler will automatically enqueue it.
      let dispatchStatus: "enqueued" | "deferred_to_reconciler" | "waiting_on_parent" | "deduplicated" =
        deduplicated ? "deduplicated" : job.status === "pending" ? "waiting_on_parent" : "enqueued";

      if (!deduplicated && job.status === "queued") {
        try {
          await queue.enqueue(job.id, job.priority, job.run_at.getTime());
          await repo.markEnqueued(job.id);
        } catch (err) {
          dispatchStatus = "deferred_to_reconciler";
          logger.warn("redis enqueue failed after postgres commit; reconciler will recover", {
            jobId: job.id,
            err: (err as Error).message,
          });
        }
      }

      res.status(deduplicated ? 200 : 202).json({
        job,
        deduplicated,
        dispatchStatus,
      });
    } catch (err) {
      const message = (err as Error).message;
      if (message.includes("Parent job") && message.includes("not found")) {
        res.status(404).json({ error: message });
        return;
      }
      next(err);
    }
  });

  // List jobs
  app.get("/api/jobs", async (req, res, next) => {
    try {
      const parsed = listJobsQuerySchema.safeParse(req.query);
      if (!parsed.success) {
        res.status(400).json({ error: "Invalid query", details: parsed.error.flatten() });
        return;
      }
      const jobs = await repo.listJobs(parsed.data.status, parsed.data.limit);
      res.json({ jobs });
    } catch (err) {
      next(err);
    }
  });

  // Get single job with attempts and children
  app.get("/api/jobs/:id", async (req, res, next) => {
    try {
      const id = String(req.params.id);
      const job = await repo.getJobById(id);
      if (!job) {
        res.status(404).json({ error: "Job not found" });
        return;
      }
      const [attempts, children] = await Promise.all([
        repo.getJobAttempts(id),
        repo.getChildJobs(id),
      ]);
      res.json({ job, attempts, children });
    } catch (err) {
      next(err);
    }
  });

  // Dead-letter queue list
  app.get("/api/dlq", async (_req, res, next) => {
    try {
      const jobs = await repo.listJobs("dead", 100);
      res.json({ jobs });
    } catch (err) {
      next(err);
    }
  });

  // Manual retry from DLQ
  app.post("/api/jobs/:id/retry", async (req, res, next) => {
    try {
      const id = String(req.params.id);
      const retried = await repo.retryDeadJob(id);
      if (!retried) {
        res.status(404).json({ error: "Dead job not found" });
        return;
      }
      try {
        await queue.enqueue(retried.id, retried.priority, retried.run_at.getTime());
        await repo.markEnqueued(retried.id);
      } catch (err) {
        logger.warn("manual retry redis enqueue failed; reconciler will recover", {
          jobId: retried.id,
          err: (err as Error).message,
        });
      }
      res.json({ job: retried });
    } catch (err) {
      next(err);
    }
  });

  // Workers list
  app.get("/api/workers", async (_req, res, next) => {
    try {
      const workers = await repo.listWorkers();
      res.json({ workers });
    } catch (err) {
      next(err);
    }
  });

  // Live overview stats
  app.get("/api/stats", async (_req, res, next) => {
    try {
      const [counts, queueDepth, workers] = await Promise.all([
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
      ]);
      res.json({ counts, queueDepth, workers });
    } catch (err) {
      next(err);
    }
  });

  // Error handler
  app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
    logger.error("unhandled http error", { err: err.message });
    res.status(500).json({ error: "Internal server error" });
  });

  const server = http.createServer(app);
  const wsHub = new WsHub(server, "/ws");

  return { app, server, wsHub };
}
