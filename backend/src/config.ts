import { z } from "zod";
import os from "node:os";

const envSchema = z.object({
  NODE_ENV: z.enum(["development", "test", "production"]).default("development"),
  PORT: z.coerce.number().int().positive().default(4000),
  LOG_LEVEL: z.enum(["debug", "info", "warn", "error"]).default("info"),
  FLOWSTATE_API_KEY: z.string().min(8).default("fs_dev_local_key_change_me"),
  DATABASE_URL: z
    .string()
    .min(1)
    .default("postgres://flowstate:flowstate@localhost:5432/flowstate"),
  REDIS_URL: z.string().min(1).default("redis://localhost:6379"),
  WORKER_ID: z
    .string()
    .min(1)
    .default(`${os.hostname()}-${process.pid}`),
  WORKER_CONCURRENCY: z.coerce.number().int().min(1).max(32).default(2),
  WORKER_POLL_MS: z.coerce.number().int().min(50).max(10000).default(250),
  WORKER_HEARTBEAT_MS: z.coerce.number().int().min(500).max(30000).default(3000),
  WORKER_LEASE_MS: z.coerce.number().int().min(2000).max(300000).default(15000),
  RECONCILER_INTERVAL_MS: z.coerce.number().int().min(500).max(60000).default(2000),
  BACKOFF_BASE_MS: z.coerce.number().int().min(100).max(60000).default(1000),
  BACKOFF_MAX_MS: z.coerce.number().int().min(1000).max(300000).default(30000),
});

export type AppConfig = z.infer<typeof envSchema>;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  return envSchema.parse(env);
}

export const config = loadConfig();
