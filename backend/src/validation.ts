import { z } from "zod";

export const createJobSchema = z.object({
  type: z
    .string()
    .trim()
    .min(1, "type is required")
    .max(100, "type too long")
    .regex(/^[a-zA-Z0-9._-]+$/, "type must contain only alphanumeric, dot, underscore, or hyphen"),
  payload: z.record(z.unknown()).default({}),
  priority: z.number().int().min(0).max(2).default(1),
  delayMs: z.number().int().min(0).max(86_400_000).optional(),
  runAt: z.string().datetime().optional(),
  timeoutMs: z.number().int().min(100).max(600_000).default(30_000),
  maxAttempts: z.number().int().min(1).max(20).default(3),
  idempotencyKey: z.string().trim().min(1).max(200).optional(),
  parentJobId: z.string().uuid().optional(),
});

export type CreateJobInput = z.infer<typeof createJobSchema>;

export const listJobsQuerySchema = z.object({
  status: z
    .enum(["pending", "queued", "running", "succeeded", "failed", "dead"])
    .optional(),
  limit: z.coerce.number().int().min(1).max(200).default(50),
});
