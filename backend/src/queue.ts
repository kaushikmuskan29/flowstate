import { FlowStateRedis } from "./redis.js";

export const QUEUE_KEYS = {
  p0: "fs:queue:0",
  p1: "fs:queue:1",
  p2: "fs:queue:2",
  delayed: "fs:delayed",
  processing: "fs:processing",
  priorities: "fs:priorities",
  dlq: "fs:dlq",
} as const;

export function queueKeyForPriority(priority: number): string {
  if (priority === 2) return QUEUE_KEYS.p2;
  if (priority === 0) return QUEUE_KEYS.p0;
  return QUEUE_KEYS.p1;
}

export interface QueueDepth {
  high: number;
  normal: number;
  low: number;
  delayed: number;
  processing: number;
  dlq: number;
  totalReady: number;
}

export class RedisQueue {
  constructor(private readonly client: FlowStateRedis) {}

  async enqueue(jobId: string, priority: number, runAtMs: number): Promise<void> {
    const now = Date.now();
    const pipe = this.client.pipeline();
    pipe.hset(QUEUE_KEYS.priorities, jobId, String(priority));
    if (runAtMs > now + 50) {
      pipe.zadd(QUEUE_KEYS.delayed, runAtMs, jobId);
    } else {
      pipe.rpush(queueKeyForPriority(priority), jobId);
    }
    const results = await pipe.exec();
    if (!results) {
      throw new Error("Redis pipeline returned null");
    }
    for (const [err] of results) {
      if (err) throw err;
    }
  }

  async claim(leaseMs: number): Promise<string | null> {
    const leaseExpiresAt = Date.now() + leaseMs;
    return this.client.fsClaimJob(
      QUEUE_KEYS.p2,
      QUEUE_KEYS.p1,
      QUEUE_KEYS.p0,
      QUEUE_KEYS.processing,
      QUEUE_KEYS.priorities,
      leaseExpiresAt
    );
  }

  async extendLease(jobId: string, leaseMs: number): Promise<void> {
    const leaseExpiresAt = Date.now() + leaseMs;
    await this.client.zadd(QUEUE_KEYS.processing, leaseExpiresAt, jobId);
  }

  async ack(jobId: string): Promise<void> {
    const pipe = this.client.pipeline();
    pipe.zrem(QUEUE_KEYS.processing, jobId);
    pipe.hdel(QUEUE_KEYS.priorities, jobId);
    await pipe.exec();
  }

  async releaseToQueue(jobId: string, priority: number): Promise<void> {
    const pipe = this.client.pipeline();
    pipe.zrem(QUEUE_KEYS.processing, jobId);
    pipe.hset(QUEUE_KEYS.priorities, jobId, String(priority));
    pipe.rpush(queueKeyForPriority(priority), jobId);
    await pipe.exec();
  }

  async pushToDlq(jobId: string): Promise<void> {
    const pipe = this.client.pipeline();
    pipe.zrem(QUEUE_KEYS.processing, jobId);
    pipe.hdel(QUEUE_KEYS.priorities, jobId);
    pipe.rpush(QUEUE_KEYS.dlq, jobId);
    await pipe.exec();
  }

  async promoteDelayed(batchSize = 100): Promise<string[]> {
    return this.client.fsPromoteDelayed(
      QUEUE_KEYS.delayed,
      QUEUE_KEYS.priorities,
      QUEUE_KEYS.p0,
      QUEUE_KEYS.p1,
      QUEUE_KEYS.p2,
      Date.now(),
      batchSize
    );
  }

  async popExpiredLeases(batchSize = 100): Promise<string[]> {
    return this.client.fsPopExpiredLeases(
      QUEUE_KEYS.processing,
      QUEUE_KEYS.priorities,
      QUEUE_KEYS.p0,
      QUEUE_KEYS.p1,
      QUEUE_KEYS.p2,
      Date.now(),
      batchSize
    );
  }

  async getDepth(): Promise<QueueDepth> {
    const [high, normal, low, delayed, processing, dlq] = await Promise.all([
      this.client.llen(QUEUE_KEYS.p2),
      this.client.llen(QUEUE_KEYS.p1),
      this.client.llen(QUEUE_KEYS.p0),
      this.client.zcard(QUEUE_KEYS.delayed),
      this.client.zcard(QUEUE_KEYS.processing),
      this.client.llen(QUEUE_KEYS.dlq),
    ]);
    return {
      high,
      normal,
      low,
      delayed,
      processing,
      dlq,
      totalReady: high + normal + low,
    };
  }
}
