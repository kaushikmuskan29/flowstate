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

  async ensureEnqueued(jobId: string, priority: number, runAtMs: number): Promise<boolean> {
    const script = `
      for i = 1, 3 do if redis.call('LPOS', KEYS[i], ARGV[1]) then return 0 end end
      if redis.call('ZSCORE', KEYS[4], ARGV[1]) or redis.call('ZSCORE', KEYS[5], ARGV[1]) then return 0 end
      redis.call('HSET', KEYS[6], ARGV[1], ARGV[2])
      if tonumber(ARGV[3]) > tonumber(ARGV[4]) + 50 then redis.call('ZADD', KEYS[4], ARGV[3], ARGV[1])
      else redis.call('RPUSH', KEYS[tonumber(ARGV[2]) == 2 and 3 or (tonumber(ARGV[2]) == 0 and 1 or 2)], ARGV[1]) end
      return 1
    `;
    const added = await this.client.eval(script, 6, QUEUE_KEYS.p0, QUEUE_KEYS.p1, QUEUE_KEYS.p2,
      QUEUE_KEYS.delayed, QUEUE_KEYS.processing, QUEUE_KEYS.priorities,
      jobId, String(priority), String(runAtMs), String(Date.now()));
    return Number(added) === 1;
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
