import { Redis } from "ioredis";
import { config } from "./config.js";
import { logger } from "./logger.js";
import {
  CLAIM_JOB_LUA,
  PROMOTE_DELAYED_LUA,
  REQUEUE_EXPIRED_LUA,
} from "./lua/scripts.js";

export type FlowStateRedis = Redis & {
  fsClaimJob(
    q2: string,
    q1: string,
    q0: string,
    processing: string,
    priorities: string,
    leaseExpiresAtMs: number
  ): Promise<string | null>;
  fsPromoteDelayed(
    delayed: string,
    priorities: string,
    q0: string,
    q1: string,
    q2: string,
    nowMs: number,
    batchSize: number
  ): Promise<string[]>;
  fsPopExpiredLeases(
    processing: string,
    priorities: string,
    q0: string,
    q1: string,
    q2: string,
    nowMs: number,
    batchSize: number
  ): Promise<string[]>;
};

export function createRedisClient(url: string = config.REDIS_URL): FlowStateRedis {
  const client = new Redis(url, {
    maxRetriesPerRequest: 2,
    enableReadyCheck: true,
    retryStrategy: (times: number) => Math.min(times * 200, 3000),
  }) as FlowStateRedis;

  client.defineCommand("fsClaimJob", {
    numberOfKeys: 5,
    lua: CLAIM_JOB_LUA,
  });

  client.defineCommand("fsPromoteDelayed", {
    numberOfKeys: 5,
    lua: PROMOTE_DELAYED_LUA,
  });

  client.defineCommand("fsPopExpiredLeases", {
    numberOfKeys: 5,
    lua: REQUEUE_EXPIRED_LUA,
  });

  client.on("error", (err: Error) => {
    logger.warn("redis error", { err: err.message });
  });

  return client;
}

export const redis = createRedisClient();
