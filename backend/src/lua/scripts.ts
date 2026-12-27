/**
 * Atomic Lua scripts executed inside Redis.
 * Because Redis is single-threaded, each script runs without interleaving,
 * guaranteeing that two workers can never claim the same job.
 */

/**
 * CLAIM_JOB_LUA
 * KEYS: [1] queue_p2, [2] queue_p1, [3] queue_p0, [4] processing_zset, [5] priority_hash
 * ARGV: [1] lease_expires_at_ms
 *
 * Checks high (2) -> normal (1) -> low (0) priority queues, pops one job ID,
 * and inserts it into the processing sorted set with its lease expiration score.
 * Returns jobId or nil.
 */
export const CLAIM_JOB_LUA = `
for i = 1, 3 do
  local jobId = redis.call('LPOP', KEYS[i])
  if jobId then
    redis.call('ZADD', KEYS[4], ARGV[1], jobId)
    return jobId
  end
end
return nil
`;

/**
 * PROMOTE_DELAYED_LUA
 * KEYS: [1] delayed_zset, [2] priority_hash, [3] queue_p0, [4] queue_p1, [5] queue_p2
 * ARGV: [1] now_ms, [2] batch_size
 *
 * Atomically moves due delayed jobs into their corresponding priority queue.
 * Returns array of promoted job IDs.
 */
export const PROMOTE_DELAYED_LUA = `
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local promoted = {}
for _, jobId in ipairs(due) do
  redis.call('ZREM', KEYS[1], jobId)
  local p = redis.call('HGET', KEYS[2], jobId)
  local target = KEYS[4]
  if p == '0' then
    target = KEYS[3]
  elseif p == '2' then
    target = KEYS[5]
  end
  redis.call('RPUSH', target, jobId)
  table.insert(promoted, jobId)
end
return promoted
`;

/**
 * REQUEUE_EXPIRED_LUA
 * KEYS: [1] processing_zset, [2] priority_hash, [3] queue_p0, [4] queue_p1, [5] queue_p2
 * ARGV: [1] now_ms, [2] batch_size
 *
 * Removes jobs whose lease expired from the processing set.
 * Returns the list of expired job IDs so the caller can decide in PostgreSQL
 * whether to requeue or move to DLQ.
 */
export const REQUEUE_EXPIRED_LUA = `
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, jobId in ipairs(expired) do
  redis.call('ZREM', KEYS[1], jobId)
end
return expired
`;
