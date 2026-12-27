import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createJobSchema, listJobsQuerySchema } from "../src/validation.js";
import { hashApiKey } from "../src/jobs.repo.js";

describe("createJobSchema", () => {
  it("accepts a valid job payload and applies defaults", () => {
    const parsed = createJobSchema.parse({ type: "email.send" });
    assert.equal(parsed.type, "email.send");
    assert.equal(parsed.priority, 1);
    assert.equal(parsed.maxAttempts, 3);
    assert.equal(parsed.timeoutMs, 30000);
    assert.deepEqual(parsed.payload, {});
  });

  it("rejects invalid job types and out-of-range priorities", () => {
    assert.equal(createJobSchema.safeParse({ type: "bad type!" }).success, false);
    assert.equal(createJobSchema.safeParse({ type: "ok", priority: 5 }).success, false);
    assert.equal(
      createJobSchema.safeParse({ type: "ok", parentJobId: "not-a-uuid" }).success,
      false
    );
  });
});

describe("listJobsQuerySchema", () => {
  it("coerces limit and validates status enum", () => {
    const parsed = listJobsQuerySchema.parse({ status: "dead", limit: "25" });
    assert.equal(parsed.status, "dead");
    assert.equal(parsed.limit, 25);
    assert.equal(listJobsQuerySchema.safeParse({ status: "unknown" }).success, false);
  });
});

describe("hashApiKey", () => {
  it("produces deterministic SHA-256 hex hashes", () => {
    const h1 = hashApiKey("fs_test_key");
    const h2 = hashApiKey("fs_test_key");
    assert.equal(h1, h2);
    assert.equal(h1.length, 64);
    assert.notEqual(h1, "fs_test_key");
  });
});
