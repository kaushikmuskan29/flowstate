import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { computeBackoffMs } from "../src/backoff.js";

describe("computeBackoffMs", () => {
  it("scales exponentially with full jitter when randomFn = 1", () => {
    const r = () => 0.999999;
    assert.equal(computeBackoffMs(1, 1000, 30000, r), 999);
    assert.equal(computeBackoffMs(2, 1000, 30000, r), 1999);
    assert.equal(computeBackoffMs(3, 1000, 30000, r), 3999);
  });

  it("caps at maxMs", () => {
    const r = () => 0.999999;
    assert.equal(computeBackoffMs(10, 1000, 5000, r), 4999);
  });

  it("enforces a minimum floor of 50ms even when jitter is 0", () => {
    assert.equal(computeBackoffMs(1, 1000, 30000, () => 0), 50);
  });
});
