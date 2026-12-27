import http from "k6/http";
import { check, sleep } from "k6";

/**
 * FlowState k6 load test script.
 * Usage:
 *   k6 run -e API_URL=http://localhost:4000 -e API_KEY=fs_dev_local_key_change_me load-tests/jobs-load.js
 */
export const options = {
  stages: [
    { duration: "15s", target: 10 },
    { duration: "30s", target: 25 },
    { duration: "15s", target: 0 },
  ],
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<250"],
  },
};

const API_URL = __ENV.API_URL || "http://localhost:4000";
const API_KEY = __ENV.API_KEY || "fs_dev_local_key_change_me";

export default function () {
  const payload = JSON.stringify({
    type: "echo",
    priority: Math.floor(Math.random() * 3),
    payload: { vu: __VU, iter: __ITER },
  });

  const res = http.post(`${API_URL}/api/jobs`, payload, {
    headers: {
      "Content-Type": "application/json",
      "x-api-key": API_KEY,
    },
  });

  check(res, {
    "status is 202 or 200": (r) => r.status === 202 || r.status === 200,
    "returns job id": (r) => Boolean(r.json("job.id")),
  });

  sleep(0.1);
}
