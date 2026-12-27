import { useEffect, useState, useCallback, FormEvent } from "react";

const API_URL = import.meta.env.VITE_API_URL ?? "http://localhost:4000";
const WS_URL = import.meta.env.VITE_WS_URL ?? "ws://localhost:4000/ws";

interface Job {
  id: string;
  type: string;
  status: string;
  priority: number;
  attempt_count: number;
  max_attempts: number;
  parent_job_id: string | null;
  worker_id: string | null;
  last_error: string | null;
  created_at: string;
}

interface WorkerInfo {
  id: string;
  hostname: string;
  status: string;
  current_job_id: string | null;
  last_heartbeat_at: string;
}

interface QueueDepth {
  high: number;
  normal: number;
  low: number;
  delayed: number;
  processing: number;
  dlq: number;
  totalReady: number;
}

interface Snapshot {
  counts: Record<string, number>;
  queueDepth: QueueDepth;
  workers: WorkerInfo[];
  jobs: Job[];
}

export default function App() {
  const [apiKey, setApiKey] = useState(
    () => localStorage.getItem("flowstate_api_key") ?? "fs_dev_local_key_change_me"
  );
  const [connected, setConnected] = useState(false);
  const [snapshot, setSnapshot] = useState<Snapshot>({
    counts: {},
    queueDepth: { high: 0, normal: 0, low: 0, delayed: 0, processing: 0, dlq: 0, totalReady: 0 },
    workers: [],
    jobs: [],
  });
  const [error, setError] = useState<string | null>(null);

  // Create job form
  const [jobType, setJobType] = useState("email.send");
  const [priority, setPriority] = useState(1);
  const [delayMs, setDelayMs] = useState(0);
  const [payloadText, setPayloadText] = useState('{"to":"dev@example.com"}');
  const [parentJobId, setParentJobId] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const fetchInitial = useCallback(async () => {
    try {
      const headers = { "x-api-key": apiKey };
      const [statsRes, jobsRes] = await Promise.all([
        fetch(`${API_URL}/api/stats`, { headers }),
        fetch(`${API_URL}/api/jobs?limit=50`, { headers }),
      ]);
      if (!statsRes.ok || !jobsRes.ok) {
        setError("API request failed — check API key and backend status.");
        return;
      }
      const stats = await statsRes.json();
      const jobsData = await jobsRes.json();
      setSnapshot({
        counts: stats.counts,
        queueDepth: stats.queueDepth,
        workers: stats.workers,
        jobs: jobsData.jobs,
      });
      setError(null);
    } catch {
      setError("Could not reach FlowState API.");
    }
  }, [apiKey]);

  useEffect(() => {
    localStorage.setItem("flowstate_api_key", apiKey);
    void fetchInitial();
  }, [apiKey, fetchInitial]);

  useEffect(() => {
    const ws = new WebSocket(WS_URL);
    ws.onopen = () => setConnected(true);
    ws.onclose = () => setConnected(false);
    ws.onerror = () => setConnected(false);
    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (msg.type === "snapshot" && msg.data) {
          setSnapshot(msg.data);
        }
      } catch {
        // ignore malformed frames
      }
    };
    return () => ws.close();
  }, []);

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setSubmitting(true);
    setError(null);
    try {
      const payload = JSON.parse(payloadText || "{}");
      const body: Record<string, unknown> = {
        type: jobType,
        priority: Number(priority),
        payload,
      };
      if (delayMs > 0) body.delayMs = Number(delayMs);
      if (parentJobId.trim()) body.parentJobId = parentJobId.trim();

      const res = await fetch(`${API_URL}/api/jobs`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "x-api-key": apiKey,
        },
        body: JSON.stringify(body),
      });
      if (!res.ok) {
        const errBody = await res.json().catch(() => ({}));
        setError(errBody.error ?? "Failed to create job");
        return;
      }
      await fetchInitial();
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setSubmitting(false);
    }
  };

  const handleRetry = async (jobId: string) => {
    setError(null);
    const res = await fetch(`${API_URL}/api/jobs/${jobId}/retry`, {
      method: "POST",
      headers: { "x-api-key": apiKey },
    });
    if (!res.ok) {
      setError("Failed to retry dead-letter job.");
      return;
    }
    await fetchInitial();
  };

  const { counts, queueDepth, workers, jobs } = snapshot;

  return (
    <div className="container">
      <div className="header">
        <div>
          <h1>FlowState</h1>
          <div className="subtitle">
            Distributed Job Scheduler &amp; Workflow Engine (PostgreSQL + Redis Lua)
          </div>
        </div>
        <div style={{ display: "flex", gap: 10, alignItems: "center", flexWrap: "wrap" }}>
          <input
            type="password"
            value={apiKey}
            onChange={(e) => setApiKey(e.target.value)}
            placeholder="API key"
            style={{ width: 220 }}
          />
          <span className={`pill ${connected ? "live" : "offline"}`}>
            {connected ? "● WS Live" : "● WS Offline"}
          </span>
        </div>
      </div>

      {error && <div className="error-text" style={{ marginBottom: 16 }}>{error}</div>}

      <div className="grid">
        <div className="card">
          <div className="card-label">Queued</div>
          <div className="card-value">{counts.queued ?? 0}</div>
        </div>
        <div className="card">
          <div className="card-label">Running</div>
          <div className="card-value">{counts.running ?? 0}</div>
        </div>
        <div className="card">
          <div className="card-label">Succeeded</div>
          <div className="card-value" style={{ color: "var(--ok)" }}>
            {counts.succeeded ?? 0}
          </div>
        </div>
        <div className="card">
          <div className="card-label">Pending (Workflow)</div>
          <div className="card-value" style={{ color: "var(--warn)" }}>
            {counts.pending ?? 0}
          </div>
        </div>
        <div className="card">
          <div className="card-label">Dead (DLQ)</div>
          <div className="card-value" style={{ color: "var(--err)" }}>
            {counts.dead ?? 0}
          </div>
        </div>
        <div className="card">
          <div className="card-label">Redis Ready / Delayed</div>
          <div className="card-value">
            {queueDepth.totalReady} / {queueDepth.delayed}
          </div>
        </div>
      </div>

      <div className="two-col">
        <div className="card">
          <h2 className="section-title">Submit Job</h2>
          <form onSubmit={handleSubmit}>
            <div className="form-row">
              <label style={{ display: "flex", flexDirection: "column", gap: 4, fontSize: "0.75rem", color: "var(--muted)" }}>
                Job Type
                <select value={jobType} onChange={(e) => setJobType(e.target.value)}>
                  <option value="email.send">email.send</option>
                  <option value="echo">echo</option>
                  <option value="sleep">sleep</option>
                  <option value="fail">fail</option>
                  <option value="workflow.step">workflow.step</option>
                </select>
              </label>
              <label style={{ display: "flex", flexDirection: "column", gap: 4, fontSize: "0.75rem", color: "var(--muted)" }}>
                Priority
                <select
                  value={priority}
                  onChange={(e) => setPriority(Number(e.target.value))}
                >
                  <option value={2}>High (2)</option>
                  <option value={1}>Normal (1)</option>
                  <option value={0}>Low (0)</option>
                </select>
              </label>
              <label style={{ display: "flex", flexDirection: "column", gap: 4, fontSize: "0.75rem", color: "var(--muted)" }}>
                Delay (ms)
                <input
                  type="number"
                  min={0}
                  value={delayMs}
                  onChange={(e) => setDelayMs(Number(e.target.value))}
                  placeholder="Delay ms"
                  style={{ width: 110 }}
                />
              </label>
            </div>
            <div className="form-row">
              <label style={{ display: "flex", flexDirection: "column", gap: 4, fontSize: "0.75rem", color: "var(--muted)", flex: 1 }}>
                Payload (JSON)
                <input
                  value={payloadText}
                  onChange={(e) => setPayloadText(e.target.value)}
                  placeholder='{"key":"value"}'
                />
              </label>
            </div>
            <div className="form-row" style={{ alignItems: "flex-end" }}>
              <label style={{ display: "flex", flexDirection: "column", gap: 4, fontSize: "0.75rem", color: "var(--muted)", flex: 1 }}>
                Parent Job ID (optional workflow)
                <input
                  value={parentJobId}
                  onChange={(e) => setParentJobId(e.target.value)}
                  placeholder="Parent job ID (optional workflow dependency)"
                />
              </label>
              <button type="submit" disabled={submitting}>
                {submitting ? "Sending..." : "Enqueue"}
              </button>
            </div>
          </form>
        </div>

        <div className="card scroll-x">
          <h2 className="section-title">Workers ({workers.length})</h2>
          <table>
            <thead>
              <tr>
                <th>Worker ID</th>
                <th>Status</th>
                <th>Current Job</th>
                <th>Last Heartbeat</th>
              </tr>
            </thead>
            <tbody>
              {workers.length === 0 ? (
                <tr>
                  <td colSpan={4} style={{ color: "var(--muted)" }}>
                    No workers registered yet.
                  </td>
                </tr>
              ) : (
                workers.map((w) => (
                  <tr key={w.id}>
                    <td className="mono">{w.id}</td>
                    <td>
                      <span className={`badge badge-${w.status}`}>{w.status}</span>
                    </td>
                    <td className="mono">
                      {w.current_job_id ? w.current_job_id.slice(0, 8) : "—"}
                    </td>
                    <td>{new Date(w.last_heartbeat_at).toLocaleTimeString()}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div className="card scroll-x">
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <h2 className="section-title">Recent Jobs ({jobs.length})</h2>
          <button className="secondary" onClick={() => void fetchInitial()}>
            Refresh
          </button>
        </div>
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>Type</th>
              <th>Status</th>
              <th>Pri</th>
              <th>Attempts</th>
              <th>Parent</th>
              <th>Error</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {jobs.length === 0 ? (
              <tr>
                <td colSpan={8} style={{ color: "var(--muted)" }}>
                  No jobs yet. Submit one above.
                </td>
              </tr>
            ) : (
              jobs.map((job) => (
                <tr key={job.id}>
                  <td className="mono">{job.id.slice(0, 8)}</td>
                  <td className="mono">{job.type}</td>
                  <td>
                    <span className={`badge badge-${job.status}`}>{job.status}</span>
                  </td>
                  <td>{job.priority}</td>
                  <td>
                    {job.attempt_count}/{job.max_attempts}
                  </td>
                  <td className="mono">
                    {job.parent_job_id ? job.parent_job_id.slice(0, 8) : "—"}
                  </td>
                  <td style={{ color: "var(--err)", maxWidth: 240 }}>
                    {job.last_error ?? "—"}
                  </td>
                  <td>
                    {job.status === "dead" ? (
                      <button className="danger" onClick={() => void handleRetry(job.id)}>
                        Retry
                      </button>
                    ) : (
                      "—"
                    )}
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
