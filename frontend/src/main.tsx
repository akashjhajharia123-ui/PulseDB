import { StrictMode, useCallback, useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { Bar, BarChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import "./style.css";

const API = import.meta.env.VITE_API_URL ?? "http://localhost:8000";
const API_KEY = import.meta.env.VITE_API_KEY ?? "demo-key";

type Overview = {
  accepted: number;
  waiting_in_outbox: number;
  in_kafka: number;
  processed: number;
  dead_lettered: number;
  redeliveries_skipped: number;
  processed_last_minute: number;
};
type EventRow = { event_id: string; event_type: string; status: string; partition: number | null; offset: number | null; ingested_at: string };
type DeadLetter = { id: number; event_id: string; failure_category: string; error_message: string; attempts: number; replay_status: string; replay_count: number };
type Worker = { worker_id: string; seen_at: string; processed: number; lag: number; alive: boolean };
type Point = { bucket_start: string; value: number };

async function getJson<T>(path: string): Promise<T> {
  const r = await fetch(API + path);
  if (!r.ok) throw new Error(`${path} returned ${r.status}`);
  return r.json() as Promise<T>;
}

const STAGES: { key: keyof Overview; label: string; hint: string }[] = [
  { key: "accepted", label: "Accepted", hint: "Stored by the API" },
  { key: "waiting_in_outbox", label: "In outbox", hint: "Not yet in Kafka" },
  { key: "in_kafka", label: "In Kafka", hint: "Waiting for a worker" },
  { key: "processed", label: "Processed", hint: "Effects committed once" },
  { key: "dead_lettered", label: "Dead-lettered", hint: "Failed, needs replay" },
  { key: "redeliveries_skipped", label: "Redeliveries skipped", hint: "Duplicates caught" },
];

function App() {
  const [overview, setOverview] = useState<Overview | null>(null);
  const [connection, setConnection] = useState("connecting");
  const [events, setEvents] = useState<EventRow[]>([]);
  const [deadLetters, setDeadLetters] = useState<DeadLetter[]>([]);
  const [workers, setWorkers] = useState<Worker[]>([]);
  const [series, setSeries] = useState<Point[]>([]);
  const [error, setError] = useState("");

  const refreshTables = useCallback(async () => {
    try {
      const [e, d, w, s] = await Promise.all([
        getJson<EventRow[]>("/api/v1/events?limit=15"),
        getJson<DeadLetter[]>("/api/v1/dlq?limit=20"),
        getJson<Worker[]>("/api/v1/workers"),
        getJson<Point[]>("/api/v1/analytics/timeseries?window=1m&limit=30"),
      ]);
      setEvents(e);
      setDeadLetters(d);
      setWorkers(w);
      setSeries(s.map((p) => ({ ...p, bucket_start: new Date(p.bucket_start).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" }) })));
      setError("");
    } catch (err) {
      setError(String(err));
    }
  }, []);

  useEffect(() => {
    void refreshTables();
    const timer = setInterval(() => void refreshTables(), 3000);
    const ws = new WebSocket(API.replace(/^http/, "ws") + "/api/v1/live");
    ws.onopen = () => setConnection("live");
    ws.onclose = () => setConnection("disconnected");
    ws.onmessage = (msg) => {
      const data = JSON.parse(msg.data);
      if (data.type === "overview") setOverview(data.data as Overview);
    };
    return () => {
      clearInterval(timer);
      ws.close();
    };
  }, [refreshTables]);

  async function replay(id: number) {
    const r = await fetch(`${API}/api/v1/dlq/${id}/replay`, { method: "POST", headers: { "x-api-key": API_KEY } });
    if (!r.ok) setError(`Replay failed with ${r.status}`);
    await refreshTables();
  }

  return (
    <main>
      <header>
        <div>
          <h1>PulseDB</h1>
          <p className="muted">Event pipeline: API → outbox → Kafka → workers → Postgres</p>
        </div>
        <span className={`status ${connection}`}>{connection}</span>
      </header>
      {error && <p className="error">{error}</p>}

      <section className="stages" aria-label="Pipeline stages">
        {STAGES.map((s) => (
          <article key={s.key}>
            <small>{s.label}</small>
            <strong>{overview ? overview[s.key].toLocaleString() : "–"}</strong>
            <span>{s.hint}</span>
          </article>
        ))}
      </section>

      <section className="grid">
        <div className="panel">
          <h2>Events processed per minute</h2>
          {series.length === 0 ? (
            <p className="muted">No processed events yet. Run scripts/run_demo.py.</p>
          ) : (
            <ResponsiveContainer width="100%" height={220}>
              <BarChart data={series}>
                <XAxis dataKey="bucket_start" fontSize={12} />
                <YAxis fontSize={12} allowDecimals={false} />
                <Tooltip />
                <Bar dataKey="value" name="events" fill="#38bdf8" />
              </BarChart>
            </ResponsiveContainer>
          )}
        </div>
        <div className="panel">
          <h2>Workers</h2>
          {workers.length === 0 ? (
            <p className="muted">No worker has checked in.</p>
          ) : (
            <table>
              <thead>
                <tr><th>Worker</th><th>State</th><th>Handled</th><th>Lag</th></tr>
              </thead>
              <tbody>
                {workers.map((w) => (
                  <tr key={w.worker_id}>
                    <td>{w.worker_id}</td>
                    <td><span className={`pill ${w.alive ? "processed" : "dlq"}`}>{w.alive ? "up" : "down"}</span></td>
                    <td>{w.processed}</td>
                    <td>{w.alive ? w.lag : "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </div>
      </section>

      <section className="panel">
        <h2>Dead-letter queue</h2>
        {deadLetters.length === 0 ? (
          <p className="muted">Empty. Events land here after retries run out or on a terminal error.</p>
        ) : (
          <table>
            <thead>
              <tr><th>Event</th><th>Failure</th><th>Attempts</th><th>Status</th><th /></tr>
            </thead>
            <tbody>
              {deadLetters.map((d) => (
                <tr key={d.id}>
                  <td>{d.event_id}</td>
                  <td title={d.error_message}>{d.failure_category}</td>
                  <td>{d.attempts}</td>
                  <td>{d.replay_status.replaceAll("_", " ")}</td>
                  <td>
                    {d.replay_status !== "replayed" && (
                      <button onClick={() => void replay(d.id)}>Replay</button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section className="panel">
        <h2>Latest events</h2>
        <table>
          <thead>
            <tr><th>Event</th><th>Type</th><th>Status</th><th>Partition / offset</th></tr>
          </thead>
          <tbody>
            {events.map((e) => (
              <tr key={e.event_id}>
                <td>{e.event_id}</td>
                <td>{e.event_type}</td>
                <td><span className={`pill ${e.status}`}>{e.status}</span></td>
                <td>{e.partition === null ? "–" : `${e.partition} / ${e.offset}`}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
    </main>
  );
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
