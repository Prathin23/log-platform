import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";

const scenarios = {
  pool: "Connection pool",
  memory: "Memory pressure",
  upstream: "Upstream timeout",
  settlement: "Settlement drift",
  unknown: "Unknown signal",
  quiet: "Quiet control",
};
async function api(url, method = "GET") {
  const r = await fetch("/api/" + url, { method });
  if (!r.ok)
    throw Error(
      "Request failed (" +
        r.status +
        "). Check the diagnostic services and refresh.",
    );
  return r.json();
}
function Timeline({ snap }) {
  const max = Math.max(1, ...snap.trend);
  return (
    <section>
      <div className="row">
        <strong>Errors per minute</strong>
        <small>35 minutes · UTC</small>
      </div>
      <div
        className="chart"
        role="img"
        aria-label="Error count by minute, oldest first"
      >
        {snap.trend.map((n, i) => (
          <i
            key={i}
            className={i >= 30 ? "last" : ""}
            title={34 - i + " min ago · " + n + " errors"}
            style={{ height: Math.max(3, (n / max) * 100) + "%" }}
          />
        ))}
      </div>
      <div className="row">
        <small>−35 min</small>
        <small>−20 min</small>
        <small>−5 min &nbsp; &nbsp; Now</small>
      </div>
    </section>
  );
}
function Evidence({ item }) {
  return (
    <div className="evidence">
      <small>
        {item.kind} &nbsp; / &nbsp;{" "}
        {new Date(item.timestamp).toISOString().slice(11, 19)} UTC
      </small>
      <p>
        {item.kind === "metric"
          ? item.metric + " = " + item.value
          : item.message}
      </p>
      <code>{item.id}</code>
      {item.trace_id && (
        <p>
          Trace &nbsp; <code>{item.trace_id}</code>
        </p>
      )}
    </div>
  );
}
function Case({ data }) {
  const { snapshot: s, hypothesis, cause, report, narrative, manuals } = data;
  const [view, tab] = useState(0);
  const file = () => {
    const url = URL.createObjectURL(new Blob([report], { type: "text/plain" }));
    const a = document.createElement("a");
    a.href = url;
    a.download = data.service + ".txt";
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
  };
  return (
    <>
      <div className="row title">
        <h1>{data.service}</h1>
        <button onClick={file}>↓ &nbsp;Export report</button>
      </div>
      <div className="grid">
        <section className="summary">
          <small>Last 5 minutes</small>
          <h2>
            {s.count} <span>errors</span>
          </h2>
          <p>Baseline &nbsp; {s.baseline} / 5 min</p>
          <em className={s.spike ? "alert" : ""}>
            {s.spike ? "Spike detected" : "Within range"}
          </em>
        </section>
        <Timeline snap={s} />
      </div>
      <section className="finding">
        <small>
          {cause === "quiet"
            ? "Status"
            : cause === "unknown"
              ? "Unresolved"
              : "Leading hypothesis"}
        </small>
        <h3>{hypothesis}</h3>
        <p>{manuals.find((b) => b.id === cause)?.guide}</p>
        {narrative && <p>Local model draft · {narrative}</p>}
      </section>
      <nav>
        {["Evidence", "Runbooks", "Draft report", "Error samples"].map(
          (label, i) => (
            <button
              key={label}
              onClick={() => tab(i)}
              className={view === i ? "chosen" : ""}
            >
              {label}
            </button>
          ),
        )}
      </nav>
      <section>
        {view === 0 && (
          <>
            {!data.citations.length && (
              <p>No conclusive evidence for a specific cause.</p>
            )}
            {data.citations.map((e) => (
              <Evidence key={e.id} item={e} />
            ))}
            {s.deployment && (
              <>
                <Evidence item={s.deployment} />
                <small>
                  Deployment timing alone does not establish causality.
                </small>
              </>
            )}
          </>
        )}
        {view === 1 &&
          (manuals.length
            ? manuals.map((b, i) => (
                <div key={b.id}>
                  <h4>
                    0{i + 1} &nbsp; {b.title}
                  </h4>
                  <p>{b.guide}</p>
                </div>
              ))
            : "No lookup for a quiet service.")}
        {view === 2 && <pre>{report}</pre>}
        {view === 3 &&
          (s.errors.length
            ? s.errors.map((e) => <Evidence key={e.id} item={e} />)
            : "No recent errors.")}
      </section>
    </>
  );
}

function App() {
  const [list, setList] = useState([]),
    [data, setData] = useState(null),
    [fault, choose] = useState("pool");
  const [busy, wait] = useState(false),
    [error, warn] = useState("");
  useEffect(() => {
    const load = () =>
      api("services")
        .then(setList)
        .catch((e) => warn(e.message));
    load();
    const timer = setInterval(load, 5000);
    return () => clearInterval(timer);
  }, []);
  async function investigate(service) {
    warn("");
    wait(true);
    try {
      if (!service) {
        const request = await api("simulate/" + fault, "POST");
        service = request.service;
        for (let i = 0; i < 40; i++) {
          const services = await api("services");
          setList(services);
          if (
            services.some(
              (x) => x.service === service && x.errors === request.errors,
            )
          )
            break;
          if (i === 39)
            throw Error(
              "Waiting for Kafka. Select the service once it appears.",
            );
          await new Promise((done) => setTimeout(done, 500));
        }
      }
      setData(await api("investigate/" + encodeURIComponent(service)));
    } catch (e) {
      warn(e.message);
    } finally {
      wait(false);
    }
  }
  return (
    <>
      <header>
        <b>◈</b> Casebook <span>Incident investigator</span>
        <small>Read-only diagnostics</small>
      </header>
      <main>
        <aside>
          <small>Failure simulator</small>
          <select
            aria-label="Failure type"
            value={fault}
            onChange={(e) => choose(e.target.value)}
          >
            {Object.entries(scenarios).map(([k, v]) => (
              <option key={k} value={k}>
                {v}
              </option>
            ))}
          </select>
          <button
            className="primary"
            disabled={busy}
            onClick={() => investigate()}
          >
            Inject & investigate →
          </button>
          <div className="row">
            <small>Services</small>
            <span>{list.length}</span>
          </div>
          {!list.length && <p>No signals yet.</p>}
          <div className="services">
            {list.map((s) => (
              <button
                key={s.service}
                disabled={busy}
                className={data?.service === s.service ? "selected" : ""}
                onClick={() => investigate(s.service)}
              >
                <span className={s.spike ? "hot" : "dot"}>●</span> {s.service}{" "}
                <code>{s.errors}</code>
              </button>
            ))}
          </div>
        </aside>
        <article>
          {error && <p role="alert">{error}</p>}
          {busy ? (
            <section aria-live="polite">
              Collecting evidence and searching runbooks…
            </section>
          ) : data ? (
            <Case key={data.service} data={data} />
          ) : (
            <section className="empty">
              <small>Investigation workspace</small>
              <h1>What changed before the spike?</h1>
              <p>
                Select a service or inject a simulated failure. Each
                investigation compares the last five minutes against the
                preceding half hour.
              </p>
              <button className="primary" onClick={() => investigate()}>
                Run {scenarios[fault].toLowerCase()} demo →
              </button>
            </section>
          )}
        </article>
      </main>
    </>
  );
}
createRoot(document.getElementById("root")).render(<App />);
