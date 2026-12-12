import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";

const usd = (n) =>
  n == null
    ? "—"
    : (n / 100).toLocaleString("en-US", { style: "currency", currency: "USD" });
const short = (id) => id.slice(0, 8).toUpperCase();
async function api(path, data, method = "POST", key = crypto.randomUUID()) {
  const r = await fetch(
    "/api/" + path,
    data === undefined
      ? {}
      : {
          method,
          headers: {
            "Content-Type": "application/json",
            "Idempotency-Key": key,
          },
          body: JSON.stringify(data),
        },
  );
  const text = await r.text();
  if (!r.ok) throw Error(JSON.parse(text).message || "Request failed");
  return text && JSON.parse(text);
}

function Desk() {
  const [data, set] = useState(),
    [rows, history] = useState([]),
    [page, go] = useState(0);
  const [error, warn] = useState(""),
    [busy, lock] = useState(false),
    [tab, select] = useState(0);
  const [detail, show] = useState(),
    [refund, target] = useState(),
    [amount, edit] = useState("42.50");
  const [scenario, change] = useState("NORMAL"),
    [version, refresh] = useState(0);
  const [pending, remember] = useState(null);
  useEffect(() => {
    let alive = true;
    async function poll() {
      try {
        const [s, h] = await Promise.all([
          api("summary"),
          api("history?offset=" + page * 20),
        ]);
        if (alive) {
          set(s);
          history(h);
        }
      } catch (e) {
        if (alive) warn(e.message);
      }
    }
    poll();
    const timer = setInterval(poll, 2200);
    return () => {
      alive = false;
      clearInterval(timer);
    };
  }, [page, version]);
  async function act(fn) {
    warn("");
    lock(true);
    try {
      await fn();
      refresh((x) => x + 1);
    } catch (e) {
      warn(e.message);
    } finally {
      lock(false);
    }
  }
  function submit(e) {
    e.preventDefault();
    const request = {
      cents: Math.round(Number(amount) * 100),
      scenario,
      original: refund?.id,
    };
    const signature = JSON.stringify(request);
    const key =
      pending?.signature === signature ? pending.key : crypto.randomUUID();
    remember({ signature, key });
    act(async () => {
      const receipt = await api("transfers", request, "POST", key);
      remember(null);
      target(null);
      change("NORMAL");
      go(0);
      select(0);
      if (receipt.state === "DECLINED")
        warn(
          "Payment declined. Check balance and remaining refundable amount.",
        );
    });
  }
  const count = (name) => data?.totals.find((x) => x.result === name)?.n || 0;
  const issues = count("MISSING") + count("MISMATCH") + count("UNEXPECTED");
  const total = data?.totals.reduce((n, x) => n + x.n, 0) || 0;
  return (
    <>
      <header>
        <div>
          <b className="logo">≋</b>
          <strong>Clearing</strong>
          <span> / &nbsp; Settlement desk</span>
          <small>● &nbsp; Sandbox &nbsp; · &nbsp; USD</small>
        </div>
      </header>
      <main>
        <h1>Payment overview</h1>
        {error && (
          <p role="alert">
            {error} <button onClick={() => warn("")}>Dismiss</button>
          </p>
        )}
        {!data ? (
          <p>Connecting to ledger…</p>
        ) : (
          <>
            <section className="metrics">
              {data.accounts.map((a) => (
                <article key={a.name}>
                  <label>{a.name} balance</label>
                  <h2>{usd(a.balance)}</h2>
                  <span>Opening &nbsp; {usd(a.opening)}</span>
                </article>
              ))}
              <article>
                <label>Reconciled</label>
                <h2>
                  {count("MATCHED")} <span>of {total}</span>
                </h2>
                <progress max={total || 1} value={count("MATCHED")} />
              </article>
              <article>
                <label>Exceptions</label>
                <h2 className={issues ? "amber" : ""}>{issues}</h2>
                <span>{data.queue} waiting for Kafka</span>
              </article>
            </section>
            <form onSubmit={submit}>
              <strong>
                {refund ? "Refund #" + short(refund.id) : "New payment"}
              </strong>
              <label>
                Amount ($){" "}
                <input
                  required
                  type="number"
                  min=".01"
                  step=".01"
                  max={refund ? refund.remaining / 100 : 1000000}
                  value={amount}
                  onChange={(e) => edit(e.target.value)}
                />
              </label>
              <select
                aria-label="Simulation"
                value={scenario}
                onChange={(e) => change(e.target.value)}
              >
                <option value="NORMAL">Normal settlement</option>
                <option value="SHORT">One cent short</option>
                <option value="MISSING">Missing settlement</option>
                <option value="TIMEOUT">Timeout & retry</option>
              </select>
              {refund && (
                <button type="button" onClick={() => target(null)}>
                  Cancel
                </button>
              )}
              <button className="primary" disabled={busy}>
                {refund ? "Issue refund" : "Send payment"} →
              </button>
            </form>
            <article className="list">
              <nav>
                {["Transactions", "Exceptions (" + issues + ")"].map((t, i) => (
                  <button
                    key={i}
                    className={tab === i ? "active" : ""}
                    onClick={() => select(i)}
                  >
                    {t}
                  </button>
                ))}
              </nav>
              <div className="scroll">
                <table>
                  <thead>
                    <tr>
                      {[
                        "Reference",
                        tab ? "Difference" : "Activity",
                        "Expected",
                        "Settled",
                        "Status",
                        "Action",
                      ].map((h) => (
                        <th key={h}>{h}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {(tab ? data.exceptions : rows).map((r) => (
                      <tr key={r.id}>
                        <td>
                          <button
                            title={r.id}
                            onClick={() =>
                              act(async () =>
                                show({
                                  ...r,
                                  entries: await api("entries/" + r.id),
                                }),
                              )
                            }
                          >
                            #{short(r.id)}
                          </button>
                        </td>
                        <td>
                          {tab ? (
                            usd((r.actual || 0) - (r.expected || 0))
                          ) : (
                            <>
                              {r.original ? "Refund" : "Payment"} ·{" "}
                              {usd(r.cents)}
                              <br />
                              <span>
                                {new Date(r.created).toLocaleString()}
                              </span>
                            </>
                          )}
                        </td>
                        <td>{usd(r.expected)}</td>
                        <td>{usd(r.actual)}</td>
                        <td>
                          <em className={r.result || r.state}>
                            {r.result || r.state}
                          </em>
                        </td>
                        <td>
                          {tab
                            ? r.expected != null && (
                                <button
                                  disabled={busy}
                                  onClick={() =>
                                    act(() =>
                                      api(
                                        "settlements/" + r.id,
                                        r.expected,
                                        "PUT",
                                      ),
                                    )
                                  }
                                >
                                  Correct report
                                </button>
                              )
                            : !r.original &&
                              r.state === "POSTED" &&
                              r.remaining > 0 && (
                                <button
                                  onClick={() => {
                                    target(r);
                                    edit((r.remaining / 100).toFixed(2));
                                    window.scrollTo(0, 0);
                                  }}
                                >
                                  Refund ↗
                                </button>
                              )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {!(tab ? data.exceptions : rows).length && (
                <p>
                  {tab
                    ? "No exceptions to review."
                    : "Send a simulated payment to see its ledger entries here."}
                </p>
              )}
              {!tab ? (
                <footer>
                  <button disabled={!page} onClick={() => go(page - 1)}>
                    ← Newer
                  </button>
                  Page {page + 1}
                  <button
                    disabled={rows.length < 20}
                    onClick={() => go(page + 1)}
                  >
                    Older →
                  </button>
                </footer>
              ) : (
                <p>
                  Showing up to 100 exceptions. Corrections update the simulated
                  statement only.
                </p>
              )}
            </article>
          </>
        )}
        {detail && (
          <div className="overlay" onClick={() => show(null)}>
            <article role="dialog" onClick={(e) => e.stopPropagation()}>
              <button onClick={() => show(null)}>Close ×</button>
              <h2>Journal entries</h2>
              <code>{detail.id}</code>
              {detail.entries.map((x) => (
                <p key={x.account}>
                  {x.account} &nbsp; {usd(x.delta)}
                </p>
              ))}
              {!detail.entries.length && <p>No funds posted.</p>}
            </article>
          </div>
        )}
      </main>
    </>
  );
}
createRoot(document.getElementById("root")).render(<Desk />);
