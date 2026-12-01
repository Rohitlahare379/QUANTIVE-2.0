"use client";

import { useEffect, useState } from "react";

type Counts = Record<string, number>;
type Unavailable = { status: "unavailable" };
type Overview = {
  generated_at: string;
  market_data: Unavailable | { active_assets: number; latest_candle_at: string | null; latest_candle_age_seconds: number | null };
  shards: Unavailable | { registered: number; shards: { shard_id: number; worker_id: string; registered_at: string }[] };
  pipelines: Unavailable | { gap_repair: Counts; historical_merge: Counts; cagg_refresh: Counts; exports: Counts };
  strategies: Unavailable | {
    strategies: number; versions: number; backtest_results: number; comparison_runs: number;
    live_activations: Counts; incidents_by_status: Counts; open_incidents_by_severity: Counts;
  };
};

const isDown = (s: unknown): s is Unavailable => (s as Unavailable)?.status === "unavailable";

function age(seconds: number | null): { text: string; cls: string } {
  if (seconds === null) return { text: "no data yet", cls: "warn" };
  const text = seconds < 120 ? `${seconds}s ago` : seconds < 7200 ? `${Math.round(seconds / 60)}m ago` : `${Math.round(seconds / 3600)}h ago`;
  return { text, cls: seconds <= 180 ? "ok" : seconds <= 900 ? "warn" : "bad" };
}

function Pills({ counts, badKeys = [] }: { counts: Counts; badKeys?: string[] }) {
  const entries = Object.entries(counts);
  if (!entries.length) return <span className="muted">none yet</span>;
  return <>{entries.map(([k, v]) => (
    <span key={k} className={`pill ${badKeys.includes(k.toLowerCase()) && v > 0 ? "bad" : ""}`}>{k} · {v}</span>
  ))}</>;
}

function Unavail() { return <span className="warn">unavailable</span>; }

export default function LiveStatus() {
  const [data, setData] = useState<Overview | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    const load = async () => {
      try {
        const res = await fetch("/api/overview", { cache: "no-store" });
        const body = await res.json();
        if (!alive) return;
        if (!res.ok) { setError(body.error ?? "error"); return; }
        setData(body); setError(null);
      } catch { if (alive) setError("unreachable"); }
    };
    load();
    const id = setInterval(load, 10000);
    return () => { alive = false; clearInterval(id); };
  }, []);

  if (error && !data) {
    const msg = error === "not_configured"
      ? "The dashboard has no API key configured. Set QUANTIVE_API_KEY on the server (see frontend/.env.example)."
      : "The Quantive API can't be reached right now, so live numbers are hidden. The explanation above still applies.";
    return <div className="banner">{msg}</div>;
  }
  if (!data) return <p className="muted">Loading live status…</p>;

  const md = data.market_data, sh = data.shards, pl = data.pipelines, st = data.strategies;
  const a = !isDown(md) ? age(md.latest_candle_age_seconds) : null;

  return (
    <>
      {error && <div className="banner">Showing last known data; refresh failed ({error}).</div>}
      <div className="grid">
        <div className="card">
          <div className="label">Latest candle</div>
          {isDown(md) ? <Unavail /> : <><div className={`stat ${a!.cls}`}>{a!.text}</div>
            <p>{md.active_assets} active asset{md.active_assets === 1 ? "" : "s"} tracked</p></>}
        </div>
        <div className="card">
          <div className="label">Live stream shards</div>
          {isDown(sh) ? <Unavail /> : <><div className="stat">{sh.registered}</div>
            <p>{sh.registered ? "shards have registered an owner" : "no shard owner yet — is ws_supervisor running?"}</p></>}
        </div>
        <div className="card">
          <div className="label">Strategies</div>
          {isDown(st) ? <Unavail /> : <><div className="stat">{st.strategies}</div>
            <p>{st.versions} versions · {st.backtest_results} backtests · {st.comparison_runs} comparisons</p></>}
        </div>
        <div className="card">
          <div className="label">Open incidents</div>
          {isDown(st) ? <Unavail /> : <><div className="stat">{Object.values(st.open_incidents_by_severity).reduce((x, y) => x + y, 0)}</div>
            <p><Pills counts={st.open_incidents_by_severity} badKeys={["high", "critical"]} /></p></>}
        </div>
      </div>

      <h3 style={{ marginTop: 24 }}>Background pipelines</h3>
      {isDown(pl) ? <Unavail /> : (
        <div className="card"><table><tbody>
          <tr><th>Gap repair</th><td><Pills counts={pl.gap_repair} badKeys={["failed"]} /></td></tr>
          <tr><th>Historical merge</th><td><Pills counts={pl.historical_merge} badKeys={["failed"]} /></td></tr>
          <tr><th>Aggregate refresh</th><td><Pills counts={pl.cagg_refresh} badKeys={["failed"]} /></td></tr>
          <tr><th>Exports</th><td><Pills counts={pl.exports} badKeys={["failed"]} /></td></tr>
        </tbody></table></div>
      )}

      {!isDown(sh) && sh.shards.length > 0 && (<>
        <h3 style={{ marginTop: 24 }}>Shard owners</h3>
        <div className="card"><table>
          <thead><tr><th>Shard</th><th>Worker</th><th>Registered</th></tr></thead>
          <tbody>{sh.shards.map(s => (
            <tr key={s.shard_id}><td>{s.shard_id}</td><td>{s.worker_id}</td><td>{new Date(s.registered_at).toLocaleString()}</td></tr>
          ))}</tbody></table></div>
      </>)}
      <p className="muted" style={{ fontSize: ".85rem" }}>Updated {new Date(data.generated_at).toLocaleTimeString()} · refreshes every 10s</p>
    </>
  );
}
