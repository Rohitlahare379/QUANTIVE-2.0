import LiveStatus from "@/components/LiveStatus";

const steps = [
  ["1 · Collect", "Binance streams 1-minute candles live. Each stream shard has exactly one owner at a time."],
  ["2 · Repair", "Gaps are detected and refilled from Binance's history API, then merged into the main table."],
  ["3 · Store", "Candles are saved in TimescaleDB with a full revision history. Nothing is silently overwritten."],
  ["4 · Aggregate", "5m, 15m, 1h, 4h and 1d candles are rolled up automatically."],
  ["5 · Validate", "Strategies run live and are compared against their backtests. Differences become incidents."],
];

export default function Home() {
  return (
    <main>
      <section className="hero">
        <h1>QUANTIVE 2.0</h1>
        <p className="lead">
          A market-data engine you can trust, and a way to check that trading strategies behave live
          the way they did in testing. This page shows what the platform is doing right now.
        </p>
      </section>

      <h2>Live status</h2>
      <LiveStatus />

      <h2>How data flows</h2>
      <div className="flow">
        {steps.map(([t, d]) => (<div className="step" key={t}><b>{t}</b><span>{d}</span></div>))}
      </div>

      <h2>What the platform guarantees</h2>
      <div className="grid">
        <div className="card"><h3>No false “complete” claims</h3><p>Data is only marked as covered once it has actually been verified in the main table.</p></div>
        <div className="card"><h3>Crash-safe workers</h3><p>Every background job has a lease and a fencing token, so a stalled worker can't overwrite a newer one.</p></div>
        <div className="card"><h3>Auditable history</h3><p>Candle revisions, strategy versions and comparison results are append-only and enforced by the database.</p></div>
        <div className="card"><h3>Exports</h3><p>Historical data can be exported as Parquet through the authenticated API.</p></div>
      </div>

      <h2>What's not here yet</h2>
      <ul className="plain">
        <li>Only Binance is supported as a data source.</li>
        <li>This dashboard is read-only; strategies can't yet be created or activated from the web.</li>
        <li>Backtests are ingested from outside; Quantive does not run them itself.</li>
      </ul>
    </main>
  );
}
