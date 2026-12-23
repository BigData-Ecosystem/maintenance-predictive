// Section Accueil — Entrepôt & Benchmarks (Yassmine).
// Volumétrie de l'entrepôt Parquet et accélération des formats.
import { useEffect, useState } from "react";
import { apiGet, fmtNumber } from "../api.js";
import StatusBadge from "../components/StatusBadge.jsx";

export default function DashboardWarehouse() {
  const [summary, setSummary] = useState({});
  const [benchmark, setBenchmark] = useState({ formats: [] });
  const [error, setError] = useState("");

  useEffect(() => {
    Promise.all([apiGet("/api/warehouse/summary"), apiGet("/api/warehouse/benchmark")])
      .then(([s, b]) => {
        setSummary(s);
        setBenchmark(b || { formats: [] });
      })
      .catch((e) => setError(e.message));
  }, []);

  if (error) {
    return (
      <div className="card">
        <div className="card-title">Entrepôt & Benchmarks</div>
        <p className="card-subtitle" style={{ marginTop: 6 }}>{error}</p>
      </div>
    );
  }

  const totals = summary.totals || {};
  const storage = summary.storage || {};
  const fastest = (benchmark.formats || []).slice().sort((a, b) => a.full_scan?.median_ms - b.full_scan?.median_ms)[0];
  const parquet = (benchmark.formats || []).find((f) => f.format === "parquet") || {};

  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Entrepôt & Benchmarks</h2>
          <p className="card-subtitle">Hive/Parquet partitionné + Spark SQL</p>
        </div>
        <StatusBadge status={totals.measures ? "ok" : "—"}>
          {totals.measures ? `${fmtNumber(totals.measures)} mesures` : "—"}
        </StatusBadge>
      </div>
      <div className="kv-list">
        <div className="kv-item">
          <div className="kv-label">Machines / jours</div>
          <div className="kv-value">{fmtNumber(totals.machines)} / {fmtNumber(totals.days)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Compression</div>
          <div className="kv-value">×{Number(storage.compression_ratio_parquet_vs_csv || 0).toFixed(2)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Format le plus rapide</div>
          <div className="kv-value">{fastest ? fastest.label : "—"}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Gain Parquet (full)</div>
          <div className="kv-value">×{Number(parquet.speedup_full_scan_vs_csv || 1).toFixed(2)}</div>
        </div>
      </div>
    </div>
  );
}
