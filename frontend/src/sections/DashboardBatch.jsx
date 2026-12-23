// Section Accueil — Batch & Machines (Alae).
// Machine-jours, pannes et pire machine du MapReduce.
import { useEffect, useState } from "react";
import { apiGet, fmtNumber } from "../api.js";
import StatusBadge from "../components/StatusBadge.jsx";

export default function DashboardBatch() {
  const [summary, setSummary] = useState({});
  const [error, setError] = useState("");

  useEffect(() => {
    apiGet("/api/batch/summary")
      .then(setSummary)
      .catch((e) => setError(e.message));
  }, []);

  if (error) {
    return (
      <div className="card">
        <div className="card-title">Batch & Machines</div>
        <p className="card-subtitle" style={{ marginTop: 6 }}>{error}</p>
      </div>
    );
  }

  const worst = summary.worst_machine || {};

  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Batch & Machines</h2>
          <p className="card-subtitle">Pig + Hadoop Streaming MapReduce</p>
        </div>
        <StatusBadge status={summary.cleaning?.clean_rows ? "ok" : "—"}>
          {summary.cleaning?.clean_rows ? `${fmtNumber(summary.cleaning.clean_rows)} propres` : "—"}
        </StatusBadge>
      </div>
      <div className="kv-list">
        <div className="kv-item">
          <div className="kv-label">Machine-jours</div>
          <div className="kv-value">{fmtNumber(summary.total_machine_days)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Machines</div>
          <div className="kv-value">{fmtNumber(summary.machines)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Lignes en panne</div>
          <div className="kv-value">{fmtNumber(summary.panne_count)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Pire machine</div>
          <div className="kv-value">
            {worst.machine_id ? `${worst.machine_id} · ${fmtNumber(worst.panne_count)}` : "—"}
          </div>
        </div>
      </div>
    </div>
  );
}
