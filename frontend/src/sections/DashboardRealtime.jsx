// Section Accueil — Temps réel & Alertes (Motee).
// Flux Spark Streaming, alertes 5 min et prédictions en flux, avec refresh auto.
import { useEffect, useState } from "react";
import { apiGet, fmtNumber, fmtTime } from "../api.js";
import StatusBadge from "../components/StatusBadge.jsx";

export default function DashboardRealtime() {
  const [data, setData] = useState({});
  const [error, setError] = useState("");

  useEffect(() => {
    const load = () =>
      apiGet("/api/realtime")
        .then(setData)
        .catch((e) => setError(e.message));
    load();
    const id = setInterval(load, 5000);
    return () => clearInterval(id);
  }, []);

  if (error) {
    return (
      <div className="card">
        <div className="card-title">Temps réel & Alertes</div>
        <p className="card-subtitle" style={{ marginTop: 6 }}>{error}</p>
      </div>
    );
  }

  const summary = data.summary || {};
  const thresholds = data.thresholds || summary.thresholds || {};

  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Temps réel & Alertes</h2>
          <p className="card-subtitle">
            Spark Structured Streaming + HBase · watermark {fmtNumber(thresholds.watermark_minutes)} min
          </p>
        </div>
        <StatusBadge status={summary.live_machines ? "running" : "—"}>5 s</StatusBadge>
      </div>
      <div className="kv-list">
        <div className="kv-item">
          <div className="kv-label">Alertes 5 min</div>
          <div className="kv-value">{fmtNumber(summary.total_alerts)} ({fmtNumber(summary.critical_alerts)} crit.)</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Machines en flux</div>
          <div className="kv-value">{fmtNumber(summary.live_machines)} ({fmtNumber(summary.machines_in_failure)} panne)</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Prédictions 30 min</div>
          <div className="kv-value">{fmtNumber(summary.predictions)} ({fmtNumber(summary.high_risk_predictions)} élevé)</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Dernière alerte</div>
          <div className="kv-value" style={{ fontSize: 12.5 }}>{fmtTime(summary.latest_alert_time)}</div>
        </div>
      </div>
    </div>
  );
}
