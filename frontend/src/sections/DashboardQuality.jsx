// Section Accueil — Données & Qualité (Insaf).
// Audit qualité, calibration et taux de nettoyage.
import { useEffect, useState } from "react";
import { apiGet, fmtNumber } from "../api.js";
import ProgressBar from "../components/ProgressBar.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

export default function DashboardQuality() {
  const [report, setReport] = useState({ report: {}, cleaning: {} });
  const [error, setError] = useState("");

  useEffect(() => {
    apiGet("/api/quality")
      .then((q) => setReport({ report: q.report || {}, cleaning: q.cleaning || {} }))
      .catch((e) => setError(e.message));
  }, []);

  const r = report.report || {};
  const cleaning = report.cleaning || {};
  const cleanRate = Number(cleaning.clean_rate || 0);
  const calChecks = r.generator?.calibration_calibrated;

  if (error) {
    return (
      <div className="card">
        <div className="card-title">Données & Qualité</div>
        <p className="card-subtitle" style={{ marginTop: 6 }}>{error}</p>
      </div>
    );
  }

  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">Données & Qualité</h2>
          <p className="card-subtitle">Audit, calibration et nettoyage Pig</p>
        </div>
        <StatusBadge status={r.valid ? "ok" : "échec"}>{r.valid ? `${r.checks_passed}/${r.checks_total}` : "invalide"}</StatusBadge>
      </div>
      <div className="kv-list">
        <div className="kv-item">
          <div className="kv-label">Lignes générées</div>
          <div className="kv-value">{fmtNumber(r.generator?.rows_total)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Pannes simulées</div>
          <div className="kv-value">{fmtNumber(r.generator?.failure_events)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Calibration</div>
          <div className="kv-value">
            <StatusBadge status={calChecks ? "ok" : "—"}>{calChecks ? "calibrée" : "—"}</StatusBadge>
          </div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Lignes propres</div>
          <div className="kv-value">{fmtNumber(cleaning.clean_rows)}</div>
        </div>
      </div>
      <ProgressBar
        label="Taux de lignes conservées"
        value={cleanRate}
        tone={cleanRate >= 0.9 ? "" : "warning"}
        display={cleanRate ? `${(cleanRate * 100).toFixed(1)} %` : "—"}
      />
    </div>
  );
}
