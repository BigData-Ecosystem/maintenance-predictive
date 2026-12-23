// Section Accueil — ML & Prédictions (Naoufal).
// Métriques du Random Forest et parité features hors-ligne / streaming.
import { useEffect, useState } from "react";
import { apiGet, fmtNumber, fmtPercent } from "../api.js";
import StatusBadge from "../components/StatusBadge.jsx";

export default function DashboardModel() {
  const [summary, setSummary] = useState({});
  const [parity, setParity] = useState({});
  const [error, setError] = useState("");

  useEffect(() => {
    Promise.all([apiGet("/api/predictions/summary"), apiGet("/api/model/features")])
      .then(([s, f]) => {
        setSummary(s.summary || {});
        setParity(f.parity || {});
      })
      .catch((e) => setError(e.message));
  }, []);

  if (error) {
    return (
      <div className="card">
        <div className="card-title">ML & Prédictions</div>
        <p className="card-subtitle" style={{ marginTop: 6 }}>{error}</p>
      </div>
    );
  }

  const metrics = summary.metrics || {};

  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">ML & Prédictions</h2>
          <p className="card-subtitle">Random Forest · panne dans les 30 prochaines minutes</p>
        </div>
        <StatusBadge status={parity.valid ? "ok" : "échec"}>
          {parity.valid ? "parité ok" : "parité"}
        </StatusBadge>
      </div>
      <div className="kv-list">
        <div className="kv-item">
          <div className="kv-label">AUC ROC</div>
          <div className="kv-value">{Number(metrics.auc_roc ?? 0).toFixed(3)}</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Fenêtres à risque</div>
          <div className="kv-value">{fmtNumber(summary.high_risk)} élevées</div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Top prédiction</div>
          <div className="kv-value" style={{ fontSize: 13 }}>
            {summary.top_prediction
              ? `${summary.top_prediction.machine_id} · ${fmtPercent(summary.top_prediction.probability, 1)}`
              : "—"}
          </div>
        </div>
        <div className="kv-item">
          <div className="kv-label">Parité (écart max)</div>
          <div className="kv-value">{parity.summary?.max_abs_diff ?? "—"}</div>
        </div>
      </div>
    </div>
  );
}
