// Page Temps réel & HBase — Motee (slice Temps réel).
// État des machines (/api/state), prédictions en flux (/api/stream/predictions)
// et seuils de la chaîne Spark Structured Streaming, avec rafraîchissement auto.
import { useEffect, useMemo, useState } from "react";
import { apiGet, fmtNumber, fmtTime, fmtPercent, riskTone } from "../api.js";
import usePolling from "../hooks/usePolling.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import SectionHeader from "../components/SectionHeader.jsx";
import LivePill from "../components/LivePill.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = { state: { machines: [], status_counts: {}, thresholds: {} }, predictions: { predictions: [] }, summary: {} };

const STATUS_LABEL = { panne: "En panne", alerte: "Alerte", surveillance: "Surveillance", normal: "Normal" };

export default function Realtime() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [machine, setMachine] = useState("");
  const [minProb, setMinProb] = useState("0");
  const [lastRefresh, setLastRefresh] = useState("");
  const { live, setLive, tick } = usePolling({ interval: 5000, initialLive: true });

  const load = (silent = false) => {
    if (!silent) setLoading(true);
    Promise.all([apiGet("/api/state"), apiGet("/api/stream/predictions"), apiGet("/api/alerts/summary")])
      .then(([state, predictions, summary]) => {
        setData({ state, predictions, summary });
        setError("");
        setLastRefresh(new Date().toLocaleTimeString("fr-FR"));
      })
      .catch((err) => {
        if (!silent) setError(err.message);
      })
      .finally(() => setLoading(false));
  };

  useEffect(load, [tick]); // eslint-disable-line react-hooks/exhaustive-deps

  const state = data.state || {};
  const predictions = data.predictions || {};
  const summary = data.summary || {};
  const thresholds = state.thresholds || summary.thresholds || {};
  const statusCounts = state.status_counts || {};

  const states = useMemo(() => {
    let items = state.machines || [];
    if (machine) items = items.filter((s) => s.machine_id === machine);
    return items;
  }, [state.machines, machine]);

  const machineOptions = useMemo(
    () => Array.from(new Set((state.machines || []).map((s) => s.machine_id))).sort(),
    [state.machines]
  );

  const filteredPredictions = useMemo(() => {
    let items = predictions.predictions || [];
    if (machine) items = items.filter((p) => p.machine_id === machine);
    if (Number(minProb) > 0) items = items.filter((p) => Number(p.probability) >= Number(minProb));
    return items;
  }, [predictions.predictions, machine, minProb]);

  if (loading && !state.machines?.length && !predictions.predictions?.length) {
    return <PageState loading={loading} error={error} onRetry={() => load()} />;
  }
  if (error) return <PageState loading={false} error={error} onRetry={() => load()} />;

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Machines en flux"
          value={fmtNumber(summary.live_machines ?? states.length)}
          hint={`${fmtNumber(statusCounts.panne ?? 0)} en panne · ${fmtNumber(statusCounts.alerte ?? 0)} en alerte`}
          tone="success"
          icon="fa-cogs"
        />
        <StatCard
          label="Alertes fenêtres 5 min"
          value={fmtNumber(summary.total_alerts)}
          hint={`${fmtNumber(summary.critical_alerts)} critiques · ${fmtNumber(summary.warning_alerts)} avertissements`}
          tone="warning"
          icon="fa-bell"
        />
        <StatCard
          label="Prédictions en flux"
          value={fmtNumber(summary.predictions ?? filteredPredictions.length)}
          hint={`${fmtNumber(summary.high_risk_predictions)} à risque élevé (≥ 0,7)`}
          tone="purple"
          icon="fa-chart-line"
        />
        <StatCard
          label="Watermark"
          value={`${fmtNumber(thresholds.watermark_minutes)} min`}
          hint={`Fenêtre alertes ${fmtNumber(thresholds.alert_window_minutes)} min / pas ${fmtNumber(thresholds.alert_slide_minutes)} min`}
          tone="info"
          icon="fa-stopwatch"
        />
      </div>

      <div className="card">
        <div className="filter-row" style={{ marginBottom: 0 }}>
          <select className="select-input" value={machine} onChange={(e) => setMachine(e.target.value)}>
            <option value="">Toutes les machines</option>
            {machineOptions.map((id) => (
              <option key={id} value={id}>{id}</option>
            ))}
          </select>
          <LivePill live={live} onToggle={() => setLive((v) => !v)} />
          <button type="button" className="btn" onClick={() => load()}>Actualiser</button>
          <span className="card-subtitle" style={{ marginLeft: "auto" }}>
            {lastRefresh ? `Dernière actualisation : ${lastRefresh}` : ""}
          </span>
        </div>
      </div>

      <div className="card">
        <SectionHeader
          title="État des machines (HBase machine_state)"
          subtitle="Dernière mesure par machine + prédiction du modèle sur les 30 dernières minutes"
          badge={`${states.length} machine(s)`}
        />
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Machine</th>
                <th>Statut</th>
                <th className="num">Temp. °C</th>
                <th className="num">Vib. mm/s</th>
                <th className="num">Press. bar</th>
                <th>Panne</th>
                <th>Risque 30 min</th>
              </tr>
            </thead>
            <tbody>
              {states.map((s) => (
                <tr key={s.machine_id}>
                  <td className="mono">
                    <strong>{s.machine_id}</strong>
                    <div style={{ fontSize: 10.5, color: "var(--gray-400)" }}>{fmtTime(s.event_time)}</div>
                  </td>
                  <td><StatusBadge status={s.status}>{STATUS_LABEL[s.status] || s.status}</StatusBadge></td>
                  <td className="num" style={{ fontWeight: Number(s.temperature) > (thresholds.temperature_avg_c ?? 85) ? 700 : 400, color: Number(s.temperature) > (thresholds.temperature_avg_c ?? 85) ? "var(--danger)" : undefined }}>
                    {fmtNumber(s.temperature, 1)}
                  </td>
                  <td className="num" style={{ fontWeight: Number(s.vibration) > (thresholds.vibration_mm_s ?? 7) ? 700 : 400, color: Number(s.vibration) > (thresholds.vibration_mm_s ?? 7) ? "var(--danger)" : undefined }}>
                    {fmtNumber(s.vibration, 2)}
                  </td>
                  <td className="num" style={{ fontWeight: Number(s.pression) < (thresholds.pressure_low_bar ?? 3.2) ? 700 : 400, color: Number(s.pression) < (thresholds.pressure_low_bar ?? 3.2) ? "var(--danger)" : undefined }}>
                    {fmtNumber(s.pression, 2)}
                  </td>
                  <td>
                    {s.panne === 1 ? <span className="badge badge-danger">panne</span> : <span className="badge badge-neutral">non</span>}
                  </td>
                  <td style={{ minWidth: 130 }}>
                    {s.prediction_probability != null ? (
                      <div>
                        <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11.5, marginBottom: 4 }}>
                          <span className={`badge badge-${riskTone(s.prediction_probability)}`}>{(Number(s.prediction_probability) * 100).toFixed(0)} %</span>
                          <span style={{ color: "var(--gray-500)" }}>{s.prediction_risk}</span>
                        </div>
                        <div className="progress">
                          <div className={`progress-bar ${riskTone(s.prediction_probability) === "danger" ? "danger" : riskTone(s.prediction_probability) === "warning" ? "warning" : ""}`} style={{ width: `${Math.min(100, Number(s.prediction_probability) * 100)}%` }} />
                        </div>
                      </div>
                    ) : (
                      <span style={{ color: "var(--gray-400)", fontSize: 12 }}>—</span>
                    )}
                  </td>
                </tr>
              ))}
              {states.length === 0 && (
                <tr>
                  <td colSpan={7}><div className="empty-state">Aucun état machine disponible.</div></td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div className="card">
        <SectionHeader
          title="Prédictions en flux (fenêtres 30 min)"
          subtitle="Random Forest appliqué en streaming — /api/stream/predictions"
          badge={`${filteredPredictions.length}/${predictions.total ?? 0}`}
        />
        <div className="filter-row">
          <select className="select-input" value={minProb} onChange={(e) => setMinProb(e.target.value)}>
            <option value="0">Toutes probabilités</option>
            <option value="0.4">≥ 40 %</option>
            <option value="0.7">≥ 70 %</option>
          </select>
        </div>
        <div className="table-wrap" style={{ maxHeight: 380, overflowY: "auto" }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Machine</th>
                <th>Fenêtre 30 min</th>
                <th className="num">Mesures</th>
                <th className="num">Probabilité</th>
                <th>Niveau</th>
                <th>Prédiction</th>
                <th>Source</th>
              </tr>
            </thead>
            <tbody>
              {filteredPredictions.map((p) => (
                <tr key={p.key || `${p.machine_id}-${p.window_end}`}>
                  <td className="mono"><strong>{p.machine_id}</strong></td>
                  <td className="mono" style={{ fontSize: 11 }}>{fmtTime(p.window_start)} → {fmtTime(p.window_end)}</td>
                  <td className="num">{fmtNumber(p.count)}</td>
                  <td className="num">
                    <strong>{fmtPercent(p.probability, 1)}</strong>
                  </td>
                  <td><StatusBadge status={p.risk_level}>{p.risk_level}</StatusBadge></td>
                  <td>
                    {p.prediction === 1 ? <span className="badge badge-danger">panne</span> : <span className="badge badge-neutral">non</span>}
                  </td>
                  <td className="mono" style={{ fontSize: 11 }}>{p.source}</td>
                </tr>
              ))}
              {filteredPredictions.length === 0 && (
                <tr>
                  <td colSpan={7}><div className="empty-state">Aucune prédiction en flux pour le moment.</div></td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div className="card">
        <SectionHeader
          title="Seuils de la chaîne temps réel"
          subtitle="Spark Structured Streaming : watermark, fenêtres et seuils d'alerte"
          badge="HBase + fallback JSON"
        />
        <div className="kv-list">
          <div className="kv-item">
            <div className="kv-label">Température moyenne</div>
            <div className="kv-value">&gt; {fmtNumber(thresholds.temperature_avg_c)} °C</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Vibration</div>
            <div className="kv-value">&gt; {fmtNumber(thresholds.vibration_mm_s)} mm/s</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Pression moyenne</div>
            <div className="kv-value">&lt; {fmtNumber(thresholds.pressure_low_bar)} bar</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Fenêtre features</div>
            <div className="kv-value">{fmtNumber(thresholds.feature_window_minutes)} min / pas {fmtNumber(thresholds.feature_slide_minutes)} min</div>
          </div>
        </div>
        <p className="card-subtitle" style={{ marginTop: 12 }}>
          Tables HBase : <code>machine_state</code>, <code>alerts</code>, <code>predictions</code> — les fichiers JSON
          (live_state.json, alerts.json, stream_predictions.json) servent de secours identiques pour l'API.
        </p>
      </div>
    </div>
  );
}
