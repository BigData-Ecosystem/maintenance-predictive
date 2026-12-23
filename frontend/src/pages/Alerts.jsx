import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiGet, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = {
  summary: {},
  alerts: [],
  states: [],
  predictions: [],
  thresholds: {},
};

const STATUS_LABEL = {
  panne: "En panne",
  alerte: "Alerte",
  surveillance: "Surveillance",
  normal: "Normal",
};

function fmtTime(value) {
  if (!value) return "—";
  return String(value).replace("T", " ").slice(0, 19);
}

function riskTone(prob) {
  if (prob == null) return "neutral";
  if (prob >= 0.7) return "danger";
  if (prob >= 0.4) return "warning";
  return "success";
}

export default function Alerts() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [severity, setSeverity] = useState("");
  const [machine, setMachine] = useState("");
  const [search, setSearch] = useState("");
  const [live, setLive] = useState(true);
  const [lastRefresh, setLastRefresh] = useState("");

  const load = (silent = false) => {
    if (!silent) setLoading(true);
    apiGet("/api/realtime")
      .then((res) => {
        setData({ ...EMPTY, ...res });
        setError("");
        setLastRefresh(new Date().toLocaleTimeString("fr-FR"));
      })
      .catch((err) => {
        if (!silent) setError(err.message);
      })
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (!live) return undefined;
    const id = setInterval(() => load(true), 5000);
    return () => clearInterval(id);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [live]);

  const summary = data.summary || {};
  const thresholds = data.thresholds || summary.thresholds || {};
  const machineOptions = useMemo(
    () => Array.from(new Set((data.states || []).map((s) => s.machine_id))).sort(),
    [data.states]
  );

  const filteredAlerts = useMemo(() => {
    let items = data.alerts || [];
    if (severity) items = items.filter((a) => a.severity === severity);
    if (machine) items = items.filter((a) => a.machine_id === machine);
    if (search.trim()) {
      const q = search.trim().toLowerCase();
      items = items.filter(
        (a) => a.machine_id.toLowerCase().includes(q) || String(a.message || "").toLowerCase().includes(q)
      );
    }
    return items;
  }, [data.alerts, severity, machine, search]);

  const filteredStates = useMemo(() => {
    let items = data.states || [];
    if (machine) items = items.filter((s) => s.machine_id === machine);
    if (severity === "critique") items = items.filter((s) => s.status === "panne" || s.status === "alerte");
    return items;
  }, [data.states, machine, severity]);

  const topMachines = useMemo(
    () =>
      (summary.top_machines || []).map((m) => ({
        machine_id: m.machine_id,
        alertes: m.alerts,
        critiques: m.critical,
      })),
    [summary.top_machines]
  );

  const predictions = useMemo(() => (data.predictions || []).slice(0, 12), [data.predictions]);

  if (loading && !(data.alerts || []).length && !(data.states || []).length) {
    return <PageState loading={loading} error={error} onRetry={() => load()} />;
  }
  if (error) {
    return <PageState loading={false} error={error} onRetry={() => load()} />;
  }

  const liveMachines = data.states || [];
  const withoutData = liveMachines.length === 0 && (data.alerts || []).length === 0;

  return (
    <div className="page">
      {withoutData && (
        <div className="card" style={{ borderLeft: "4px solid var(--warning-dark)" }}>
          <strong>Aucune donnée temps réel pour le moment.</strong>
          <p className="card-subtitle" style={{ marginTop: 6 }}>
            Lancez le flux puis le job Spark Structured Streaming :{" "}
            <code>bash deploy/scripts/stream_demo.sh</code> et{" "}
            <code>bash deploy/scripts/run_streaming.sh</code> (après{" "}
            <code>bash deploy/scripts/setup_hbase.sh</code>).
          </p>
        </div>
      )}

      <div className="grid grid-4">
        <StatCard
          label="Alertes fenêtres 5 min"
          value={fmtNumber(summary.total_alerts ?? (data.alerts || []).length)}
          hint={`Fenêtres glissantes 5 min / pas 1 min · watermark ${thresholds.watermark_minutes ?? 10} min`}
          tone="warning"
          icon="fa-bell"
        />
        <StatCard
          label="Alertes critiques"
          value={fmtNumber(summary.critical_alerts)}
          hint={
            summary.latest_alert_time
              ? `Dernière alerte : ${fmtTime(summary.latest_alert_time)}`
              : "Panne ou seuils fortement dépassés"
          }
          tone="danger"
          icon="fa-exclamation-triangle"
        />
        <StatCard
          label="Machines suivies"
          value={fmtNumber(summary.live_machines ?? liveMachines.length)}
          hint={`${fmtNumber(summary.machines_in_failure)} en panne${
            summary.failure_machines?.length ? ` · ${summary.failure_machines.join(", ")}` : ""
          }`}
          tone="success"
          icon="fa-cogs"
        />
        <StatCard
          label="Prédictions 30 min"
          value={fmtNumber(summary.predictions)}
          hint={`${fmtNumber(summary.high_risk_predictions)} à risque élevé (probabilité ≥ 0,7)`}
          tone="purple"
          icon="fa-chart-line"
        />
      </div>

      <div className="card">
        <div className="filter-row" style={{ marginBottom: 0 }}>
          <input
            className="search-input"
            placeholder="Rechercher machine ou message…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <select className="select-input" value={machine} onChange={(e) => setMachine(e.target.value)}>
            <option value="">Toutes les machines</option>
            {machineOptions.map((id) => (
              <option key={id} value={id}>
                {id}
              </option>
            ))}
          </select>
          <select className="select-input" value={severity} onChange={(e) => setSeverity(e.target.value)}>
            <option value="">Toutes sévérités</option>
            <option value="critique">Critique</option>
            <option value="avertissement">Avertissement</option>
          </select>
          <button
            type="button"
            className={`btn ${live ? "btn-primary" : ""}`}
            onClick={() => setLive((v) => !v)}
            title="Rafraîchissement automatique toutes les 5 s"
          >
            {live ? "● Temps réel actif" : "○ Temps réel en pause"}
          </button>
          <button type="button" className="btn" onClick={() => load()}>
            Actualiser
          </button>
          <span className="card-subtitle" style={{ marginLeft: "auto" }}>
            {lastRefresh ? `Dernière actualisation : ${lastRefresh}` : ""}
          </span>
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Alertes temps réel</h2>
              <p className="card-subtitle">
                Seuils : temp. moyenne &gt; {thresholds.temperature_avg_c ?? 85} °C · vibration &gt;{" "}
                {thresholds.vibration_mm_s ?? 7} mm/s · pression moyenne &lt;{" "}
                {thresholds.pressure_low_bar ?? 3.2} bar
              </p>
            </div>
            <span className="badge badge-warning">
              {filteredAlerts.length} / {data.alerts?.length || 0}
            </span>
          </div>
          {filteredAlerts.length === 0 ? (
            <div className="empty-state">Aucune alerte ne correspond aux filtres.</div>
          ) : (
            <div className="alert-feed">
              {filteredAlerts.map((alert, idx) => (
                <div
                  key={alert.key || `${alert.machine_id}-${alert.window_end}-${idx}`}
                  className={`alert-item ${alert.severity === "critique" ? "danger" : "warning"}`}
                >
                  <span className="alert-dot" />
                  <div className="alert-main">
                    <div className="alert-title" style={{ display: "flex", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                      <span className="mono">{alert.machine_id}</span>
                      <StatusBadge status={alert.severity === "critique" ? "critique" : "avertissement"}>
                        {alert.severity}
                      </StatusBadge>
                      <span style={{ fontWeight: 500, color: "var(--gray-500)", fontSize: 12 }}>
                        fenêtre {fmtTime(alert.window_start)} → {fmtTime(alert.window_end)}
                      </span>
                    </div>
                    <div className="alert-meta">{alert.message}</div>
                    <div className="alert-meta" style={{ marginTop: 6 }}>
                      Temp. moy. <strong>{Number(alert.avg_temperature).toFixed(1)} °C</strong> (max{" "}
                      {Number(alert.max_temperature).toFixed(1)}) · Vib. moy.{" "}
                      <strong>{Number(alert.avg_vibration).toFixed(2)} mm/s</strong> (max{" "}
                      {Number(alert.max_vibration).toFixed(2)}) · Pression moy.{" "}
                      <strong>{Number(alert.avg_pression).toFixed(2)} bar</strong>
                      {alert.max_panne === 1 ? (
                        <span className="badge badge-danger" style={{ marginLeft: 8 }}>
                          panne dans la fenêtre
                        </span>
                      ) : null}
                      <span style={{ marginLeft: 8 }}>· {fmtNumber(alert.count)} mesures</span>
                    </div>
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">État des machines (HBase)</h2>
              <p className="card-subtitle">
                Dernière mesure par machine, prédiction du modèle sur les 30 dernières minutes
              </p>
            </div>
            <span className="badge badge-info">{filteredStates.length} machine(s)</span>
          </div>
          <div className="table-wrap" style={{ maxHeight: 470, overflowY: "auto" }}>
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
                {filteredStates.map((state) => (
                  <tr key={state.machine_id}>
                    <td className="mono">
                      <strong>{state.machine_id}</strong>
                      <div style={{ fontSize: 10.5, color: "var(--gray-400)" }}>{fmtTime(state.event_time)}</div>
                    </td>
                    <td>
                      <StatusBadge status={state.status}>{STATUS_LABEL[state.status] || state.status}</StatusBadge>
                    </td>
                    <td className="num" style={{ fontWeight: state.temperature > 85 ? 700 : 400, color: state.temperature > 85 ? "var(--danger)" : undefined }}>
                      {Number(state.temperature).toFixed(1)}
                    </td>
                    <td className="num" style={{ fontWeight: state.vibration > 7 ? 700 : 400, color: state.vibration > 7 ? "var(--danger)" : undefined }}>
                      {Number(state.vibration).toFixed(2)}
                    </td>
                    <td className="num" style={{ fontWeight: state.pression < 3.2 ? 700 : 400, color: state.pression < 3.2 ? "var(--danger)" : undefined }}>
                      {Number(state.pression).toFixed(2)}
                    </td>
                    <td>
                      {state.panne === 1 ? (
                        <span className="badge badge-danger">panne</span>
                      ) : (
                        <span className="badge badge-neutral">non</span>
                      )}
                    </td>
                    <td style={{ minWidth: 130 }}>
                      {state.prediction_probability != null ? (
                        <div>
                          <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11.5, marginBottom: 4 }}>
                            <span className={`badge badge-${riskTone(state.prediction_probability)}`}>
                              {(state.prediction_probability * 100).toFixed(0)} %
                            </span>
                            <span style={{ color: "var(--gray-500)" }}>{state.prediction_risk}</span>
                          </div>
                          <div className="progress">
                            <div
                              className={`progress-bar ${
                                state.prediction_probability >= 0.7 ? "danger" : state.prediction_probability >= 0.4 ? "warning" : ""
                              }`}
                              style={{ width: `${Math.min(100, state.prediction_probability * 100)}%` }}
                            />
                          </div>
                        </div>
                      ) : (
                        <span style={{ color: "var(--gray-400)", fontSize: 12 }}>—</span>
                      )}
                    </td>
                  </tr>
                ))}
                {filteredStates.length === 0 && (
                  <tr>
                    <td colSpan={7}>
                      <div className="empty-state">Aucun état machine disponible.</div>
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Machines les plus alertées</h2>
              <p className="card-subtitle">Nombre d'alertes par machine, dont fenêtres critiques</p>
            </div>
          </div>
          {topMachines.length > 0 ? (
            <div className="chart-box">
              <ResponsiveContainer>
                <BarChart data={topMachines} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                  <XAxis dataKey="machine_id" tick={{ fontSize: 10 }} />
                  <YAxis allowDecimals={false} tick={{ fontSize: 10 }} />
                  <Tooltip />
                  <Legend wrapperStyle={{ fontSize: 12 }} />
                  <Bar dataKey="alertes" name="Alertes" fill="#f59e0b" radius={[5, 5, 0, 0]} stackId="a" />
                  <Bar dataKey="critiques" name="Critiques" fill="#dc2626" radius={[5, 5, 0, 0]} stackId="a" />
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : (
            <div className="empty-state">Pas encore d'alertes à agréger.</div>
          )}
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Prédictions en flux (fenêtres 30 min)</h2>
              <p className="card-subtitle">
                Modèle Random Forest appliqué en streaming sur les variables mean/std/max/range
              </p>
            </div>
            <span className="badge badge-purple">{data.predictions?.length || 0}</span>
          </div>
          {predictions.length > 0 ? (
            <div className="table-wrap">
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Machine</th>
                    <th>Fenêtre 30 min</th>
                    <th className="num">Mesures</th>
                    <th className="num">Probabilité</th>
                    <th>Niveau</th>
                  </tr>
                </thead>
                <tbody>
                  {predictions.map((p) => (
                    <tr key={p.key || `${p.machine_id}-${p.window_end}`}>
                      <td className="mono">
                        <strong>{p.machine_id}</strong>
                      </td>
                      <td className="mono" style={{ fontSize: 11 }}>
                        {fmtTime(p.window_start)} → {fmtTime(p.window_end)}
                      </td>
                      <td className="num">{fmtNumber(p.count)}</td>
                      <td className="num">
                        <strong>{(Number(p.probability) * 100).toFixed(1)} %</strong>
                      </td>
                      <td>
                        <StatusBadge status={p.probability >= 0.7 ? "élevé" : p.probability >= 0.4 ? "moyen" : "faible"}>
                          {p.risk_level}
                        </StatusBadge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="empty-state">
              Les prédictions apparaîtront après l'entraînement du modèle (package ML) et le lancement du job
              streaming avec <code>--model-path models/random_forest</code>.
            </div>
          )}
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Chaîne temps réel — Spark Structured Streaming + HBase</h2>
            <p className="card-subtitle">
              Lecture des fichiers CSV complets → déduplication → fenêtres glissantes → alertes / prédictions → HBase
            </p>
          </div>
          <span className="badge badge-info">Architecture</span>
        </div>
        <div className="kv-list">
          <div className="kv-item">
            <div className="kv-label">Source</div>
            <div className="kv-value">CSV atomiques (.tmp → .csv)</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Watermark</div>
            <div className="kv-value">{thresholds.watermark_minutes ?? 10} minutes</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Fenêtre alertes</div>
            <div className="kv-value">5 min glissante / pas 1 min</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Fenêtre ML</div>
            <div className="kv-value">30 min glissante / pas 1 min</div>
          </div>
          <div className="kv-item">
            <div className="kv-label">Stockage</div>
            <div className="kv-value">HBase : machine_state, alerts, predictions</div>
          </div>
        </div>
        <p className="card-subtitle" style={{ marginTop: 12 }}>
          Clé HBase : <code>machine_id#timestamp_inversé</code> (millisecondes inversées sur 13 chiffres) pour que la
          mesure la plus récente soit lue en premier. Les fichiers JSON servent de secours pour l'API et contiennent
          exactement les mêmes enregistrements.
        </p>
      </div>
    </div>
  );
}
