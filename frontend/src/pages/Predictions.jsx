import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiGet, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const RISK_TONE = { élevé: "danger", moyen: "warning", faible: "success" };
const COLORS = ["#2563eb", "#0ea5e9", "#14b8a6", "#22c55e", "#84cc16", "#eab308", "#f97316", "#ef4444", "#dc2626", "#9333ea", "#6366f1", "#0891b2"];

function fmtPct(value, digits = 1) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return `${(Number(value) * 100).toFixed(digits)} %`;
}

export default function Predictions() {
  const [model, setModel] = useState(null);
  const [predictions, setPredictions] = useState([]);
  const [summary, setSummary] = useState({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [risk, setRisk] = useState("");
  const [machine, setMachine] = useState("");
  const [actual, setActual] = useState("");
  const [minProb, setMinProb] = useState("0");

  const load = () => {
    setLoading(true);
    Promise.all([
      apiGet("/api/model"),
      apiGet("/api/predictions?limit=300"),
      apiGet("/api/predictions/summary"),
    ])
      .then(([m, p, s]) => {
        setModel(m);
        setPredictions(p.predictions || []);
        setSummary(s.summary || {});
        setError("");
      })
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    load();
  }, []);

  const metrics = model?.metrics || {};
  const confusion = metrics.confusion_matrix || {};
  const thresholds = model?.thresholds || [];
  const features = model?.feature_importance || [];
  const dataset = model?.dataset || {};
  const split = dataset.split || {};
  const params = model?.params || {};

  const machineOptions = useMemo(
    () => Array.from(new Set(predictions.map((p) => p.machine_id))).sort(),
    [predictions]
  );

  const filtered = useMemo(() => {
    let rows = predictions;
    if (risk) rows = rows.filter((p) => p.risk_level === risk);
    if (machine) rows = rows.filter((p) => p.machine_id === machine);
    if (actual === "1") rows = rows.filter((p) => p.actual_label === 1);
    if (actual === "0") rows = rows.filter((p) => p.actual_label === 0);
    if (Number(minProb) > 0) rows = rows.filter((p) => p.probability >= Number(minProb));
    return rows;
  }, [predictions, risk, machine, actual, minProb]);

  const featureChart = useMemo(
    () => features.map((f) => ({ name: f.feature.replace(/_(mean|std|max|range)_30m$/, " $1"), importance: Number(f.importance) })),
    [features]
  );

  if (loading && !model) return <PageState loading={loading} error={error} onRetry={load} />;
  if (error) return <PageState loading={false} error={error} onRetry={load} />;

  if (!model?.available) {
    return (
      <div className="page">
        <div className="card" style={{ borderLeft: "4px solid var(--warning-dark)" }}>
          <strong>Modèle non entraîné pour le moment.</strong>
          <p className="card-subtitle" style={{ marginTop: 6 }}>
            Lancez le nettoyage (<code>make pig</code>) puis l'entraînement MLlib :{" "}
            <code>bash deploy/scripts/run_ml.sh</code> (ou <code>make ml</code>). Les artefacts{" "}
            <code>model_metrics.json</code> et <code>predictions.json</code> seront écrits dans{" "}
            <code>data/artifacts/</code>.
          </p>
        </div>
      </div>
    );
  }

  const totalCM = (confusion.tp || 0) + (confusion.fp || 0) + (confusion.fn || 0) + (confusion.tn || 0);
  const cmCell = (value, label, tone) => (
    <div
      className="card"
      style={{
        background: tone,
        border: "1px solid var(--gray-200)",
        padding: "14px 16px",
        textAlign: "center",
      }}
    >
      <div style={{ fontSize: 12, color: "var(--gray-600)", fontWeight: 600 }}>{label}</div>
      <div style={{ fontSize: 26, fontWeight: 800, color: "var(--gray-900)", marginTop: 4 }}>{fmtNumber(value)}</div>
      <div style={{ fontSize: 11, color: "var(--gray-500)" }}>{totalCM ? fmtPct((value || 0) / totalCM) : "—"}</div>
    </div>
  );

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="AUC ROC"
          value={metrics.auc_roc != null ? Number(metrics.auc_roc).toFixed(3) : "—"}
          hint="Random Forest pondéré · split temporel"
          tone="success"
          icon="fa-chart-line"
        />
        <StatCard
          label="AUC PR"
          value={metrics.auc_pr != null ? Number(metrics.auc_pr).toFixed(3) : "—"}
          hint="Sensible au déséquilibre (classe panne rare)"
          tone="purple"
          icon="fa-dot-circle"
        />
        <StatCard
          label="Rappel (seuil 0,5)"
          value={fmtPct(metrics.recall)}
          hint={`Précision ${fmtPct(metrics.precision)} · F1 ${metrics.f1 != null ? Number(metrics.f1).toFixed(3) : "—"}`}
          tone="warning"
          icon="fa-flag"
        />
        <StatCard
          label="Exactitude"
          value={fmtPct(metrics.accuracy)}
          hint={`${fmtNumber(dataset.test_rows)} fenêtres de test · ${fmtNumber(dataset.test_positives)} pannes`}
          tone="success"
          icon="fa-check-circle"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Matrice de confusion — test</h2>
              <p className="card-subtitle">
                Seuil 0,5 · {fmtNumber(dataset.feature_windows)} fenêtres 30 min construites ·{" "}
                {fmtNumber(dataset.feature_positives)} positives
              </p>
            </div>
            <span className="badge badge-info">test {fmtNumber(dataset.test_rows)}</span>
          </div>
          <div className="grid grid-2" style={{ gap: 12 }}>
            {cmCell(confusion.tp, "Vrais positifs (TP)", "#dcfce7")}
            {cmCell(confusion.fn, "Faux négatifs (FN)", "#fef3c7")}
            {cmCell(confusion.fp, "Faux positifs (FP)", "#fee2e2")}
            {cmCell(confusion.tn, "Vrais négatifs (TN)", "#e0f2fe")}
          </div>
          <div className="kv-list" style={{ marginTop: 16 }}>
            <div className="kv-item">
              <div className="kv-label">Entraînement</div>
              <div className="kv-value">
                {fmtNumber(dataset.train_rows)} fenêtres · {fmtNumber(dataset.train_positives)} positives ·{" "}
                {fmtPct(dataset.train_positive_rate, 2)}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Test</div>
              <div className="kv-value">
                {fmtNumber(dataset.test_rows)} fenêtres · {fmtNumber(dataset.test_positives)} positives ·{" "}
                {fmtPct(dataset.test_positive_rate, 2)}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Split temporel</div>
              <div className="kv-value">
                {split.strategy || "—"} · train {Array.isArray(split.train_dates) ? split.train_dates.join(", ") : "—"}{" "}
                → test {Array.isArray(split.test_dates) ? split.test_dates.join(", ") : "—"}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Pondération classes</div>
              <div className="kv-value">
                positifs ×{params.weight?.weights?.["1"] ?? "—"} · négatifs ×{params.weight?.weights?.["0"] ?? "—"}
                {params.weight?.counts ? ` (${fmtNumber(params.weight.counts["1"])} pos / ${fmtNumber(params.weight.counts["0"])} nég)` : ""}
              </div>
            </div>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Importance des variables</h2>
              <p className="card-subtitle">12 variables : moyenne, écart-type, max et étendue sur 30 min</p>
            </div>
            <span className="badge badge-info">{features.length} variables</span>
          </div>
          {featureChart.length > 0 ? (
            <div className="chart-box tall">
              <ResponsiveContainer>
                <BarChart data={featureChart} layout="vertical" margin={{ top: 4, right: 18, left: 10, bottom: 4 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                  <XAxis type="number" tick={{ fontSize: 10 }} tickFormatter={(v) => `${Math.round(v * 100)} %`} />
                  <YAxis type="category" dataKey="name" width={145} tick={{ fontSize: 10 }} />
                  <Tooltip formatter={(v) => `${(Number(v) * 100).toFixed(1)} %`} />
                  <Bar dataKey="importance" name="Importance" radius={[0, 5, 5, 0]}>
                    {featureChart.map((_, idx) => (
                      <Cell key={idx} fill={COLORS[idx % COLORS.length]} />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : (
            <div className="empty-state">Importances non disponibles.</div>
          )}
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Seuils de probabilité</h2>
              <p className="card-subtitle">Compromis rappel / précision sur les fenêtres de test</p>
            </div>
            <span className="badge badge-warning">alerte à 0,7</span>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th className="num">Seuil</th>
                  <th className="num">TP</th>
                  <th className="num">FP</th>
                  <th className="num">FN</th>
                  <th className="num">Rappel</th>
                  <th className="num">Précision</th>
                  <th className="num">F1</th>
                </tr>
              </thead>
              <tbody>
                {thresholds.map((t) => (
                  <tr key={t.threshold} style={Number(t.threshold) === 0.5 ? { background: "#f8fafc" } : undefined}>
                    <td className="num"><strong>{Number(t.threshold).toFixed(2)}</strong></td>
                    <td className="num">{fmtNumber(t.tp)}</td>
                    <td className="num">{fmtNumber(t.fp)}</td>
                    <td className="num">{fmtNumber(t.fn)}</td>
                    <td className="num">{fmtPct(t.recall)}</td>
                    <td className="num">{fmtPct(t.precision)}</td>
                    <td className="num">{Number(t.f1 || 0).toFixed(3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="card-subtitle" style={{ marginTop: 12 }}>
            Le rappel est limité sur l'échantillon 2 jours (un seul épisode de panne en entraînement) ; il augmente
            nettement avec le jeu complet 7 jours (200 pannes).
          </p>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Fenêtres à risque (test)</h2>
              <p className="card-subtitle">
                {fmtNumber(summary.total)} fenêtres exportées · {fmtNumber(summary.machines)} machines ·{" "}
                {fmtNumber(summary.high_risk)} à risque élevé (≥ 0,7)
              </p>
            </div>
            <StatusBadge status="streaming">
              {summary.top_prediction
                ? `top ${summary.top_prediction.machine_id} ${(Number(summary.top_prediction.probability) * 100).toFixed(1)} %`
                : "aucune prédiction"}
            </StatusBadge>
          </div>
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-label">Risque élevé</div>
              <div className="kv-value">
                {fmtNumber(summary.high_risk)} fenêtres · machines {summary.high_risk_machines?.join(", ") || "—"}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Risque moyen</div>
              <div className="kv-value">{fmtNumber(summary.medium_risk)} fenêtres (0,4 ≤ p &lt; 0,7)</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Risque faible</div>
              <div className="kv-value">{fmtNumber(summary.low_risk)} fenêtres</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Top fenêtres</div>
              <div className="kv-value">
                {(summary.top_machines || []).slice(0, 6).map((m) => (
                  <span key={m.machine_id} className="badge badge-danger" style={{ marginRight: 6 }}>
                    {m.machine_id} · {(Number(m.max_probability) * 100).toFixed(0)} %
                  </span>
                ))}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Modèle</div>
              <div className="kv-value">
                {model.model} · {params.numTrees} arbres · profondeur {params.maxDepth} · {params.featureWindow} /{" "}
                {params.featureSlide}
              </div>
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Prédictions détaillées — fenêtres de test</h2>
            <p className="card-subtitle">
              Étiquette réelle = 1 si une panne démarre dans les 30 minutes suivant la fenêtre
            </p>
          </div>
          <span className="badge badge-info">
            {filtered.length} / {predictions.length}
          </span>
        </div>
        <div className="filter-row">
          <select className="select-input" value={machine} onChange={(e) => setMachine(e.target.value)}>
            <option value="">Toutes les machines</option>
            {machineOptions.map((id) => (
              <option key={id} value={id}>
                {id}
              </option>
            ))}
          </select>
          <select className="select-input" value={risk} onChange={(e) => setRisk(e.target.value)}>
            <option value="">Tous les risques</option>
            <option value="élevé">Élevé (≥ 0,7)</option>
            <option value="moyen">Moyen (0,4 – 0,7)</option>
            <option value="faible">Faible (&lt; 0,4)</option>
          </select>
          <select className="select-input" value={actual} onChange={(e) => setActual(e.target.value)}>
            <option value="">Toutes les étiquettes réelles</option>
            <option value="1">Panne réelle (label=1)</option>
            <option value="0">Pas de panne (label=0)</option>
          </select>
          <select className="select-input" value={minProb} onChange={(e) => setMinProb(e.target.value)}>
            <option value="0">Toutes probabilités</option>
            <option value="0.4">≥ 40 %</option>
            <option value="0.7">≥ 70 %</option>
            <option value="0.9">≥ 90 %</option>
          </select>
        </div>
        <div className="table-wrap" style={{ maxHeight: 520, overflowY: "auto" }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Machine</th>
                <th>Fenêtre 30 min</th>
                <th className="num">Mesures</th>
                <th className="num">Probabilité</th>
                <th>Risque</th>
                <th>Prédiction</th>
                <th>Réel</th>
              </tr>
            </thead>
            <tbody>
              {filtered.slice(0, 150).map((p) => (
                <tr key={p.key || `${p.machine_id}-${p.window_end}`}>
                  <td className="mono"><strong>{p.machine_id}</strong></td>
                  <td className="mono" style={{ fontSize: 11 }}>
                    {p.window_start} → {p.window_end}
                  </td>
                  <td className="num">{fmtNumber(p.count)}</td>
                  <td className="num">
                    <div style={{ display: "flex", alignItems: "center", gap: 8, justifyContent: "flex-end" }}>
                      <span><strong>{fmtPct(p.probability)}</strong></span>
                      <div className="progress" style={{ width: 70 }}>
                        <div
                          className={`progress-bar ${p.probability >= 0.7 ? "danger" : p.probability >= 0.4 ? "warning" : ""}`}
                          style={{ width: `${Math.min(100, p.probability * 100)}%` }}
                        />
                      </div>
                    </div>
                  </td>
                  <td><StatusBadge status={p.risk_level}>{p.risk_level}</StatusBadge></td>
                  <td>{p.prediction === 1 ? <span className="badge badge-danger">panne</span> : <span className="badge badge-neutral">non</span>}</td>
                  <td>{p.actual_label === 1 ? <span className="badge badge-danger">panne</span> : <span className="badge badge-neutral">non</span>}</td>
                </tr>
              ))}
              {filtered.length === 0 && (
                <tr>
                  <td colSpan={7}>
                    <div className="empty-state">Aucune prédiction ne correspond aux filtres.</div>
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
        {filtered.length > 150 && (
          <p className="card-subtitle" style={{ marginTop: 8 }}>
            150 lignes affichées sur {filtered.length} (l'API renvoie jusqu'à 1000 lignes via{" "}
            <code>/api/predictions?limit=...</code>).
          </p>
        )}
      </div>
    </div>
  );
}
