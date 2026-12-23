// Page Modèle & Contrat — Naoufal (slice ML & Prédictions).
// Contrat de features (ml/features.py), validation du manifeste du modèle et
// parité features hors-ligne / streaming (ml/parity_check.py).
import { useEffect, useState } from "react";
import { apiGet, fmtNumber, fmtPercent } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import SectionHeader from "../components/SectionHeader.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = { model: {}, contract: {}, manifest: {}, validation: {}, parity: {}, features: [] };

export default function Model() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = () => {
    setLoading(true);
    Promise.all([apiGet("/api/model"), apiGet("/api/model/features")])
      .then(([m, f]) =>
        setData({
          model: m,
          contract: f.contract || {},
          manifest: f.manifest || {},
          validation: f.validation || {},
          parity: f.parity || {},
          features: f.features || [],
          features_available: f.available,
        })
      )
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(load, []);

  if (loading || error) return <PageState loading={loading} error={error} onRetry={load} />;

  const model = data.model || {};
  const contract = data.contract || {};
  const manifest = data.manifest || {};
  const validation = data.validation || {};
  const parity = data.parity || {};
  const comparison = parity.comparison || {};
  const definitions = Array.isArray(contract.definitions) ? contract.definitions : [];
  const checks = Array.isArray(validation.checks) ? validation.checks : [];
  const deployment = contract.deployment || {};
  const riskLevels = deployment.risk_levels || {};
  const label = contract.label || {};
  const split = contract.split || {};
  const weights = contract.weights || {};
  const params = model.params || {};
  const dataset = model.dataset || {};
  const metrics = model.metrics || {};

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Manifeste modèle"
          value={manifest.schema ? "Présent" : "—"}
          hint={`${manifest.model?.type || "—"} · ${manifest.model?.kind || "—"}`}
          tone="success"
          icon="fa-cubes"
        />
        <StatCard
          label="Validation du contrat"
          value={validation.valid ? "Valide" : "Invalide"}
          hint={`${validation.checks_passed}/${validation.checks_total} contrôles`}
          tone={validation.valid ? "success" : "danger"}
          icon="fa-check-circle"
        />
        <StatCard
          label="Parité offline / streaming"
          value={parity.valid ? "Identique" : "Écart détecté"}
          hint={`${fmtNumber(comparison.windows_offline)} fenêtres · écart max ${comparison.max_abs_diff ?? "—"}`}
          tone={parity.valid ? "success" : "danger"}
          icon="fa-exchange-alt"
        />
        <StatCard
          label="Seuil de déploiement"
          value={fmtNumber(deployment.default_threshold, 1)}
          hint={`Fenêtre ${deployment.feature_window} · pas ${deployment.feature_slide} · min_count ${contract.min_count}`}
          tone="purple"
          icon="fa-chart-line"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Contrat de features"
            subtitle="12 variables : moyenne, écart-type, max et étendue sur 30 min par capteur"
            badge={`${contract.feature_count || 0} features`}
          />
          <div className="pill-row">
            {(contract.sensors || []).map((s) => (
              <span key={s} className="badge badge-info">{s}</span>
            ))}
            {(contract.stats || []).map((s) => (
              <span key={s} className="badge badge-neutral">{s}_30m</span>
            ))}
          </div>
          <div className="table-wrap" style={{ marginTop: 14, maxHeight: 320, overflowY: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Variable</th>
                  <th>Capteur</th>
                  <th>Statistique</th>
                  <th>Définition</th>
                </tr>
              </thead>
              <tbody>
                {definitions.map((d) => (
                  <tr key={d.name}>
                    <td className="mono"><strong>{d.name}</strong></td>
                    <td>{d.sensor}</td>
                    <td>{d.stat}</td>
                    <td style={{ color: "var(--gray-500)", fontSize: 12 }}>{d.definition}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Label</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500 }}>{label.definition || label.name}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Horizon</div>
              <div className="kv-value">{label.horizon_minutes} minutes</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Split temporel</div>
              <div className="kv-value">{split.strategy || "—"} · sans fuite {split.leakage_free ? "✓" : "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Pondération</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500 }}>
                {weights.strategy || "—"} · max {weights.default_max_weight ?? weights.max_weight}
              </div>
            </div>
          </div>
        </div>

        <div className="card">
          <SectionHeader
            title="Parité features hors-ligne / streaming"
            subtitle="ml/parity_check.py recalculé en Python pur puis comparé au chemin Spark"
            badge={`${fmtNumber(parity.summary?.windows)} fenêtres`}
          />
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-label">Fenêtres offline</div>
              <div className="kv-value">{fmtNumber(comparison.windows_offline)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Fenêtres streaming</div>
              <div className="kv-value">{fmtNumber(comparison.windows_streaming)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Écart maximal</div>
              <div className="kv-value">{comparison.max_abs_diff ?? "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Tolérance</div>
              <div className="kv-value">{comparison.tolerance ?? "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Clés identiques</div>
              <div className="kv-value">
                <StatusBadge status={comparison.keys_match ? "ok" : "échec"}>{comparison.keys_match ? "oui" : "non"}</StatusBadge>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Vecteurs identiques</div>
              <div className="kv-value">
                <StatusBadge status={comparison.features_match ? "ok" : "échec"}>{comparison.features_match ? "oui" : "non"}</StatusBadge>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Fenêtres manquantes</div>
              <div className="kv-value">{fmtNumber(comparison.missing_windows)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Fenêtres en trop</div>
              <div className="kv-value">{fmtNumber(comparison.extra_windows)}</div>
            </div>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Échantillon analysé</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500 }}>
                {fmtNumber(parity.summary?.rows_valid)} lignes valides / {fmtNumber(parity.summary?.rows_invalid)} invalides ·{" "}
                {fmtNumber(parity.summary?.machines)} machines
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Source</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500 }}>{parity.sources?.input || "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Manifeste</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500 }}>{parity.sources?.manifest || "—"}</div>
            </div>
          </div>
          {(parity.checks || []).length > 0 && (
            <div className="table-wrap" style={{ marginTop: 14 }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Contrôle parité</th>
                    <th>Résultat</th>
                    <th>Détail</th>
                  </tr>
                </thead>
                <tbody>
                  {parity.checks.map((c) => (
                    <tr key={c.name}>
                      <td className="mono">{c.name}</td>
                      <td>
                        <StatusBadge status={c.ok ? "ok" : "échec"}>{c.ok ? "ok" : "échec"}</StatusBadge>
                      </td>
                      <td style={{ color: "var(--gray-500)" }}>{c.detail || ""}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Validation du manifeste (contrat)"
            subtitle="model_manifest.json contrôlé contre le contrat de features"
            badge={`${validation.checks_passed}/${validation.checks_total}`}
          />
          <div className="table-wrap" style={{ maxHeight: 360, overflowY: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Contrôle</th>
                  <th>Résultat</th>
                  <th>Détail</th>
                </tr>
              </thead>
              <tbody>
                {checks.map((c, idx) => (
                  <tr key={`${c.name}-${idx}`}>
                    <td className="mono">{c.name}</td>
                    <td>
                      <StatusBadge status={c.ok ? "ok" : "échec"}>{c.ok ? "ok" : "échec"}</StatusBadge>
                    </td>
                    <td style={{ color: "var(--gray-500)" }}>{c.detail || ""}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <SectionHeader
            title="Entraînement & déploiement"
            subtitle="Hyperparamètres, volumes et niveaux de risque"
            badge={params.numTrees ? `${params.numTrees} arbres` : "modèle"}
          />
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-label">Fenêtres 30 min</div>
              <div className="kv-value">{fmtNumber(dataset.feature_windows)} ({fmtNumber(dataset.feature_positives)} positives)</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Train / test</div>
              <div className="kv-value">{fmtNumber(dataset.train_rows)} / {fmtNumber(dataset.test_rows)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">AUC ROC / PR</div>
              <div className="kv-value">{Number(metrics.auc_roc ?? 0).toFixed(3)} / {Number(metrics.auc_pr ?? 0).toFixed(3)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Rappel (0,5)</div>
              <div className="kv-value">{fmtPercent(metrics.recall)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Profondeur</div>
              <div className="kv-value">{params.maxDepth} (maxBins {params.maxBins})</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Seeds / param</div>
              <div className="kv-value">seed {params.seed} · minCount {params.minCount}</div>
            </div>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Niveaux de risque</div>
              <div className="kv-value" style={{ display: "flex", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
                {Object.entries(riskLevels).map(([level, thr]) => (
                  <span key={level} className={`badge ${level === "élevé" ? "badge-danger" : level === "moyen" ? "badge-warning" : "badge-success"}`}>
                    {level} ≥ {Number(thr).toFixed(1)}
                  </span>
                ))}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Modèle sauvegardé</div>
              <div className="kv-value" style={{ fontSize: 12, fontWeight: 500 }}>
                {manifest.model?.path || "—"} · {manifest.model?.persisted ? "persisté" : "non persisté"}
              </div>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
