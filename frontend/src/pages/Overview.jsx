import { useEffect, useState } from "react";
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

const COLORS = ["#2563eb", "#0ea5e9", "#7c3aed", "#f59e0b", "#ef4444", "#10b981"];

const FALLBACK = {
  generator: {},
  dataset1_profile: {},
  cleaning: {},
  pipeline: [],
};

export default function Overview() {
  const [data, setData] = useState(FALLBACK);
  const [ingest, setIngest] = useState({});
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = () => {
    setLoading(true);
    setError("");
    apiGet("/api/overview")
      .then((res) => setData({ ...FALLBACK, ...res }))
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    apiGet("/api/ingest/status")
      .then(setIngest)
      .catch(() => setIngest({}));
  }, []);

  useEffect(load, []);

  if (loading || error) return <PageState loading={loading} error={error} onRetry={load} />;

  const gen = data.generator || {};
  const profile = data.dataset1_profile || {};
  const cleaning = data.cleaning || {};
  const failureTypes = Object.entries(profile?.label_distribution?.failure_type_counts || {}).map(
    ([name, value]) => ({ name, value })
  );
  const rows = Number(gen.rows_total || 0);
  const failures = Number(gen.failure_events || 0);
  const panneRows = Number(gen.positive_panne_rows || 0);
  const panneRate = rows > 0 ? panneRows / rows : 0;
  const cleanRate = cleaning.clean_rate ?? null;
  const sensorRows = [
    { key: "temperature", label: "Température (°C)", unit: "°C", normal: "60 ± 3", ramp: "+22 à +38" },
    { key: "vibration", label: "Vibration (mm/s)", unit: "mm/s", normal: "2,0 ± 0,15", ramp: "+4,5 à +7,5" },
    { key: "pression", label: "Pression (bar)", unit: "bar", normal: "5,0 ± 0,12", ramp: "−1,6 à −2,4" },
  ];

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Machines simulées"
          value={fmtNumber(gen.machines)}
          hint={gen.mode === "full" ? "Parc complet · 200 machines cibles" : `Mode ${gen.mode || "sample"} · cible 200 machines`}
          icon="fa-cogs"
        />
        <StatCard
          label="Lignes générées"
          value={fmtNumber(rows)}
          hint={`${fmtNumber(gen.expected_base_rows)} mesures + doublons (${fmtNumber(gen.duplicates_injected)})`}
          tone="success"
          icon="fa-th-large"
        />
        <StatCard
          label="Pannes simulées"
          value={fmtNumber(failures)}
          hint={`${fmtNumber(panneRows)} lignes en panne (${(panneRate * 100).toFixed(2)} %)`}
          tone="danger"
          icon="fa-exclamation-triangle"
        />
        <StatCard
          label="Nettoyage Pig"
          value={cleanRate !== null ? `${(cleanRate * 100).toFixed(1)} %` : "—"}
          hint={
            cleanRate !== null
              ? `${fmtNumber(cleaning.clean_rows)} lignes propres sur ${fmtNumber(cleaning.raw_rows)}`
              : "Lancer le pipeline batch pour obtenir le taux"
          }
          tone="purple"
          icon="fa-check-circle"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Parcours d'une donnée — 8 étapes</h2>
              <p className="card-subtitle">
                Deux chemins : batch (étapes 2 à 6) et temps réel (étapes 7 et 8)
              </p>
            </div>
            <span className="badge badge-info">Architecture</span>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>#</th>
                  <th>Étape</th>
                  <th>Outil</th>
                  <th>Responsable</th>
                  <th>Détail</th>
                </tr>
              </thead>
              <tbody>
                {(data.pipeline || []).map((step) => (
                  <tr key={step.step}>
                    <td className="mono">{step.step}</td>
                    <td><strong>{step.name}</strong></td>
                    <td><span className="badge badge-neutral">{step.tool}</span></td>
                    <td>{step.owner}</td>
                    <td style={{ color: "var(--gray-500)" }}>{step.detail}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Dataset #1 → générateur calibré</h2>
              <p className="card-subtitle">
                {profile.rows
                  ? `${fmtNumber(profile.rows)} lignes source · ${profile.machines} machines · ${profile.license || "CC0"}`
                  : "Profil Dataset #1 non chargé"}
              </p>
            </div>
            <span className="badge badge-success">Augmenté</span>
          </div>
          {failureTypes.length > 0 ? (
            <div className="chart-box">
              <ResponsiveContainer>
                <BarChart data={failureTypes} margin={{ top: 10, right: 16, left: 0, bottom: 34 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                  <XAxis dataKey="name" tick={{ fontSize: 10 }} angle={-18} textAnchor="end" interval={0} height={55} />
                  <YAxis tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Bar dataKey="value" radius={[6, 6, 0, 0]}>
                    {failureTypes.map((entry, idx) => (
                      <Cell key={entry.name} fill={COLORS[idx % COLORS.length]} />
                    ))}
                  </Bar>
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : (
            <div className="empty-state">Aucune distribution de pannes dans le profil source.</div>
          )}
          <p className="card-subtitle" style={{ marginTop: 10 }}>
            {profile.why_not_direct_copy || "Les modes de panne de Dataset #1 guident le générateur."}
          </p>
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Calibration du générateur</h2>
              <p className="card-subtitle">Schéma commun : machine_id, event_time, temperature, vibration, pression, panne</p>
            </div>
            <span className="badge badge-info">Paramètres</span>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Mesure</th>
                  <th>Normal</th>
                  <th>Dégradation (1–4 h)</th>
                  <th>Seuil d'alerte</th>
                </tr>
              </thead>
              <tbody>
                {sensorRows.map((s) => (
                  <tr key={s.key}>
                    <td><strong>{s.label}</strong></td>
                    <td className="mono">{s.normal}</td>
                    <td className="mono">{s.ramp}</td>
                    <td className="mono">
                      {s.key === "temperature" ? "moy. > 85 °C" : s.key === "vibration" ? "> 7 mm/s" : "< 3,2 bar"}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Cadence</div>
              <div className="kv-value">{gen.interval_seconds ? `1 mesure / ${gen.interval_seconds} s` : "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Durée</div>
              <div className="kv-value">{gen.days ? `${gen.days} jours` : "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Doublons injectés</div>
              <div className="kv-value">{fmtNumber(gen.duplicates_injected)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Cellules manquantes</div>
              <div className="kv-value">{fmtNumber(gen.missing_cells_injected)}</div>
            </div>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Qualité & volumétrie</h2>
              <p className="card-subtitle">Impact du générateur et du nettoyage Pig</p>
            </div>
            <span className="badge badge-warning">Qualité</span>
          </div>
          <div className="grid grid-2" style={{ marginBottom: 16 }}>
            <div className="kv-item">
              <div className="kv-label">Volume brut</div>
              <div className="kv-value">
                {Object.values(gen.files || {}).reduce((acc, f) => acc + (f.bytes || 0), 0) > 0
                  ? `${(Object.values(gen.files).reduce((acc, f) => acc + (f.bytes || 0), 0) / 1e6).toFixed(1)} MB`
                  : "—"}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Lignes en panne</div>
              <div className="kv-value">{fmtNumber(panneRows)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Lignes brutes (Pig)</div>
              <div className="kv-value">{cleaning.raw_rows ? fmtNumber(cleaning.raw_rows) : "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Lignes propres</div>
              <div className="kv-value">{cleaning.clean_rows ? fmtNumber(cleaning.clean_rows) : "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Fichiers ingérés HDFS</div>
              <div className="kv-value">
                {ingest.files ? `${fmtNumber(ingest.files)} · SHA-256 ${ingest.rows_contract_ok ? "vérifié" : "—"}` : "—"}
              </div>
            </div>
          </div>
          {cleanRate !== null ? (
            <div>
              <div style={{ display: "flex", justifyContent: "space-between", fontSize: 12, marginBottom: 6 }}>
                <span>Taux de lignes conservées après nettoyage</span>
                <strong>{(cleanRate * 100).toFixed(2)} %</strong>
              </div>
              <div className="progress">
                <div className="progress-bar" style={{ width: `${Math.min(100, cleanRate * 100)}%` }} />
              </div>
              <p className="card-subtitle" style={{ marginTop: 10 }}>
                Doublons supprimés : {fmtNumber(cleaning.duplicates_removed)} · Lignes invalides / manquantes retirées :{" "}
                {fmtNumber(cleaning.invalid_rows_removed)}
              </p>
            </div>
          ) : (
            <div className="empty-state">
              Les métriques de nettoyage apparaîtront ici après l'exécution de Pig sur l'historique.
            </div>
          )}
          <div className="pill-row" style={{ marginTop: 14 }}>
            <span className="badge badge-neutral">Schéma CSV</span>
            <span className="badge badge-neutral">Doublons</span>
            <span className="badge badge-neutral">Valeurs manquantes</span>
            <span className="badge badge-neutral">Mesures en retard</span>
          </div>
        </div>
      </div>
    </div>
  );
}
