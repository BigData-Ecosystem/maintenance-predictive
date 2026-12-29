// Accueil — Tableau de bord global (noyau commun assemblé par les 5 membres).
// Agrége les KPI de tous les domaines (Données, Batch, Entrepôt, ML, Temps réel)
// et affiche les cinq sections de commandement (une par membre).
import { useEffect, useState } from "react";
import { apiGet, fmtNumber, fmtPercent } from "../api.js";
import StatCard from "../components/StatCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";
import DashboardQuality from "../sections/DashboardQuality.jsx";
import DashboardBatch from "../sections/DashboardBatch.jsx";
import DashboardWarehouse from "../sections/DashboardWarehouse.jsx";
import DashboardModel from "../sections/DashboardModel.jsx";
import DashboardRealtime from "../sections/DashboardRealtime.jsx";

const EMPTY = {
  generator: {},
  cleaning: {},
  stats: {},
  model: {},
  alerts: {},
  pipeline: [],
};

export default function Dashboard() {
  const [data, setData] = useState(EMPTY);
  const [apiStatus, setApiStatus] = useState("checking");
  const [error, setError] = useState("");

  useEffect(() => {
    apiGet("/api/overview")
      .then((res) => {
        setData({ ...EMPTY, ...res });
        setError("");
        setApiStatus("online");
      })
      .catch((err) => {
        setError(err.message);
        setApiStatus("offline");
      });
  }, []);

  const gen = data.generator || {};
  const cleaning = data.cleaning || {};
  const stats = data.stats || {};
  const model = data.model || {};
  const alerts = data.alerts || {};
  const metrics = model.metrics || {};
  const cleanRate = Number(cleaning.clean_rate || 0);
  const steps = data.pipeline || [];

  return (
    <div className="page">
      <div className="card hero-card" data-tour="dashboard-hero">
        <div className="hero-row">
          <div>
            <div className="hero-kicker">
              <span className="badge badge-info">{gen.mode === "full" ? "Parc complet 200 machines" : "Échantillon démo"}</span>
              <span className="badge badge-neutral">12 M lignes cibles (full)</span>
              <StatusBadge status={apiStatus === "online" ? "ok" : "échec"}>
                API {apiStatus === "online" ? "connectée" : apiStatus === "offline" ? "hors ligne" : "…"}
              </StatusBadge>
            </div>
            <h1 className="hero-title">Usine 4.0 — Poste de pilotage</h1>
            <p className="hero-subtitle">
              Maintenance prédictive de bout en bout : HDFS → Pig → Hadoop Streaming → Hive/Parquet → Spark MLlib →
              Spark Structured Streaming → HBase, piloté par une API FastAPI.
            </p>
          </div>
          <div className="hero-stack">
            <div className="stack-box">HDFS · Pig · MapReduce</div>
            <div className="stack-box">Hive · Spark · HBase</div>
            <div className="stack-box">FastAPI · React</div>
          </div>
        </div>
        {error && (
          <p className="card-subtitle" style={{ marginTop: 10, color: "#b91c1c" }}>
            {error} — vérifiez que le backend est démarré (docker compose up -d backend).
          </p>
        )}
      </div>

      <div className="grid grid-4" data-tour="dashboard-kpis">
        <StatCard
          label="Lignes générées"
          value={fmtNumber(gen.rows_total)}
          hint={`${fmtNumber(gen.machines)} machines · ${fmtNumber(gen.days)} jour(s) · intervalle ${gen.interval_seconds} s`}
          icon="▤"
        />
        <StatCard
          label="Pannes simulées"
          value={fmtNumber(gen.failure_events)}
          hint={`${fmtNumber(gen.positive_panne_rows)} lignes en panne (${fmtPercent(gen.positive_panne_rows && gen.rows_total ? gen.positive_panne_rows / gen.rows_total : 0, 2)})`}
          tone="danger"
          icon="⚠"
        />
        <StatCard
          label="Lignes propres (Pig)"
          value={fmtNumber(cleaning.clean_rows)}
          hint={`${fmtPercent(cleanRate, 1)} conservées sur ${fmtNumber(cleaning.raw_rows)}`}
          tone="success"
          icon="✓"
        />
        <StatCard
          label="AUC ROC (MLlib)"
          value={Number(metrics.auc_roc ?? 0).toFixed(3)}
          hint={`${fmtNumber(stats.machine_days ?? stats.total_machine_days)} machine-jours · ${fmtNumber(alerts.total_alerts)} alertes temps réel`}
          tone="purple"
          icon="◬"
        />
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Poste de pilotage — 5 domaines</h2>
            <p className="card-subtitle">Chaque carte est pilotée par un membre de l'équipe (voir docs/role-maps/)</p>
          </div>
          <span className="badge badge-neutral">batch + streaming</span>
        </div>
        <div className="grid grid-2">
          <DashboardQuality />
          <DashboardBatch />
          <DashboardWarehouse />
          <DashboardModel />
          <DashboardRealtime />
        </div>
      </div>

      <div className="card" data-tour="dashboard-flow">
        <div className="card-header">
          <div>
            <h2 className="card-title">Parcours de la donnée</h2>
            <p className="card-subtitle">Les 8 étapes orchestrées, du générateur calibré au stockage temps réel</p>
          </div>
          <span className="badge badge-info">{steps.length} étapes</span>
        </div>
        <div className="steps-row">
          {steps.map((step) => (
            <div key={step.step} className="step-chip">
              <div className="step-num">{step.step}</div>
              <div className="step-name">{step.name}</div>
              <div className="step-tool">{step.tool}</div>
              <div className="step-owner">{step.owner}</div>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
