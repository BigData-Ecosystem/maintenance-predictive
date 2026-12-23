import { useEffect, useState } from "react";
import { apiGet } from "./api.js";
import Dashboard from "./pages/Dashboard.jsx";
import Overview from "./pages/Overview.jsx";
import Quality from "./pages/Quality.jsx";
import Machines from "./pages/Machines.jsx";
import Pipeline from "./pages/Pipeline.jsx";
import Warehouse from "./pages/Warehouse.jsx";
import Benchmark from "./pages/Benchmark.jsx";
import Predictions from "./pages/Predictions.jsx";
import Model from "./pages/Model.jsx";
import Alerts from "./pages/Alerts.jsx";
import Realtime from "./pages/Realtime.jsx";

const NAV_GROUPS = [
  {
    label: "Pilotage",
    items: [{ id: "dashboard", label: "Tableau de bord", icon: "fa-tachometer-alt", title: "Tableau de bord", subtitle: "Poste de pilotage global — 5 domaines", component: Dashboard }],
  },
  {
    label: "Données & Qualité",
    items: [
      { id: "overview", label: "Vue d'ensemble", icon: "fa-chart-pie", title: "Vue d'ensemble", subtitle: "Données, générateur calibré et santé du parc", component: Overview },
      { id: "quality", label: "Qualité & Audit", icon: "fa-clipboard-check", title: "Qualité & Audit", subtitle: "Audit qualité, calibration, ingestion et validation", component: Quality },
    ],
  },
  {
    label: "Batch & Machines",
    items: [
      { id: "machines", label: "Machines & stats", icon: "fa-cogs", title: "Machines & statistiques", subtitle: "Nettoyage Pig et agrégats MapReduce par machine et par jour", component: Machines },
      { id: "pipeline", label: "Pipeline batch", icon: "fa-project-diagram", title: "Pipeline batch", subtitle: "Parcours d'une donnée, funnel Pig et export des artefacts", component: Pipeline },
    ],
  },
  {
    label: "Entrepôt & Benchmarks",
    items: [
      { id: "warehouse", label: "Entrepôt Hive", icon: "fa-database", title: "Entrepôt Hive & requêtes", subtitle: "Parquet partitionné, requêtes SQL et validation", component: Warehouse },
      { id: "benchmark", label: "Benchmarks", icon: "fa-stopwatch", title: "Benchmark des formats", subtitle: "CSV vs Parquet vs partitionné : latences, checksums, gains", component: Benchmark },
    ],
  },
  {
    label: "ML & Prédictions",
    items: [
      { id: "predictions", label: "Prédictions ML", icon: "fa-chart-line", title: "Prédictions & modèle ML", subtitle: "Random Forest MLlib : panne dans les 30 prochaines minutes", component: Predictions },
      { id: "model", label: "Modèle & Contrat", icon: "fa-cubes", title: "Modèle & Contrat", subtitle: "Contrat de features, manifeste, validation et parité", component: Model },
    ],
  },
  {
    label: "Temps réel",
    items: [
      { id: "alerts", label: "Alertes temps réel", icon: "fa-bell", title: "Alertes temps réel", subtitle: "Fenêtres glissantes Spark Streaming et état HBase", component: Alerts },
      { id: "realtime", label: "Temps réel & HBase", icon: "fa-broadcast-tower", title: "Temps réel & HBase", subtitle: "États machines, prédictions en flux et seuils", component: Realtime },
    ],
  },
];

const FLAT = NAV_GROUPS.flatMap((g) => g.items);

export default function App() {
  const [active, setActive] = useState("dashboard");
  const [apiStatus, setApiStatus] = useState("checking");
  const current = FLAT.find((item) => item.id === active) || FLAT[0];
  const Page = current.component;

  useEffect(() => {
    let mounted = true;
    apiGet("/api/health")
      .then(() => mounted && setApiStatus("online"))
      .catch(() => mounted && setApiStatus("offline"));
    return () => {
      mounted = false;
    };
  }, []);

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">MP</div>
          <div>
            <div className="brand-title">Maintenance Prédictive</div>
            <div className="brand-subtitle">Usine · 200 machines</div>
          </div>
        </div>
        <nav className="nav">
          {NAV_GROUPS.map((group) => (
            <div key={group.label} className="nav-group">
              <div className="nav-group-label">{group.label}</div>
              {group.items.map((item) => (
                <button
                  key={item.id}
                  type="button"
                  className={`nav-item ${item.id === active ? "active" : ""}`}
                  onClick={() => setActive(item.id)}
                >
                  <span className="nav-icon">{item.icon}</span>
                  <span>{item.label}</span>
                </button>
              ))}
            </div>
          ))}
        </nav>
        <div className="sidebar-footer">
          <div className="pipeline-tag">Batch + Streaming</div>
          <div className="stack-list">HDFS · Pig · MapReduce<br />Spark · HBase · Hive<br />FastAPI · React</div>
        </div>
      </aside>

      <main className="main-panel">
        <header className="topbar">
          <div>
            <h1>{current.title}</h1>
            <p>{current.subtitle}</p>
          </div>
          <div className="topbar-right">
            <span className={`api-pill api-${apiStatus}`}>
              <span className="dot" />
              API {apiStatus === "online" ? "connectée" : apiStatus === "offline" ? "hors ligne" : "…"}
            </span>
            <span className="date-pill">Projet Big Data 5.1</span>
          </div>
        </header>
        <section className="page-content">
          <Page />
        </section>
      </main>
    </div>
  );
}
