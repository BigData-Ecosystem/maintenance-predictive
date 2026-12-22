import { useEffect, useState } from "react";
import { apiGet } from "./api.js";
import Overview from "./pages/Overview.jsx";
import Machines from "./pages/Machines.jsx";
import Alerts from "./pages/Alerts.jsx";
import Predictions from "./pages/Predictions.jsx";
import Warehouse from "./pages/Warehouse.jsx";

const NAV = [
  {
    id: "overview",
    label: "Vue d'ensemble",
    icon: "◈",
    title: "Vue d'ensemble",
    subtitle: "Données, qualité et santé du parc",
    component: Overview,
  },
  {
    id: "machines",
    label: "Machines & stats",
    icon: "⚙",
    title: "Machines & statistiques",
    subtitle: "Nettoyage Pig et agrégats MapReduce par machine et par jour",
    component: Machines,
  },
  {
    id: "alerts",
    label: "Alertes temps réel",
    icon: "◉",
    title: "Alertes temps réel",
    subtitle: "Fenêtres glissantes Spark Streaming et état HBase",
    component: Alerts,
  },
  {
    id: "predictions",
    label: "Prédictions ML",
    icon: "◬",
    title: "Prédictions & modèle ML",
    subtitle: "Random Forest MLlib : panne dans les 30 prochaines minutes",
    component: Predictions,
  },
  {
    id: "warehouse",
    label: "Entrepôt & benchmarks",
    icon: "▤",
    title: "Entrepôt Hive & benchmarks",
    subtitle: "Parquet partitionné, requêtes et comparaison des formats",
    component: Warehouse,
  },
];

export default function App() {
  const [active, setActive] = useState("overview");
  const [apiStatus, setApiStatus] = useState("checking");
  const current = NAV.find((item) => item.id === active) || NAV[0];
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
          {NAV.map((item) => (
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
        </nav>
        <div className="sidebar-footer">
          <div className="pipeline-tag">Batch + Streaming</div>
          <div className="stack-list">HDFS · Pig · MapReduce<br />Spark · HBase · Hive</div>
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
