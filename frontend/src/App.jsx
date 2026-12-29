import { useCallback, useEffect, useRef, useState } from "react";
import { apiGet } from "./api.js";
import Tour from "./tour/Tour.jsx";
import { TOUR_STORAGE_KEY } from "./tour/steps.js";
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
import Console from "./pages/Console.jsx";

const NAV_GROUPS = [
  {
    label: "Pilotage",
    items: [
      { id: "dashboard", label: "Tableau de bord", icon: "◈", title: "Tableau de bord", subtitle: "Poste de pilotage global — 5 domaines", component: Dashboard },
      { id: "console", label: "Console pipeline", icon: "▶", title: "Console pipeline", subtitle: "Ajouter des données et exécuter tout le pipeline par rôle", component: Console },
    ],
  },
  {
    label: "Données & Qualité",
    items: [
      { id: "overview", label: "Vue d'ensemble", icon: "◈", title: "Vue d'ensemble", subtitle: "Données, générateur calibré et santé du parc", component: Overview },
      { id: "quality", label: "Qualité & Audit", icon: "✓", title: "Qualité & Audit", subtitle: "Audit qualité, calibration, ingestion et validation", component: Quality },
    ],
  },
  {
    label: "Batch & Machines",
    items: [
      { id: "machines", label: "Machines & stats", icon: "⚙", title: "Machines & statistiques", subtitle: "Nettoyage Pig et agrégats MapReduce par machine et par jour", component: Machines },
      { id: "pipeline", label: "Pipeline batch", icon: "⇶", title: "Pipeline batch", subtitle: "Parcours d'une donnée, funnel Pig et export des artefacts", component: Pipeline },
    ],
  },
  {
    label: "Entrepôt & Benchmarks",
    items: [
      { id: "warehouse", label: "Entrepôt Hive", icon: "▤", title: "Entrepôt Hive & requêtes", subtitle: "Parquet partitionné, requêtes SQL et validation", component: Warehouse },
      { id: "benchmark", label: "Benchmarks", icon: "⏱", title: "Benchmark des formats", subtitle: "CSV vs Parquet vs partitionné : latences, checksums, gains", component: Benchmark },
    ],
  },
  {
    label: "ML & Prédictions",
    items: [
      { id: "predictions", label: "Prédictions ML", icon: "◬", title: "Prédictions & modèle ML", subtitle: "Random Forest MLlib : panne dans les 30 prochaines minutes", component: Predictions },
      { id: "model", label: "Modèle & Contrat", icon: "▣", title: "Modèle & Contrat", subtitle: "Contrat de features, manifeste, validation et parité", component: Model },
    ],
  },
  {
    label: "Temps réel",
    items: [
      { id: "alerts", label: "Alertes temps réel", icon: "◉", title: "Alertes temps réel", subtitle: "Fenêtres glissantes Spark Streaming et état HBase", component: Alerts },
      { id: "realtime", label: "Temps réel & HBase", icon: "◎", title: "Temps réel & HBase", subtitle: "États machines, prédictions en flux et seuils", component: Realtime },
    ],
  },
];

const FLAT = NAV_GROUPS.flatMap((g) => g.items);

export default function App() {
  const [active, setActive] = useState("dashboard");
  const [visited, setVisited] = useState(() => new Set([FLAT[0].id]));
  const [apiStatus, setApiStatus] = useState("checking");
  const [tourOpen, setTourOpen] = useState(false);
  const [tourKey, setTourKey] = useState(0);
  const pageContentRef = useRef(null);
  const current = FLAT.find((item) => item.id === active) || FLAT[0];

  const select = useCallback(
    (id) => {
      setActive((prev) => (prev === id ? prev : id));
      setVisited((prev) => {
        if (prev.has(id)) return prev;
        const next = new Set(prev);
        next.add(id);
        return next;
      });
    },
    []
  );

  const openTour = useCallback(() => {
    setTourKey((k) => k + 1);
    setTourOpen(true);
  }, []);

  const closeTour = useCallback(() => {
    setTourOpen(false);
    try {
      window.localStorage.setItem(TOUR_STORAGE_KEY, "done");
    } catch {
      /* stockage indisponible : la visite se relancera à la prochaine ouverture */
    }
  }, []);

  // Lance la visite guidée à la première ouverture de l'application.
  useEffect(() => {
    let alreadyDone = false;
    try {
      alreadyDone = window.localStorage.getItem(TOUR_STORAGE_KEY) === "done";
    } catch {
      alreadyDone = false;
    }
    if (alreadyDone) return undefined;
    const id = setTimeout(() => {
      setTourKey((k) => k + 1);
      setTourOpen(true);
    }, 1100);
    return () => clearTimeout(id);
  }, []);

  useEffect(() => {
    pageContentRef.current?.scrollTo({ top: 0, left: 0, behavior: "smooth" });
  }, [active]);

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
    <>
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand" data-tour="brand">
          <div className="brand-mark">MP</div>
          <div>
            <div className="brand-title">Maintenance Prédictive</div>
            <div className="brand-subtitle">Usine · 200 machines</div>
          </div>
        </div>
        <nav className="nav" data-tour="nav">
          {NAV_GROUPS.map((group) => (
            <div key={group.label} className="nav-group">
              <div className="nav-group-label">{group.label}</div>
              {group.items.map((item) => (
                <button
                  key={item.id}
                  type="button"
                  className={`nav-item ${item.id === active ? "active" : ""}`}
                  onClick={() => select(item.id)}
                  data-tour={`nav-${item.id}`}
                  aria-current={item.id === active ? "page" : undefined}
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
            <div className="eyebrow">Maintenance Prédictive · Big Data</div>
            <h1>{current.title}</h1>
            <p>{current.subtitle}</p>
          </div>
          <div className="topbar-right">
            <button
              type="button"
              className="tour-trigger"
              onClick={openTour}
              data-tour="tour-button"
              title="Rejouer la visite guidée de l'application"
            >
              <i className="fas fa-compass" /> Visite guidée
            </button>
            <span className={`api-pill api-${apiStatus}`}>
              <span className="dot" />
              API {apiStatus === "online" ? "connectée" : apiStatus === "offline" ? "hors ligne" : "…"}
            </span>
            <span className="date-pill">Projet Big Data 5.1</span>
          </div>
        </header>
        <section className="page-content" ref={pageContentRef}>
          {FLAT.map((item) => {
            const PageComponent = item.component;
            const isActive = item.id === active;
            if (!visited.has(item.id)) return null;
            return (
              <div
                key={item.id}
                className={`page-switch ${isActive ? "active" : ""}`}
                hidden={!isActive}
              >
                <PageComponent active={isActive} />
              </div>
            );
          })}
        </section>
      </main>
    </div>
    {tourOpen ? (
      <Tour key={tourKey} activePage={active} onNavigate={select} onClose={closeTour} />
    ) : null}
    </>
  );
}
