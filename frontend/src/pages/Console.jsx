// Console pipeline — ajouter des données et exécuter tout le pipeline depuis le web.
// Chaque tâche est rattachée à son rôle (Insaf, Alae, Yassmine, Naoufal, Motee).
import { useEffect, useMemo, useState } from "react";
import { apiGet, apiPost, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";
import InsafGroup from "../console/InsafGroup.jsx";
import AlaeGroup from "../console/AlaeGroup.jsx";
import YassmineGroup from "../console/YassmineGroup.jsx";
import NaoufalGroup from "../console/NaoufalGroup.jsx";
import MoteeGroup from "../console/MoteeGroup.jsx";

const OWNER_GROUPS = [
  ["insaf", InsafGroup],
  ["alae", AlaeGroup],
  ["yassmine", YassmineGroup],
  ["naoufal", NaoufalGroup],
  ["motee", MoteeGroup],
];

export default function Console({ active = true }) {
  const [snap, setSnap] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [actionError, setActionError] = useState("");

  const load = (silent = false) => {
    if (!silent) setLoading(true);
    apiGet("/api/pipeline/status")
      .then((res) => {
        setSnap(res);
        setError("");
      })
      .catch((err) => {
        if (!silent) setError(err.message);
      })
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    if (!active) return undefined;
    load();
    const id = setInterval(() => load(true), 2000);
    return () => clearInterval(id);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active]);

  const runTask = (taskId) => {
    setActionError("");
    apiPost(`/api/pipeline/tasks/${encodeURIComponent(taskId)}/run`)
      .then(() => load(true))
      .catch((err) => setActionError(err.message));
  };

  const runAll = (mode) => {
    setActionError("");
    apiPost(`/api/pipeline/run-all?mode=${mode}`)
      .then(() => load(true))
      .catch((err) => setActionError(err.message));
  };

  const tasks = snap?.tasks || [];
  const owners = snap?.owners || [];
  const tasksByOwner = useMemo(() => {
    const map = {};
    for (const task of tasks) {
      (map[task.owner] = map[task.owner] || []).push(task);
    }
    return map;
  }, [tasks]);
  const ownerById = (id) => owners.find((o) => o.id === id) || { id, name: id, area: id, role: "" };

  if (loading && !snap) return <PageState loading={loading} error={error} onRetry={() => load()} />;
  if (error && !snap) return <PageState loading={false} error={error} onRetry={() => load()} />;

  const busy = !!snap?.running;
  const available = !!snap?.available;

  return (
    <div className="page">
      {!available && (
        <div className="card" style={{ borderLeft: "4px solid var(--warning)" }}>
          <strong>Console en lecture seule : Docker n'est pas accessible depuis ce backend.</strong>
          <p className="card-subtitle">
            Pour déclencher le pipeline depuis le web, le service backend doit monter le socket Docker
            (<code>/var/run/docker.sock</code>) et le dépôt (<code>/project</code>) — c'est le cas avec
            <code> docker-compose.yml</code> et le compose Dokploy.
          </p>
        </div>
      )}

      <div className="grid grid-4">
        <StatCard
          label="Console pipeline"
          value={busy ? "En cours" : "Prête"}
          hint={busy ? `étape : ${snap.current || snap.mode || "…"}` : "Chaque rôle exécute ses tâches"}
          tone={busy ? "warning" : "success"}
          icon="fa-terminal"
        />
        <StatCard
          label="Docker"
          value={available ? "Connecté" : "Indisponible"}
          hint={available ? "Pig · MapReduce · Spark · HBase pilotés depuis le web" : "Socket Docker non monté"}
          tone={available ? "success" : "danger"}
          icon="fa-plug"
        />
        <StatCard
          label="Tâches disponibles"
          value={fmtNumber(tasks.length)}
          hint={`${owners.length} rôles · 5 domaines du pipeline`}
          icon="fa-list-check"
        />
        <StatCard
          label="Jeu de données"
          value="Sample / Full"
          hint="12 machines · 2 j (rapide) ou 200 machines · 7 j (~12 M lignes)"
          tone="purple"
          icon="fa-database"
        />
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Ajouter des données & lancer le pipeline complet</h2>
            <p className="card-subtitle">
              Génère les données puis enchaîne ingestion HDFS, Pig, MapReduce, entrepôt, ML, benchmark,
              parité et streaming.
            </p>
          </div>
          <span className="badge badge-info">1 clic</span>
        </div>
        <div className="filter-row" style={{ marginBottom: 0 }}>
          <button
            type="button"
            className="btn btn-primary"
            disabled={busy || !available}
            onClick={() => runAll("sample")}
          >
            <i className="fas fa-play" /> Échantillon (12 machines, 2 j)
          </button>
          <button
            type="button"
            className="btn"
            disabled={busy || !available}
            onClick={() => runAll("full")}
          >
            <i className="fas fa-database" /> Jeu complet (200 machines, 7 j)
          </button>
          {busy ? (
            <span className="card-subtitle">
              Exécution en cours : <strong>{snap.current || snap.mode}</strong>…
            </span>
          ) : null}
          {actionError ? <span className="console-task-error">{actionError}</span> : null}
        </div>
      </div>

      {(snap?.log?.length > 0 || busy) && (
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Journal du pipeline</h2>
              <p className="card-subtitle">
                {snap.mode ? `Mode ${snap.mode}` : "Dernière exécution"} · suivi en direct (2 s)
              </p>
            </div>
            <StatusBadge status={busy ? "running" : "ok"}>{busy ? "en cours" : "terminé"}</StatusBadge>
          </div>
          <pre className="console-log console-log-global">
            {(snap.log || ["Aucune exécution pour le moment."]).join("\n")}
          </pre>
        </div>
      )}

      <div className="grid grid-2 console-grid">
        {OWNER_GROUPS.map(([ownerId, Group]) => (
          <Group
            key={ownerId}
            owner={ownerById(ownerId)}
            tasks={tasksByOwner[ownerId] || []}
            onRun={runTask}
            busy={busy}
          />
        ))}
      </div>
    </div>
  );
}
