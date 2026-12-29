// Console pipeline — ajouter des données et exécuter tout le pipeline depuis le web.
// Chaque tâche est rattachée à son rôle (Insaf, Alae, Yassmine, Naoufal, Motee).
import { useEffect, useMemo, useRef, useState } from "react";
import { apiGet, apiPost, apiPostFile, fmtBytes, fmtNumber } from "../api.js";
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

const SOURCE_LABEL = {
  upload: "CSV importé",
  sample: "Échantillon généré",
  full: "Jeu complet généré",
  custom: "Données brutes",
  none: "Aucune donnée",
};

const CSV_HEADER = "machine_id,event_time,temperature,vibration,pression,panne";

// Modèle CSV prêt à l'emploi (2 machines, 2 jours, pas de 5 min, quelques pannes).
function buildTemplateCsv() {
  const lines = [CSV_HEADER];
  const days = ["2026-01-01", "2026-01-02"];
  const machines = ["M001", "M002"];
  for (const day of days) {
    for (const machine of machines) {
      const seed = machine === "M001" ? 0 : 1.7;
      for (let i = 0; i < 288; i += 1) {
        const minutes = i * 5;
        const hh = String(Math.floor(minutes / 60)).padStart(2, "0");
        const mm = String(minutes % 60).padStart(2, "0");
        const t = i / 288;
        const failing = day === "2026-01-02" && machine === "M001" && i >= 282;
        const drift = failing ? (i - 281) * 1.8 : 0;
        const temperature = (62 + 8 * Math.sin(t * 9 + seed) + drift).toFixed(2);
        const vibration = (2.1 + 0.9 * Math.cos(t * 13 + seed) + drift * 0.35).toFixed(3);
        const pression = (5.3 + 0.8 * Math.sin(t * 7 + seed) + drift * 0.2).toFixed(2);
        const panne = failing ? 1 : 0;
        lines.push(`${machine},${day} ${hh}:${mm}:00,${temperature},${vibration},${pression},${panne}`);
      }
    }
  }
  return `${lines.join("\n")}\n`;
}

function downloadTemplate() {
  const blob = new Blob([buildTemplateCsv()], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = "modele_maintenance_predictive.csv";
  document.body.appendChild(link);
  link.click();
  link.remove();
  URL.revokeObjectURL(url);
}

export default function Console({ active = true }) {
  const [snap, setSnap] = useState(null);
  const [dataset, setDataset] = useState(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [actionError, setActionError] = useState("");
  const [uploading, setUploading] = useState(false);
  const [uploadMsg, setUploadMsg] = useState("");
  const [uploadError, setUploadError] = useState("");
  const [uploadResult, setUploadResult] = useState(null);
  const [dragOver, setDragOver] = useState(false);
  const fileInputRef = useRef(null);

  const load = (silent = false) => {
    if (!silent) setLoading(true);
    Promise.all([
      apiGet("/api/pipeline/status"),
      apiGet("/api/pipeline/dataset").catch(() => null),
    ])
      .then(([status, ds]) => {
        setSnap(status);
        if (ds) setDataset(ds);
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

  const uploadFiles = async (fileList) => {
    const files = Array.from(fileList || []);
    if (!files.length) return;
    const invalid = files.find((f) => !f.name.toLowerCase().endsWith(".csv"));
    if (invalid) {
      setUploadError(`${invalid.name} : seuls les fichiers .csv sont acceptés.`);
      return;
    }
    setUploading(true);
    setUploadError("");
    setUploadResult(null);
    try {
      const session = await apiPost("/api/pipeline/uploads/init");
      for (const file of files) {
        setUploadMsg(`Envoi de ${file.name} (${fmtBytes(file.size)})…`);
        await apiPostFile(
          `/api/pipeline/uploads/${session.upload_id}/files?filename=${encodeURIComponent(file.name)}`,
          file
        );
      }
      setUploadMsg("Validation des lignes et découpage par jour…");
      const result = await apiPost(`/api/pipeline/uploads/${session.upload_id}/finalize`);
      setUploadResult(result);
      setUploadMsg(
        `Jeu importé : ${fmtNumber(result.summary?.rows_total)} lignes · ` +
          `${fmtNumber(result.summary?.machines)} machine(s) · ${fmtNumber(result.summary?.days)} jour(s)`
      );
      setDataset(await apiGet("/api/pipeline/dataset"));
      load(true);
    } catch (err) {
      setUploadError(err.message);
      setUploadMsg("");
    } finally {
      setUploading(false);
      if (fileInputRef.current) fileInputRef.current.value = "";
    }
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
  const ds = dataset;
  const dsSummary = ds?.summary || {};
  const sourceLabel = SOURCE_LABEL[ds?.source] || SOURCE_LABEL.none;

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
          label="Jeu de données courant"
          value={sourceLabel}
          hint={
            ds?.has_raw
              ? `${fmtNumber(dsSummary.rows_total || 0)} lignes · ${fmtNumber(dsSummary.machines || 0)} machine(s) · ${fmtNumber(ds?.file_count || 0)} fichier(s)`
              : "Aucun CSV dans data/raw — importez ou générez un jeu"
          }
          tone={ds?.source === "upload" ? "purple" : ds?.has_raw ? "success" : "neutral"}
          icon="fa-database"
        />
      </div>

      <div className="card console-upload-card" data-tour="console-upload">
        <div className="card-header">
          <div>
            <h2 className="card-title">Importer votre jeu de données CSV</h2>
            <p className="card-subtitle">
              Déposez un ou plusieurs fichiers CSV (en-tête obligatoire{" "}
              <code>{CSV_HEADER}</code>). Les lignes sont validées puis découpées par jour dans{" "}
              <code>data/raw/raw_AAAA-MM-JJ.csv</code>, prêtes pour HDFS, Pig, MapReduce, l'entrepôt,
              l'audit qualité et le ML.
            </p>
          </div>
          <div className="console-upload-actions">
            <button type="button" className="btn" onClick={downloadTemplate}>
              <i className="fas fa-download" /> Modèle CSV
            </button>
            <StatusBadge status={ds?.source === "upload" ? "ok" : "neutral"}>{sourceLabel}</StatusBadge>
          </div>
        </div>

        <div
          className={`console-dropzone ${dragOver ? "console-dropzone-over" : ""} ${uploading ? "console-dropzone-busy" : ""}`}
          onDragOver={(event) => {
            event.preventDefault();
            setDragOver(true);
          }}
          onDragLeave={() => setDragOver(false)}
          onDrop={(event) => {
            event.preventDefault();
            setDragOver(false);
            if (!busy && !uploading) uploadFiles(event.dataTransfer.files);
          }}
        >
          <i className="fas fa-cloud-upload-alt" />
          <div className="console-dropzone-text">
            <strong>Glissez-déposez vos fichiers CSV ici</strong>
            <span>
              1 fichier par période ou plusieurs fichiers combinés · 6 colonnes · 256 Mo max par fichier
            </span>
          </div>
          <input
            ref={fileInputRef}
            id="console-upload-input"
            type="file"
            accept=".csv,text/csv"
            multiple
            hidden
            onChange={(event) => uploadFiles(event.target.files)}
          />
          <button
            type="button"
            className="btn btn-primary"
            disabled={busy || uploading}
            onClick={() => fileInputRef.current?.click()}
          >
            <i className={`fas ${uploading ? "fa-spinner fa-spin" : "fa-file-csv"}`} />{" "}
            {uploading ? "Import en cours…" : "Choisir des CSV"}
          </button>
        </div>

        {uploadMsg ? <div className="console-upload-msg">{uploadMsg}</div> : null}
        {uploadError ? <div className="console-task-error">{uploadError}</div> : null}
        {busy ? (
          <div className="card-subtitle" style={{ marginTop: 8 }}>
            Pipeline en cours : l'import est désactivé jusqu'à la fin de l'exécution.
          </div>
        ) : null}

        {uploadResult?.warnings?.length > 0 ? (
          <div className="console-upload-warnings">
            {uploadResult.warnings.map((warning) => (
              <div key={warning}>
                <i className="fas fa-exclamation-triangle" /> {warning}
              </div>
            ))}
          </div>
        ) : null}

        {uploadResult?.files?.length > 0 ? (
          <div className="console-upload-result">
            <div className="console-upload-result-head">
              <span className="badge badge-info">{uploadResult.files.length} fichier(s) par jour</span>
              <span className="card-subtitle">
                Dernier import : {fmtNumber(uploadResult.summary?.rows_total)} lignes ·{" "}
                {fmtNumber(uploadResult.summary?.positive_panne_rows)} panne(s)
                {uploadResult.summary?.interval_seconds
                  ? ` · intervalle ${uploadResult.summary.interval_seconds} s`
                  : ""}
              </span>
            </div>
            <div className="console-upload-files">
              {uploadResult.files.map((file) => (
                <span key={file.name} className="console-file-pill">
                  <i className="fas fa-file-csv" /> {file.name} · {fmtNumber(file.rows)} lignes
                </span>
              ))}
            </div>
          </div>
        ) : null}

        {ds?.has_raw ? (
          <div className="console-dataset-bar">
            <span>
              <strong>data/raw courant :</strong> {fmtNumber(ds.file_count)} fichier(s) ·{" "}
              {fmtNumber(dsSummary.rows_total || 0)} lignes · {fmtNumber(dsSummary.machines || 0)} machine(s)
              · {fmtNumber(dsSummary.days || 0)} jour(s)
            </span>
            {dsSummary.uploaded_files?.length > 0 ? (
              <span className="card-subtitle">
                Fichiers importés : {dsSummary.uploaded_files.join(", ")}
              </span>
            ) : null}
          </div>
        ) : null}
      </div>

      <div className="card console-runall-card" data-tour="console-runall">
        <div className="card-header">
          <div>
            <h2 className="card-title">Ajouter des données & lancer le pipeline complet</h2>
            <p className="card-subtitle">
              Génère les données puis enchaîne ingestion HDFS, Pig, MapReduce, entrepôt, ML, benchmark,
              parité et streaming. Le jeu importé enchaîne les mêmes étapes sans régénérer data/raw.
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
          {ds?.source === "upload" ? (
            <button
              type="button"
              className="btn console-run-upload"
              disabled={busy || !available}
              onClick={() => runAll("upload")}
              title="Audit qualité → HDFS → Pig → MapReduce → entrepôt → ML → scoring → streaming, sans régénérer data/raw"
            >
              <i className="fas fa-vial" /> Tester le jeu importé
            </button>
          ) : null}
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

      <div className="grid grid-2 console-grid" data-tour="console-groups">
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
