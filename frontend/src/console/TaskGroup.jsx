// Carte de groupe de tâches (console pipeline) — rendue pour un rôle donné.
import StatusBadge from "../components/StatusBadge.jsx";

const STATUS_LABEL = {
  idle: "inactif",
  running: "en cours",
  success: "succès",
  error: "échec",
};

const STATUS_TONE = {
  idle: "neutral",
  running: "running",
  success: "ok",
  error: "failure",
};

export default function TaskGroup({ owner, icon, tasks, onRun, busy }) {
  const runningHere = tasks.some((t) => t.status === "running");
  return (
    <div className={`card console-group ${runningHere ? "console-group-active" : ""}`}>
      <div className="card-header">
        <div>
          <h2 className="card-title">
            <i className={`fas ${icon}`} style={{ color: "var(--teal)", marginRight: 6 }} />
            {owner.area}
          </h2>
          <p className="card-subtitle">
            {owner.name} · {owner.role}
          </p>
        </div>
        <StatusBadge status={runningHere ? "running" : "ok"}>
          {runningHere ? "en cours" : `${tasks.length} tâche${tasks.length > 1 ? "s" : ""}`}
        </StatusBadge>
      </div>
      <div className="console-tasks">
        {tasks.map((task) => (
          <div key={task.id} className={`console-task task-${task.status}`}>
            <div className="console-task-main">
              <div className="console-task-title">
                <span>{task.title}</span>
                <StatusBadge status={STATUS_TONE[task.status] || "neutral"}>
                  {STATUS_LABEL[task.status] || task.status}
                </StatusBadge>
              </div>
              <div className="console-task-desc">{task.description}</div>
              {(task.finished_at || task.status === "error") && (
                <div className="console-task-meta">
                  {task.finished_at ? `terminé ${task.finished_at} · ${task.duration} s` : ""}
                  {task.exit_code !== null && task.exit_code !== undefined ? ` · code ${task.exit_code}` : ""}
                </div>
              )}
              {task.status === "error" && task.detail ? (
                <div className="console-task-error">{task.detail}</div>
              ) : null}
              {task.lines?.length > 0 ? (
                <details className="console-details" open={task.status === "running" || task.status === "error"}>
                  <summary>Journal ({task.lines.length} ligne{task.lines.length > 1 ? "s" : ""})</summary>
                  <pre className="console-log">{task.lines.join("\n")}</pre>
                </details>
              ) : null}
            </div>
            <button
              type="button"
              className="btn btn-primary console-run"
              disabled={busy}
              onClick={() => onRun(task.id)}
              title={`Exécuter : ${task.title}`}
            >
              <i className="fas fa-play" /> Exécuter
            </button>
          </div>
        ))}
        {tasks.length === 0 && <div className="empty-state">Aucune tâche pour ce rôle.</div>}
      </div>
    </div>
  );
}
