export default function StatusBadge({ status, children }) {
  const normalized = String(status || "").toLowerCase();
  let tone = "neutral";
  if (["ok", "normal", "succès", "success", "faible", "healthy", "running"].some((s) => normalized.includes(s))) tone = "success";
  if (["warn", "warning", "moyen", "medium", "ramp", "dégradation"].some((s) => normalized.includes(s))) tone = "warning";
  if (["critical", "danger", "élevé", "high", "failure", "panne", "alerte"].some((s) => normalized.includes(s))) tone = "danger";
  if (["info", "running", "streaming"].some((s) => normalized.includes(s))) tone = "info";
  return <span className={`badge badge-${tone}`}>{children || status}</span>;
}
