// Barre de progression avec libellé — Insaf (slice Données & Qualité).
export default function ProgressBar({ value, tone = "default", label = "", display }) {
  const pct = Math.max(0, Math.min(100, Number(value || 0) * 100));
  const shown = display !== undefined ? display : `${pct.toFixed(1)} %`;
  return (
    <div className="progress-wrap">
      {label ? (
        <div className="progress-head">
          <span>{label}</span>
          <strong>{shown}</strong>
        </div>
      ) : null}
      <div className="progress">
        <div
          className={`progress-bar ${tone === "warning" ? "warning" : tone === "danger" ? "danger" : ""}`}
          style={{ width: `${pct}%` }}
        />
      </div>
    </div>
  );
}
