// Métrique horizontale avec barre — Naoufal (slice ML & Prédictions).
export default function MetricBar({ label, value, display, tone = "default", hint }) {
  const pct = Math.max(0, Math.min(100, Number(value || 0) * 100));
  return (
    <div className="metric-row">
      <div className="metric-label">
        <span>{label}</span>
        {hint ? <em>{hint}</em> : null}
      </div>
      <div className="progress">
        <div
          className={`progress-bar ${tone === "warning" ? "warning" : tone === "danger" ? "danger" : ""}`}
          style={{ width: `${pct}%` }}
        />
      </div>
      <div className="metric-value">{display !== undefined ? display : `${pct.toFixed(0)} %`}</div>
    </div>
  );
}
