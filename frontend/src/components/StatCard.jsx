export default function StatCard({ label, value, hint, tone = "default", icon }) {
  const isFa = typeof icon === "string" && icon.startsWith("fa-");
  return (
    <div className={`stat-card tone-${tone}`}>
      <div className="stat-card-top">
        <span className="stat-label">{label}</span>
        {icon && <span className="stat-icon">{isFa ? <i className={`fas ${icon}`} /> : icon}</span>}
      </div>
      <div className="stat-value">{value}</div>
      {hint && <div className="stat-hint">{hint}</div>}
    </div>
  );
}
