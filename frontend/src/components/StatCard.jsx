// Carte KPI de type SB Admin 2 (2019) : bordure gauche colorée + icône Font Awesome.
export default function StatCard({ label, value, hint, tone = "default", icon }) {
  const isFa = typeof icon === "string" && icon.startsWith("fa-");
  return (
    <div className={`stat-card tone-${tone}`}>
      <div className="stat-card-top">
        <span className="stat-label">{label}</span>
        {icon &&
          (isFa ? (
            <span className="stat-icon">
              <i className={`fas ${icon}`} />
            </span>
          ) : (
            <span className="stat-icon">{icon}</span>
          ))}
      </div>
      <div className="stat-value">{value}</div>
      {hint && <div className="stat-hint">{hint}</div>}
    </div>
  );
}
