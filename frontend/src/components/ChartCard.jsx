// Carte dédiée aux graphiques — Yassmine (slice Entrepôt & Benchmarks).
export default function ChartCard({ title, subtitle, badge, badgeTone = "info", children }) {
  return (
    <div className="card">
      <div className="card-header">
        <div>
          <h2 className="card-title">{title}</h2>
          {subtitle ? <p className="card-subtitle">{subtitle}</p> : null}
        </div>
        {badge ? <span className={`badge badge-${badgeTone}`}>{badge}</span> : null}
      </div>
      {children}
    </div>
  );
}
