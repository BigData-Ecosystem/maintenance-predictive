// En-tête de carte standard — Alae (slice Batch & Machines).
export default function SectionHeader({ title, subtitle, badge, badgeTone = "info" }) {
  return (
    <div className="card-header">
      <div>
        <h2 className="card-title">{title}</h2>
        {subtitle ? <p className="card-subtitle">{subtitle}</p> : null}
      </div>
      {badge ? <span className={`badge badge-${badgeTone}`}>{badge}</span> : null}
    </div>
  );
}
