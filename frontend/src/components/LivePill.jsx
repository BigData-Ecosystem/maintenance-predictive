// Pastille "temps réel actif / en pause" — Motee (slice Temps réel).
export default function LivePill({ live, onToggle, label = "Temps réel", intervalLabel = "5 s" }) {
  return (
    <button
      type="button"
      className={`btn ${live ? "btn-primary" : ""}`}
      onClick={onToggle}
      title={`Rafraîchissement automatique toutes les ${intervalLabel}`}
    >
      {live ? `● ${label} actif` : `○ ${label} en pause`}
    </button>
  );
}
