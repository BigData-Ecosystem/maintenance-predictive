export default function PageState({ loading, error, onRetry }) {
  if (loading) {
    return (
      <div className="page-state">
        <div className="spinner" />
        <span>Chargement des données…</span>
      </div>
    );
  }
  if (error) {
    return (
      <div className="error-box">
        <strong>Impossible de charger cette page.</strong>
        <span>{error}</span>
        {onRetry && (
          <button type="button" className="btn" onClick={onRetry}>
            Réessayer
          </button>
        )}
      </div>
    );
  }
  return null;
}
