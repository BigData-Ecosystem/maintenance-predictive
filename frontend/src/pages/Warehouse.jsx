import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiGet, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";

const EMPTY_SUMMARY = {
  totals: { measures: 0, machines: 0, days: 0, failure_measures: 0, partitions: 0 },
  tables: [],
  partitions: [],
  queries: [],
  storage: {},
};

function fmtBytes(bytes) {
  const n = Number(bytes || 0);
  if (!n) return "—";
  if (n < 1024) return `${n} o`;
  if (n < 1024 * 1024) return `${fmtNumber(n / 1024, 1)} Ko`;
  return `${fmtNumber(n / (1024 * 1024), 2)} Mo`;
}

function fmtCell(value, column) {
  if (value === null || value === undefined) return "—";
  if (typeof value === "number") {
    if (Number.isInteger(value)) return fmtNumber(value);
    return fmtNumber(value, Math.abs(value) < 10 ? 3 : 2);
  }
  if (column && /^(dt|window_|event_)/.test(column)) return String(value);
  return String(value);
}

export default function Warehouse() {
  const [summary, setSummary] = useState(EMPTY_SUMMARY);
  const [queries, setQueries] = useState([]);
  const [benchmark, setBenchmark] = useState({ formats: [] });
  const [plots, setPlots] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [activeQuery, setActiveQuery] = useState("");

  const load = () => {
    setLoading(true);
    Promise.all([
      apiGet("/api/warehouse/summary"),
      apiGet("/api/warehouse/queries"),
      apiGet("/api/warehouse/benchmark"),
      apiGet("/api/warehouse/plots"),
    ])
      .then(([s, q, b, p]) => {
        setSummary({ ...EMPTY_SUMMARY, ...s });
        setQueries(q.queries || []);
        setActiveQuery((prev) => prev || q.queries?.[0]?.name || "");
        setBenchmark(b || { formats: [] });
        setPlots(p.plots || []);
        setError("");
      })
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    load();
  }, []);

  const currentQuery = useMemo(
    () => queries.find((q) => q.name === activeQuery) || queries[0] || null,
    [queries, activeQuery]
  );

  const latencyData = useMemo(
    () =>
      (benchmark.formats || []).map((f) => ({
        name: f.label,
        plein: f.full_scan?.median_ms || 0,
        jour: f.filtered_day?.median_ms || 0,
      })),
    [benchmark.formats]
  );

  const storageData = useMemo(
    () =>
      (benchmark.formats || []).map((f) => ({
        name: f.label,
        ko: f.storage_kb || 0,
      })),
    [benchmark.formats]
  );

  if (loading && !summary.available) return <PageState loading={loading} error={error} onRetry={load} />;
  if (error) return <PageState loading={false} error={error} onRetry={load} />;

  if (!summary.available) {
    return (
      <div className="page">
        <div className="card" style={{ borderLeft: "4px solid var(--warning-dark)" }}>
          <strong>Entrepôt non construit pour le moment.</strong>
          <p className="card-subtitle" style={{ marginTop: 6 }}>
            Lancez le nettoyage (<code>make pig</code>), puis :{" "}
            <code>bash deploy/scripts/run_warehouse.sh</code> et{" "}
            <code>bash deploy/scripts/run_benchmark.sh</code> (ou <code>make warehouse</code> /{" "}
            <code>make bench</code>). Les tables Parquet partitionnées, les résultats de requêtes et
            les graphiques seront écrits dans <code>data/</code>.
          </p>
        </div>
      </div>
    );
  }

  const totals = summary.totals || {};
  const storage = summary.storage || {};
  const benchDataset = benchmark.dataset || {};

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Mesures dans l'entrepôt"
          value={fmtNumber(totals.measures)}
          hint={`${fmtNumber(totals.machines)} machines · ${fmtNumber(totals.days)} jour(s) · ${fmtNumber(totals.partitions)} partition(s) dt`}
          tone="success"
          icon="fa-th-large"
        />
        <StatCard
          label="Mesures en panne"
          value={fmtNumber(totals.failure_measures)}
          hint="Table Parquet partitionnée clean_parquet"
          tone="danger"
          icon="fa-exclamation-triangle"
        />
        <StatCard
          label="Compression CSV → Parquet"
          value={`×${Number(storage.compression_ratio_parquet_vs_csv || 0).toFixed(2)}`}
          hint={`${fmtBytes(storage.clean_csv_bytes)} → ${fmtBytes(storage.clean_parquet_bytes)}`}
          tone="purple"
          icon="fa-gem"
        />
        <StatCard
          label="Requêtes SQL exécutées"
          value={fmtNumber(summary.queries?.length || 0)}
          hint="Hive / Spark SQL sur clean_parquet et machine_daily"
          tone="warning"
          icon="fa-terminal"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Tables de l'entrepôt Hive</h2>
              <p className="card-subtitle">
                DDL : <code>{summary.hive_ddl || "warehouse/hive_ddl.sql"}</code> · base{" "}
                <code>{summary.hive_database || "maintenance"}</code>
              </p>
            </div>
            <span className="badge badge-info">{(summary.tables || []).length} tables</span>
          </div>
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Table</th>
                  <th>Format</th>
                  <th>Organisation</th>
                  <th className="num">Lignes</th>
                  <th className="num">Taille</th>
                </tr>
              </thead>
              <tbody>
                {(summary.tables || []).map((t) => (
                  <tr key={t.name}>
                    <td className="mono"><strong>{t.name}</strong></td>
                    <td><span className="badge badge-info">{t.format}</span></td>
                    <td>{t.layout}</td>
                    <td className="num">{fmtNumber(t.rows)}</td>
                    <td className="num">{fmtBytes(t.size_bytes)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Partitions dt</div>
              <div className="kv-value">
                {(summary.partitions || []).map((p) => (
                  <span key={p.dt} className="badge badge-neutral" style={{ marginRight: 6 }}>
                    dt={p.dt} · {fmtNumber(p.measures)} lignes
                  </span>
                ))}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Chaîne</div>
              <div className="kv-value">
                CSV Pig <code>/projet/clean</code> → table externe Hive → Parquet partitionné{" "}
                <code>dt</code> → agrégat <code>machine_daily</code>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Portée des requêtes</div>
              <div className="kv-value">
                Requêtes Spark SQL exécutées sur les mêmes tables Parquet que le DDL Hive (vues{" "}
                <code>clean_parquet</code>, <code>machine_daily</code>)
              </div>
            </div>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Benchmark des formats de stockage</h2>
              <p className="card-subtitle">
                {fmtNumber(benchDataset.rows || 0)} lignes · {fmtNumber(benchDataset.machines || 0)} machines ·{" "}
                {benchmark.runs || 0} mesures après warm-up · résultats cohérents{" "}
                {benchmark.consistent_results ? "✓" : "—"}
              </p>
            </div>
            <span className="badge badge-purple">Spark SQL local[2]</span>
          </div>
          <div className="chart-box">
            <ResponsiveContainer>
              <BarChart data={latencyData} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="name" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} label={{ value: "ms", angle: -90, position: "insideLeft", fontSize: 10 }} />
                <Tooltip />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar dataKey="plein" name="Full scan" fill="#2563eb" radius={[5, 5, 0, 0]} />
                <Bar dataKey="jour" name={`Jour filtré (${benchDataset.filtered_dt || "dt"})`} fill="#14b8a6" radius={[5, 5, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
          <div className="table-wrap" style={{ marginTop: 12 }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Format</th>
                  <th className="num">Taille</th>
                  <th className="num">Full scan</th>
                  <th className="num">Jour filtré</th>
                  <th className="num">Gain</th>
                </tr>
              </thead>
              <tbody>
                {(benchmark.formats || []).map((f) => (
                  <tr key={f.format}>
                    <td><strong>{f.label}</strong></td>
                    <td className="num">{fmtNumber(f.storage_kb, 1)} Ko</td>
                    <td className="num">{fmtNumber(f.full_scan?.median_ms, 1)} ms</td>
                    <td className="num">{fmtNumber(f.filtered_day?.median_ms, 1)} ms</td>
                    <td className="num">
                      <span className={`badge ${f.speedup_full_scan_vs_csv > 1 ? "badge-success" : "badge-neutral"}`}>
                        ×{Number(f.speedup_full_scan_vs_csv || 1).toFixed(2)}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <p className="card-subtitle" style={{ marginTop: 10 }}>
            {(benchmark.notes || [])[2] || "Le Parquet partitionné évite de lire les partitions hors filtre."}
          </p>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Requêtes analytiques SQL</h2>
            <p className="card-subtitle">
              Fichier <code>warehouse/queries.sql</code> · {queries.length} requêtes nommées sur{" "}
              {fmtNumber(summary.source?.rows_clean || 0)} mesures propres
            </p>
          </div>
          <span className="badge badge-warning">{queries.length} requêtes</span>
        </div>
        <div className="filter-row" style={{ flexWrap: "wrap" }}>
          {queries.map((q) => (
            <button
              key={q.name}
              type="button"
              className={`btn ${currentQuery?.name === q.name ? "btn-primary" : ""}`}
              onClick={() => setActiveQuery(q.name)}
            >
              {q.title}
            </button>
          ))}
        </div>
        {currentQuery ? (
          <>
            <div style={{ display: "flex", justifyContent: "space-between", gap: 12, marginBottom: 10, flexWrap: "wrap" }}>
              <div>
                <strong>{currentQuery.title}</strong>
                <div className="card-subtitle">{currentQuery.description}</div>
              </div>
              <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
                <span className="badge badge-info">{fmtNumber(currentQuery.row_count)} ligne(s)</span>
                <span className="badge badge-neutral">{fmtNumber(currentQuery.elapsed_ms, 1)} ms</span>
              </div>
            </div>
            <div className="table-wrap" style={{ maxHeight: 440, overflowY: "auto" }}>
              <table className="data-table">
                <thead>
                  <tr>
                    {(currentQuery.columns || []).map((c) => (
                      <th key={c} className={/^(hour|measures|failure|avg_|max_|min_|high_|low_|alert_|corr_)/.test(c) ? "num" : ""}>
                        {c}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {(currentQuery.rows || []).map((row, idx) => (
                    <tr key={idx}>
                      {(currentQuery.columns || []).map((c, ci) => (
                        <td key={c} className={typeof row[ci] === "number" ? "num" : /^machine_id$/.test(c) ? "mono" : ""}>
                          {fmtCell(row[ci], c)}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <details style={{ marginTop: 10 }}>
              <summary className="card-subtitle" style={{ cursor: "pointer" }}>
                Voir la requête SQL
              </summary>
              <pre
                className="mono"
                style={{
                  background: "var(--gray-900)",
                  color: "var(--gray-200)",
                  padding: 12,
                  borderRadius: 8,
                  overflowX: "auto",
                  fontSize: 12,
                }}
              >
                {currentQuery.sql}
              </pre>
            </details>
          </>
        ) : (
          <div className="empty-state">Aucune requête exécutée.</div>
        )}
      </div>

      <div className="grid grid-2">
        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Empreinte disque par format</h2>
              <p className="card-subtitle">Taille des fichiers sur disque (Ko)</p>
            </div>
          </div>
          <div className="chart-box">
            <ResponsiveContainer>
              <BarChart data={storageData} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="name" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip formatter={(v) => `${fmtNumber(v, 1)} Ko`} />
                <Bar dataKey="ko" name="Taille (Ko)" fill="#7c3aed" radius={[5, 5, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div>
              <h2 className="card-title">Lecture du benchmark</h2>
              <p className="card-subtitle">Ce que montrent les mesures sur cet échantillon</p>
            </div>
            <span className="badge badge-info">CSV / Parquet / partitionné</span>
          </div>
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-label">Compression</div>
              <div className="kv-value">
                Parquet stocke les capteurs en colonnes compressées :{" "}
                {fmtBytes(storage.clean_csv_bytes)} de CSV pour {fmtBytes(storage.clean_parquet_bytes)} de Parquet
                (×{Number(storage.compression_ratio_parquet_vs_csv || 0).toFixed(2)}).
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Full scan</div>
              <div className="kv-value">
                La lecture colonnaire évite de parser le texte et ne matérialise que les colonnes utiles
                (machine, date, capteurs, panne).
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Partition pruning</div>
              <div className="kv-value">
                Avec <code>WHERE dt = '{benchDataset.filtered_dt || "yyyy-MM-dd"}'</code>, Spark ne liste et ne lit
                que le dossier de partition concerné.
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Échantillon</div>
              <div className="kv-value">
                {fmtNumber(benchDataset.rows || 0)} lignes seulement : les écarts de latence sont amplifiés sur
                le jeu complet 7 jours (~12 M de lignes). Le partitionnement ajoute un léger surcoût de fichiers
                (une partition = plusieurs fichiers) mais réduit fortement les lectures filtrées.
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Checksums</div>
              <div className="kv-value">
                {(benchmark.formats || []).map((f) => (
                  <span key={f.format} className="badge badge-success" style={{ marginRight: 6 }}>
                    {f.format} : {fmtNumber(benchmark.checksums?.[f.format]?.full_measures || 0)} mesures
                  </span>
                ))}
              </div>
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Graphiques générés</h2>
            <p className="card-subtitle">
              PNG produits par <code>warehouse/plot_results.py</code> dans <code>data/artifacts/plots/</code>
            </p>
          </div>
          <span className="badge badge-purple">{plots.length} figures</span>
        </div>
        {plots.length > 0 ? (
          <div className="grid grid-2" style={{ gap: 16 }}>
            {plots.map((plot) => (
              <figure key={plot.name} style={{ margin: 0 }}>
                <img
                  src={plot.url}
                  alt={plot.title}
                  style={{ width: "100%", borderRadius: 10, border: "1px solid var(--gray-200)", display: "block" }}
                />
                <figcaption className="card-subtitle" style={{ marginTop: 6, textAlign: "center" }}>
                  {plot.title} — <code>{plot.name}</code>
                </figcaption>
              </figure>
            ))}
          </div>
        ) : (
          <div className="empty-state">
            Aucun graphique : lancez <code>bash deploy/scripts/run_benchmark.sh</code>.
          </div>
        )}
      </div>
    </div>
  );
}
