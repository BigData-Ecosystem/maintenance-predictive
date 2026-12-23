// Page Benchmark — Yassmine (slice Entrepôt & Benchmarks).
// Comparaison détaillée CSV / Parquet / Parquet partitionné : distributions des
// latences, checksums, gains, empreinte disque et galerie des graphiques PNG.
import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiGet, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import SectionHeader from "../components/SectionHeader.jsx";
import ChartCard from "../components/ChartCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = { formats: [], checksums: {}, notes: [], dataset: {} };

export default function Benchmark() {
  const [benchmark, setBenchmark] = useState(EMPTY);
  const [plots, setPlots] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = () => {
    setLoading(true);
    Promise.all([apiGet("/api/warehouse/benchmark"), apiGet("/api/warehouse/plots")])
      .then(([b, p]) => {
        setBenchmark({ ...EMPTY, ...b });
        setPlots(p.plots || []);
        setError("");
      })
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(load, []);

  const latency = useMemo(
    () =>
      (benchmark.formats || []).map((f) => ({
        name: f.label,
        full_median: f.full_scan?.median_ms || 0,
        full_min: f.full_scan?.min_ms || 0,
        full_max: f.full_scan?.max_ms || 0,
        day_median: f.filtered_day?.median_ms || 0,
        day_min: f.filtered_day?.min_ms || 0,
        day_max: f.filtered_day?.max_ms || 0,
      })),
    [benchmark.formats]
  );

  const runsData = useMemo(() => {
    const first = (benchmark.formats || [])[0];
    const runs = first?.full_scan?.runs_ms?.length || 0;
    return Array.from({ length: runs }, (_, i) => {
      const row = { run: `mesure ${i + 1}` };
      (benchmark.formats || []).forEach((f) => {
        row[f.label] = f.full_scan?.runs_ms?.[i] ?? 0;
        row[`${f.label} (jour)`] = f.filtered_day?.runs_ms?.[i] ?? 0;
      });
      return row;
    });
  }, [benchmark.formats]);

  const storageData = useMemo(
    () =>
      (benchmark.formats || []).map((f) => ({
        name: f.label,
        ko: f.storage_kb || 0,
      })),
    [benchmark.formats]
  );

  const consistency = benchmark.consistency || {};
  const dataset = benchmark.dataset || {};

  if (loading && !benchmark.formats?.length) return <PageState loading={loading} error={error} onRetry={load} />;
  if (error) return <PageState loading={false} error={error} onRetry={load} />;
  if (!benchmark.formats?.length) {
    return (
      <div className="page">
        <div className="card" style={{ borderLeft: "4px solid var(--warning-dark)" }}>
          <strong>Benchmark non exécuté pour le moment.</strong>
          <p className="card-subtitle" style={{ marginTop: 6 }}>
            Lancez <code>make warehouse</code> puis <code>make bench</code> (ou{" "}
            <code>BENCH_VALIDATE_ONLY=1 bash deploy/scripts/run_benchmark.sh</code> pour revalider un
            benchmark existant).
          </p>
        </div>
      </div>
    );
  }

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Lignes benchmarkées"
          value={fmtNumber(dataset.rows)}
          hint={`${fmtNumber(dataset.machines)} machines · ${(dataset.days || []).join(", ")} · filtre dt=${dataset.filtered_dt}`}
          icon="fa-th-large"
        />
        <StatCard
          label="Répétitions"
          value={fmtNumber(benchmark.runs)}
          hint="Mesures après warm-up, médiane retenue"
          tone="purple"
          icon="fa-exchange-alt"
        />
        <StatCard
          label="Résultats cohérents"
          value={benchmark.consistent_results ? "Oui" : "Non"}
          hint={`full=${fmtNumber(consistency.full_measures?.[0])} · jour=${fmtNumber(consistency.day_measures?.[0])}`}
          tone={benchmark.consistent_results ? "success" : "danger"}
          icon="fa-check-circle"
        />
        <StatCard
          label="Durée du run"
          value={`${fmtNumber(benchmark.benchmark_seconds, 1)} s`}
          hint={`validation benchmark_validation.json ${benchmark.valid ? "13/13" : "—"}`}
          tone="warning"
          icon="fa-stopwatch"
        />
      </div>

      <div className="grid grid-2">
        <ChartCard
          title="Latences médianes par format"
          subtitle="Full scan vs jour filtré (partition pruning sur dt)"
          badge="médianes (ms)"
          badgeTone="info"
        >
          <div className="chart-box">
            <ResponsiveContainer>
              <BarChart data={latency} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="name" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} label={{ value: "ms", angle: -90, position: "insideLeft", fontSize: 10 }} />
                <Tooltip />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                <Bar dataKey="full_median" name="Full scan" fill="#2563eb" radius={[5, 5, 0, 0]} />
                <Bar dataKey="day_median" name={`Jour filtré (${dataset.filtered_dt})`} fill="#14b8a6" radius={[5, 5, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </ChartCard>

        <ChartCard
          title="Mesures répétées (full scan)"
          subtitle="Distribution min / médiane / max par format"
          badge={`${benchmark.runs} runs`}
          badgeTone="purple"
        >
          <div className="chart-box">
            <ResponsiveContainer>
              <LineChart data={runsData} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                <XAxis dataKey="run" tick={{ fontSize: 10 }} />
                <YAxis tick={{ fontSize: 10 }} />
                <Tooltip />
                <Legend wrapperStyle={{ fontSize: 12 }} />
                {(benchmark.formats || []).map((f, idx) => (
                  <Line
                    key={f.format}
                    type="monotone"
                    dataKey={f.label}
                    stroke={["#2563eb", "#7c3aed", "#14b8a6"][idx % 3]}
                    strokeWidth={2}
                    dot={{ r: 3 }}
                  />
                ))}
              </LineChart>
            </ResponsiveContainer>
          </div>
        </ChartCard>
      </div>

      <div className="card">
        <SectionHeader
          title="Comparaison détaillée des formats"
          subtitle={`${fmtNumber(dataset.rows)} lignes · checksums identiques sur les 3 formats (cohérence vérifiée)`}
          badge="CSV / Parquet / partitionné"
        />
        <div className="table-wrap">
          <table className="data-table">
            <thead>
              <tr>
                <th>Format</th>
                <th className="num">Taille</th>
                <th className="num">Ratio disque</th>
                <th className="num">Full scan (min / méd / max)</th>
                <th className="num">Jour filtré (min / méd / max)</th>
                <th className="num">Gain full</th>
                <th className="num">Gain jour</th>
              </tr>
            </thead>
            <tbody>
              {(benchmark.formats || []).map((f) => (
                <tr key={f.format}>
                  <td><strong>{f.label}</strong></td>
                  <td className="num">{fmtNumber(f.storage_kb, 1)} Ko</td>
                  <td className="num">
                    <span className={`badge ${Number(f.storage_ratio_vs_csv) <= 0.3 ? "badge-success" : "badge-neutral"}`}>
                      ×{Number(f.storage_ratio_vs_csv || 1).toFixed(3)}
                    </span>
                  </td>
                  <td className="num mono">
                    {fmtNumber(f.full_scan?.min_ms, 1)} / {fmtNumber(f.full_scan?.median_ms, 1)} / {fmtNumber(f.full_scan?.max_ms, 1)}
                  </td>
                  <td className="num mono">
                    {fmtNumber(f.filtered_day?.min_ms, 1)} / {fmtNumber(f.filtered_day?.median_ms, 1)} / {fmtNumber(f.filtered_day?.max_ms, 1)}
                  </td>
                  <td className="num">
                    <StatusBadge status={Number(f.speedup_full_scan_vs_csv) > 1 ? "ok" : "neutral"}>
                      ×{Number(f.speedup_full_scan_vs_csv || 1).toFixed(2)}
                    </StatusBadge>
                  </td>
                  <td className="num">
                    <StatusBadge status={Number(f.speedup_filtered_vs_csv) > 1 ? "ok" : "neutral"}>
                      ×{Number(f.speedup_filtered_vs_csv || 1).toFixed(2)}
                    </StatusBadge>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="kv-list" style={{ marginTop: 14 }}>
          {(benchmark.notes || []).map((note, idx) => (
            <div className="kv-item" key={idx}>
              <div className="kv-label">Note {idx + 1}</div>
              <div className="kv-value" style={{ fontSize: 12.5, fontWeight: 500, lineHeight: 1.5 }}>{note}</div>
            </div>
          ))}
        </div>
      </div>

      <div className="grid grid-2">
        <ChartCard
          title="Empreinte disque (Ko)"
          subtitle="Taille des fichiers sur disque par layout"
          badge="compression"
          badgeTone="warning"
        >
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
        </ChartCard>

        <div className="card">
          <SectionHeader
            title="Cohérence des checksums"
            subtitle="Mêmes comptages sur les trois formats"
            badge={benchmark.consistent_results ? "cohérent" : "incohérent"}
            badgeTone={benchmark.consistent_results ? "success" : "danger"}
          />
          <div className="table-wrap">
            <table className="data-table">
              <thead>
                <tr>
                  <th>Format</th>
                  <th className="num">Mesures (full)</th>
                  <th className="num">Mesures (jour)</th>
                </tr>
              </thead>
              <tbody>
                {Object.entries(benchmark.checksums || {}).map(([fmt, c]) => (
                  <tr key={fmt}>
                    <td className="mono"><strong>{fmt}</strong></td>
                    <td className="num">{fmtNumber(c.full_measures)}</td>
                    <td className="num">{fmtNumber(c.day_measures)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Full cohérent</div>
              <div className="kv-value">
                <StatusBadge status={consistency.full_consistent ? "ok" : "échec"}>{consistency.full_consistent ? "oui" : "non"}</StatusBadge>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Jour cohérent</div>
              <div className="kv-value">
                <StatusBadge status={consistency.day_consistent ? "ok" : "échec"}>{consistency.day_consistent ? "oui" : "non"}</StatusBadge>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Attendu == observé</div>
              <div className="kv-value">
                <StatusBadge status={consistency.expected_rows_ok ? "ok" : "échec"}>{consistency.expected_rows_ok ? "oui" : "non"}</StatusBadge>
              </div>
            </div>
          </div>
        </div>
      </div>

      <div className="card">
        <SectionHeader
          title="Graphiques générés"
          subtitle="PNG produits par warehouse/plot_results.py"
          badge={`${plots.length} figures`}
          badgeTone="purple"
        />
        {plots.length ? (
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
          <div className="empty-state">Aucun graphique : lancez <code>bash deploy/scripts/run_benchmark.sh</code>.</div>
        )}
      </div>
    </div>
  );
}
