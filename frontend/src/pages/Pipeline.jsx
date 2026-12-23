// Page Pipeline batch — Alae (slice Batch & Machines).
// Parcours d'une donnée (orchestration), nettoyage Pig, statistiques MapReduce
// journalières et statut d'export des artefacts HDFS.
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
import { apiGet, fmtBytes, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import SectionHeader from "../components/SectionHeader.jsx";
import ProgressBar from "../components/ProgressBar.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = {
  pipeline: [],
  stats: {},
  cleaning: {},
  daily: { rows: [] },
  ingest: {},
  batch: {},
};

export default function Pipeline() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = () => {
    setLoading(true);
    Promise.all([
      apiGet("/api/overview"),
      apiGet("/api/batch/summary"),
      apiGet("/api/batch/daily"),
      apiGet("/api/ingest/manifest"),
    ])
      .then(([o, b, d, ing]) =>
        setData({
          pipeline: o.pipeline || [],
          stats: o.stats || {},
          cleaning: o.cleaning || b.cleaning || {},
          daily: d,
          ingest: ing,
          batch: b,
        })
      )
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(load, []);

  const dailyRows = useMemo(
    () => [...(data.daily.rows || [])].sort((a, b) => String(a.machine_id).localeCompare(String(b.machine_id))),
    [data.daily.rows]
  );

  const dailyChart = useMemo(
    () => [...(data.batch.daily || [])].map((d) => ({ date: d.date, pannes: d.panne_count || 0 })),
    [data.batch.daily]
  );

  if (loading || error) return <PageState loading={loading} error={error} onRetry={load} />;

  const cleaning = data.cleaning || {};
  const stats = data.stats || {};
  const ingest = data.ingest || {};
  const summary = ingest.summary || {};
  const worst = stats.worst_machine || data.batch.worst_machine || {};
  const cleanRate = Number(cleaning.clean_rate || 0);

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Machine-jours"
          value={fmtNumber(stats.total_machine_days ?? data.batch.total_machine_days)}
          hint={`${fmtNumber(stats.machines ?? data.batch.machines)} machines · ${fmtNumber(stats.days ?? data.batch.days)} jour(s)`}
          icon="fa-cogs"
        />
        <StatCard
          label="Lignes en panne (batch)"
          value={fmtNumber(stats.panne_count ?? data.batch.panne_count)}
          hint={`Pire machine : ${worst.machine_id || "—"} (${fmtNumber(worst.panne_count)} pannes)`}
          tone="danger"
          icon="fa-exclamation-triangle"
        />
        <StatCard
          label="Export artefacts"
          value={summary.files ? "Prêt" : "—"}
          hint={`${fmtNumber(summary.files)} fichiers · ${fmtBytes(summary.bytes)} · SHA-256 vérifiés`}
          tone="success"
          icon="fa-download"
        />
        <StatCard
          label="Taux de conservation"
          value={`${(cleanRate * 100).toFixed(1)} %`}
          hint={`${fmtNumber(cleaning.clean_rows)} propres sur ${fmtNumber(cleaning.raw_rows)} brutes`}
          tone="purple"
          icon="fa-check-circle"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Parcours d'une donnée"
            subtitle="8 étapes orchestrées du générateur au stockage temps réel"
            badge={`${(data.pipeline || []).length} étapes`}
          />
          <div className="table-wrap" style={{ maxHeight: 430, overflowY: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>#</th>
                  <th>Étape</th>
                  <th>Outil</th>
                  <th>Responsable</th>
                  <th>Détail</th>
                </tr>
              </thead>
              <tbody>
                {(data.pipeline || []).map((step) => (
                  <tr key={step.step}>
                    <td className="mono">{step.step}</td>
                    <td><strong>{step.name}</strong></td>
                    <td><span className="badge badge-neutral">{step.tool}</span></td>
                    <td className="mono">{step.owner}</td>
                    <td style={{ color: "var(--gray-500)" }}>{step.detail}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <SectionHeader
            title="Nettoyage Pig — funnel"
            subtitle="Raw → valides → propres (doublons et lignes invalides retirées)"
            badge="clean.pig"
          />
          <div className="funnel" style={{ marginTop: 6 }}>
            <div className="funnel-row">
              <div className="funnel-label">Brutes</div>
              <div className="funnel-bar"><div className="funnel-fill" style={{ width: "100%" }} /></div>
              <div className="funnel-value">{fmtNumber(cleaning.raw_rows)}</div>
            </div>
            <div className="funnel-row">
              <div className="funnel-label">Valides</div>
              <div className="funnel-bar"><div className="funnel-fill" style={{ width: "92%" }} /></div>
              <div className="funnel-value">{fmtNumber(cleaning.valid_rows)}</div>
            </div>
            <div className="funnel-row">
              <div className="funnel-label">Propres</div>
              <div className="funnel-bar"><div className="funnel-fill success" style={{ width: "92%" }} /></div>
              <div className="funnel-value">{fmtNumber(cleaning.clean_rows)}</div>
            </div>
          </div>
          <div className="kv-list" style={{ marginTop: 16 }}>
            <div className="kv-item">
              <div className="kv-label">Lignes invalides retirées</div>
              <div className="kv-value">{fmtNumber(cleaning.invalid_rows_removed)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Doublons supprimés</div>
              <div className="kv-value">{fmtNumber(cleaning.duplicates_removed)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Total retiré</div>
              <div className="kv-value">{fmtNumber(cleaning.removed_rows_total)}</div>
            </div>
          </div>
          <ProgressBar
            label="Taux de lignes conservées"
            value={cleanRate}
            tone={cleanRate >= 0.9 ? "" : "warning"}
            display={`${(cleanRate * 100).toFixed(2)} %`}
          />
          <div className="pill-row" style={{ marginTop: 16 }}>
            <span className="badge badge-success">mappers Python 3.5-compatibles</span>
            <span className="badge badge-neutral">Hadoop Streaming · 4 reducers</span>
          </div>
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Pannes par jour (MapReduce)"
            subtitle="Agrégats du reducer : somme des panne_count par date"
            badge={`${(data.batch.daily || []).length} jour(s)`}
          />
          {dailyChart.length ? (
            <div className="chart-box">
              <ResponsiveContainer>
                <BarChart data={dailyChart} margin={{ top: 8, right: 12, left: 0, bottom: 4 }}>
                  <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                  <XAxis dataKey="date" tick={{ fontSize: 11 }} />
                  <YAxis tick={{ fontSize: 10 }} />
                  <Tooltip />
                  <Legend wrapperStyle={{ fontSize: 12 }} />
                  <Bar dataKey="pannes" name="Lignes en panne" fill="#ef4444" radius={[5, 5, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            </div>
          ) : (
            <div className="empty-state">Aucune statistique journalière.</div>
          )}
        </div>

        <div className="card">
          <SectionHeader
            title="Détail journalier par machine"
            subtitle="Sortie du reducer Hadoop Streaming (min / max / moyenne / pannes)"
            badge={`${dailyRows.length} machine-jours`}
          />
          <div className="table-wrap" style={{ maxHeight: 300, overflowY: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Machine</th>
                  <th>Jour</th>
                  <th className="num">Lignes</th>
                  <th className="num">Pannes</th>
                  <th className="num">Taux</th>
                </tr>
              </thead>
              <tbody>
                {dailyRows.slice(0, 60).map((r, idx) => (
                  <tr key={`${r.machine_id}-${r.date}-${idx}`}>
                    <td className="mono"><strong>{r.machine_id}</strong></td>
                    <td className="mono">{r.date}</td>
                    <td className="num">{fmtNumber(r.rows)}</td>
                    <td className="num" style={{ fontWeight: r.panne_count > 0 ? 700 : 400 }}>{fmtNumber(r.panne_count)}</td>
                    <td className="num">{((r.panne_count || 0) / (r.rows || 1)).toFixed(3)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {dailyRows.length > 60 && (
            <p className="card-subtitle" style={{ marginTop: 8 }}>
              {dailyRows.length - 60} machine-jours supplémentaires disponibles.
            </p>
          )}
        </div>
      </div>
    </div>
  );
}
