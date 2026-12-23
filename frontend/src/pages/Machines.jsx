import { useEffect, useMemo, useState } from "react";
import {
  Bar,
  CartesianGrid,
  ComposedChart,
  Legend,
  Line,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { apiGet, fmtDateTime, fmtNumber } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

export default function Machines() {
  const [payload, setPayload] = useState({ machines: [], summary: {}, total: 0 });
  const [selectedId, setSelectedId] = useState("");
  const [detail, setDetail] = useState(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState("");
  const [sort, setSort] = useState("risk");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const loadList = () => {
    setLoading(true);
    setError("");
    const params = new URLSearchParams({ sort });
    if (search.trim()) params.set("search", search.trim());
    if (status) params.set("status", status);
    apiGet(`/api/machines?${params.toString()}`)
      .then((res) => {
        setPayload(res);
        if (!selectedId && res.machines?.length) setSelectedId(res.machines[0].machine_id);
        else if (selectedId && !res.machines?.some((m) => m.machine_id === selectedId) && res.machines?.length) {
          setSelectedId(res.machines[0].machine_id);
        }
      })
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    const t = setTimeout(loadList, 180);
    return () => clearTimeout(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [search, status, sort]);

  useEffect(() => {
    if (!selectedId) return;
    setDetailLoading(true);
    apiGet(`/api/machines/${encodeURIComponent(selectedId)}`)
      .then((res) => setDetail(res))
      .catch(() => setDetail(null))
      .finally(() => setDetailLoading(false));
  }, [selectedId]);

  const summary = payload.summary || {};
  const selected = detail?.machine || payload.machines?.find((m) => m.machine_id === selectedId);
  const daily = useMemo(
    () => [...(detail?.daily || [])].sort((a, b) => String(a.date).localeCompare(String(b.date))),
    [detail]
  );

  if (loading && !payload.machines?.length) {
    return <PageState loading={loading} error={error} onRetry={loadList} />;
  }
  if (error) {
    return <PageState loading={false} error={error} onRetry={loadList} />;
  }

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard label="Machines suivies" value={fmtNumber(summary.machines ?? payload.total)} hint="Agrégats MapReduce par machine et par jour" icon="fa-cogs" />
        <StatCard label="Lignes en panne" value={fmtNumber(summary.panne_rows)} hint="Somme des panne_count sur les machines filtrées" tone="danger" icon="fa-exclamation-triangle" />
        <StatCard label="Température max" value={summary.max_temp != null ? `${Number(summary.max_temp).toFixed(1)} °C` : "—"} hint="Pic journalier observé" tone="warning" icon="fa-thermometer-half" />
        <StatCard label="Vibration max" value={summary.max_vibration != null ? `${Number(summary.max_vibration).toFixed(2)} mm/s` : "—"} hint={`${summary.critical || 0} machine(s) critique(s)`} tone="purple" icon="fa-wave-square" />
      </div>

      <div className="card">
        <div className="card-header">
          <div>
            <h2 className="card-title">Machines & statistiques journalières</h2>
            <p className="card-subtitle">
              Résultats du MapReduce Hadoop Streaming après nettoyage Pig : min, max, moyenne et pannes par machine et par jour
            </p>
          </div>
          <span className="badge badge-info">{payload.total || 0} résultat(s)</span>
        </div>

        <div className="filter-row">
          <input
            className="search-input"
            placeholder="Rechercher M001, M042…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <select className="select-input" value={status} onChange={(e) => setStatus(e.target.value)}>
            <option value="">Tous les statuts</option>
            <option value="critique">Critique</option>
            <option value="surveillance">Surveillance</option>
            <option value="normal">Normal</option>
          </select>
          <select className="select-input" value={sort} onChange={(e) => setSort(e.target.value)}>
            <option value="risk">Trier par risque</option>
            <option value="panne">Pannes décroissantes</option>
            <option value="temp">Température max</option>
            <option value="vib">Vibration max</option>
            <option value="machine">Identifiant</option>
          </select>
          <button className="btn" type="button" onClick={loadList}>Actualiser</button>
        </div>

        <div className="table-wrap" style={{ maxHeight: 390, overflowY: "auto" }}>
          <table className="data-table">
            <thead>
              <tr>
                <th>Machine</th>
                <th>Statut</th>
                <th className="num">Score risque</th>
                <th className="num">Pannes (lignes)</th>
                <th className="num">Temp. moy.</th>
                <th className="num">Temp. max</th>
                <th className="num">Vib. max</th>
                <th className="num">Pression min</th>
                <th className="num">Jours</th>
              </tr>
            </thead>
            <tbody>
              {(payload.machines || []).map((m) => (
                <tr
                  key={m.machine_id}
                  onClick={() => setSelectedId(m.machine_id)}
                  style={{
                    cursor: "pointer",
                    background: m.machine_id === selectedId ? "var(--primary-soft)" : undefined,
                  }}
                >
                  <td className="mono"><strong>{m.machine_id}</strong></td>
                  <td><StatusBadge status={m.status}>{m.status}</StatusBadge></td>
                  <td className="num"><strong>{m.risk_score}</strong></td>
                  <td className="num">{fmtNumber(m.panne_count)}</td>
                  <td className="num">{m.temp_mean.toFixed(1)} °C</td>
                  <td className="num">{m.temp_max.toFixed(1)} °C</td>
                  <td className="num">{m.vib_max.toFixed(2)}</td>
                  <td className="num">{m.pressure_min.toFixed(2)} bar</td>
                  <td className="num">{m.days}</td>
                </tr>
              ))}
              {(!payload.machines || payload.machines.length === 0) && (
                <tr>
                  <td colSpan={9}>
                    <div className="empty-state">Aucune machine ne correspond aux filtres.</div>
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      {selected && (
        <>
          <div className="grid grid-4">
            <StatCard label={`Machine ${selected.machine_id}`} value={<StatusBadge status={selected.status}>{selected.status}</StatusBadge>} hint={`Score de risque ${selected.risk_score}/100`} tone={selected.status === "critique" ? "danger" : selected.status === "surveillance" ? "warning" : "success"} />
            <StatCard label="Température moyenne" value={`${selected.temp_mean.toFixed(1)} °C`} hint={`min ${selected.temp_min} · max ${selected.temp_max} °C`} icon="fa-thermometer-half" />
            <StatCard label="Vibration moyenne" value={`${selected.vib_mean.toFixed(2)} mm/s`} hint={`min ${selected.vib_min} · max ${selected.vib_max} mm/s`} tone="purple" icon="fa-wave-square" />
            <StatCard label="Pression moyenne" value={`${selected.pressure_mean.toFixed(2)} bar`} hint={`min ${selected.pressure_min} · max ${selected.pressure_max} bar`} tone="warning" icon="fa-caret-square-down" />
          </div>

          <div className="grid grid-2">
            <div className="card">
              <div className="card-header">
                <div>
                  <h2 className="card-title">{selected.machine_id} — température & vibration</h2>
                  <p className="card-subtitle">Moyennes et maxima journaliers · {selected.days} jour(s) · {fmtNumber(selected.panne_count)} ligne(s) en panne</p>
                </div>
                {detail?.daily?.length ? (
                  <span className="badge badge-neutral">Dernier jour {fmtDateTime(detail.daily[detail.daily.length - 1].date)}</span>
                ) : null}
              </div>
              {detailLoading ? (
                <PageState loading />
              ) : daily.length ? (
                <div className="chart-box tall">
                  <ResponsiveContainer>
                    <ComposedChart data={daily} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                      <XAxis dataKey="date" tick={{ fontSize: 10 }} />
                      <YAxis yAxisId="temp" tick={{ fontSize: 10 }} domain={["auto", "auto"]} />
                      <YAxis yAxisId="vib" orientation="right" tick={{ fontSize: 10 }} domain={["auto", "auto"]} />
                      <Tooltip />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Line yAxisId="temp" type="monotone" dataKey="temp_mean" name="Temp. moy (°C)" stroke="#f97316" strokeWidth={2} dot={false} />
                      <Line yAxisId="temp" type="monotone" dataKey="temp_max" name="Temp. max (°C)" stroke="#dc2626" strokeDasharray="4 3" strokeWidth={2} dot={false} />
                      <Line yAxisId="vib" type="monotone" dataKey="vib_mean" name="Vib. moy (mm/s)" stroke="#7c3aed" strokeWidth={2} dot={false} />
                      <Line yAxisId="vib" type="monotone" dataKey="vib_max" name="Vib. max (mm/s)" stroke="#2563eb" strokeDasharray="4 3" strokeWidth={2} dot={false} />
                    </ComposedChart>
                  </ResponsiveContainer>
                </div>
              ) : (
                <div className="empty-state">Pas de statistiques journalières pour cette machine.</div>
              )}
            </div>

            <div className="card">
              <div className="card-header">
                <div>
                  <h2 className="card-title">{selected.machine_id} — pression & pannes</h2>
                  <p className="card-subtitle">Pression moyenne journalière et nombre de lignes en panne</p>
                </div>
              </div>
              {daily.length ? (
                <div className="chart-box tall">
                  <ResponsiveContainer>
                    <ComposedChart data={daily} margin={{ top: 8, right: 12, left: 0, bottom: 0 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e2e8f0" />
                      <XAxis dataKey="date" tick={{ fontSize: 10 }} />
                      <YAxis yAxisId="press" tick={{ fontSize: 10 }} domain={["auto", "auto"]} />
                      <YAxis yAxisId="panne" orientation="right" tick={{ fontSize: 10 }} />
                      <Tooltip />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Bar yAxisId="panne" dataKey="panne_count" name="Pannes (lignes)" fill="#fca5a5" radius={[4, 4, 0, 0]} />
                      <Line yAxisId="press" type="monotone" dataKey="pressure_mean" name="Pression moy (bar)" stroke="#0ea5e9" strokeWidth={2.5} dot={{ r: 3 }} />
                      <Line yAxisId="press" type="monotone" dataKey="pressure_min" name="Pression min (bar)" stroke="#0369a1" strokeDasharray="4 3" strokeWidth={2} dot={false} />
                    </ComposedChart>
                  </ResponsiveContainer>
                </div>
              ) : (
                <div className="empty-state">Pas de données à afficher.</div>
              )}
            </div>
          </div>

          {daily.length > 0 && (
            <div className="card">
              <div className="card-header">
                <div>
                  <h2 className="card-title">Détail journalier — {selected.machine_id}</h2>
                  <p className="card-subtitle">Sortie du reducer MapReduce (min / max / moyenne / pannes)</p>
                </div>
              </div>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Date</th>
                      <th className="num">Lignes</th>
                      <th className="num">Temp. min</th>
                      <th className="num">Temp. moy</th>
                      <th className="num">Temp. max</th>
                      <th className="num">Vib. moy</th>
                      <th className="num">Vib. max</th>
                      <th className="num">Pression moy</th>
                      <th className="num">Pression min</th>
                      <th className="num">Pannes</th>
                      <th className="num">Taux panne</th>
                    </tr>
                  </thead>
                  <tbody>
                    {daily.map((row) => (
                      <tr key={row.date}>
                        <td className="mono">{row.date}</td>
                        <td className="num">{fmtNumber(row.rows)}</td>
                        <td className="num">{row.temp_min.toFixed(2)}</td>
                        <td className="num">{row.temp_mean.toFixed(2)}</td>
                        <td className="num">{row.temp_max.toFixed(2)}</td>
                        <td className="num">{row.vib_mean.toFixed(3)}</td>
                        <td className="num">{row.vib_max.toFixed(3)}</td>
                        <td className="num">{row.pressure_mean.toFixed(3)}</td>
                        <td className="num">{row.pressure_min.toFixed(3)}</td>
                        <td className="num">{fmtNumber(row.panne_count)}</td>
                        <td className="num">{(row.panne_rate * 100).toFixed(2)} %</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </>
      )}
    </div>
  );
}
