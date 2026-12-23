// Page Qualité & Audit — Insaf (slice Données & Qualité).
// Rapport d'audit de qualité (generator/quality_audit.py), manifeste d'ingestion,
// calibration du générateur et validation de l'entrepôt.
import { useEffect, useState } from "react";
import { apiGet, fmtBytes, fmtDuration, fmtNumber, fmtPercent, shaShort } from "../api.js";
import PageState from "../components/PageState.jsx";
import StatCard from "../components/StatCard.jsx";
import SectionHeader from "../components/SectionHeader.jsx";
import ProgressBar from "../components/ProgressBar.jsx";
import StatusBadge from "../components/StatusBadge.jsx";

const EMPTY = {
  report: {},
  audit: {},
  generator: {},
  cleaning: {},
  raw: {},
  ingest: {},
};

export default function Quality() {
  const [data, setData] = useState(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = () => {
    setLoading(true);
    Promise.all([apiGet("/api/quality"), apiGet("/api/ingest/status")])
      .then(([q, ing]) => setData({ ...EMPTY, ...q, ingest: ing }))
      .catch((err) => setError(err.message))
      .finally(() => setLoading(false));
  };

  useEffect(load, []);

  if (loading || error) return <PageState loading={loading} error={error} onRetry={load} />;

  const report = data.report || {};
  const audit = data.audit || {};
  const generator = data.generator || {};
  const cleaning = data.cleaning || {};
  const raw = data.raw || {};
  const ingest = data.ingest || {};
  const calibration = generator.calibration || {};
  const gen = report.generator || {};

  const cleanRate = Number(cleaning.clean_rate ?? report.cleaning?.clean_rate ?? 0);
  const calChecks = Array.isArray(calibration.checks) ? calibration.checks : [];

  return (
    <div className="page">
      <div className="grid grid-4">
        <StatCard
          label="Audit de qualité"
          value={report.valid ? "Valide" : "Invalide"}
          hint={`${report.checks_passed}/${report.checks_total} contrôles · ${report.checks_skipped || 0} ignoré(s)`}
          tone={report.valid ? "success" : "danger"}
          icon="fa-check-circle"
        />
        <StatCard
          label="Lignes auditées"
          value={fmtNumber(raw.rows ?? gen.rows_total)}
          hint={`${fmtNumber(raw.machines ?? gen.machines)} machines · ${fmtNumber(raw.dates ?? gen.days)} jour(s) · ${fmtNumber(raw.files ?? 0)} fichiers`}
          icon="fa-th-large"
        />
        <StatCard
          label="Calibration générateur"
          value={calibration.calibrated ? "Calibrée" : "—"}
          hint={calChecks.length ? `${calChecks.length} contrôles · ${calChecks.filter((c) => c.ok).length} conformes` : "Non disponible"}
          tone={calibration.calibrated ? "success" : "warning"}
          icon="fa-gem"
        />
        <StatCard
          label="Ingestion HDFS"
          value={ingest.ready ? "Prête" : "—"}
          hint={`${fmtNumber(ingest.files ?? 0)} fichier(s) · ${fmtNumber(ingest.rows ?? 0)} lignes · SHA-256 ${ingest.rows_contract_ok ? "vérifié" : "—"}`}
          tone={ingest.ready ? "success" : "warning"}
          icon="fa-upload"
        />
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Contrôles d'audit qualité"
            subtitle={`${generator.quality_audit || "quality_audit.py"} · moteur ${report.engine || "local"} · ${report.generated_at || ""}`}
            badge={`${report.checks_passed}/${report.checks_total}`}
          />
          <div className="progress-wrap" style={{ marginBottom: 14 }}>
            <div className="progress-head">
              <span>Contrôles conformes</span>
              <strong>{report.checks_total ? Math.round((report.checks_passed / report.checks_total) * 100) : 0} %</strong>
            </div>
            <div className="progress">
              <div
                className={`progress-bar ${report.valid ? "" : "danger"}`}
                style={{ width: `${report.checks_total ? (report.checks_passed / report.checks_total) * 100 : 0}%` }}
              />
            </div>
          </div>
          <div className="table-wrap" style={{ maxHeight: 420, overflowY: "auto" }}>
            <table className="data-table">
              <thead>
                <tr>
                  <th>Contrôle</th>
                  <th>Statut</th>
                  <th>Détail</th>
                </tr>
              </thead>
              <tbody>
                {(report.checks || []).map((c, idx) => (
                  <tr key={`${c.name}-${idx}`}>
                    <td className="mono">{c.name}</td>
                    <td>
                      {c.skipped ? (
                        <span className="badge badge-neutral">ignoré</span>
                      ) : c.ok ? (
                        <span className="badge badge-success">ok</span>
                      ) : (
                        <span className="badge badge-danger">échec</span>
                      )}
                    </td>
                    <td style={{ color: "var(--gray-500)" }}>{c.detail || ""}</td>
                  </tr>
                ))}
                {!(report.checks || []).length && (
                  <tr>
                    <td colSpan={3}>
                      <div className="empty-state">Aucun contrôle d'audit.</div>
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <SectionHeader
            title="Calibration du générateur"
            subtitle="Conformité des moyennes capteurs et sens des dégradations"
            badge={calibration.calibrated ? "calibrée" : "non calibrée"}
            badgeTone={calibration.calibrated ? "success" : "warning"}
          />
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-label">Seed</div>
              <div className="kv-value">{generator.seed ?? "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Doublons injectés</div>
              <div className="kv-value">{fmtNumber(gen.duplicates_injected ?? generator.duplicates_injected)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Cellules manquantes</div>
              <div className="kv-value">{fmtNumber(gen.missing_cells_injected ?? generator.missing_cells_injected)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Durée de génération</div>
              <div className="kv-value">{fmtDuration(generator.generation_seconds)}</div>
            </div>
          </div>
          {calChecks.length > 0 ? (
            <div className="table-wrap" style={{ marginTop: 14 }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Contrôle calibration</th>
                    <th>Cible</th>
                    <th className="num">Observé</th>
                    <th>Résultat</th>
                  </tr>
                </thead>
                <tbody>
                  {calChecks.map((c) => (
                    <tr key={c.name}>
                      <td className="mono">{c.name}</td>
                      <td className="mono">{c.target}</td>
                      <td className="num">{typeof c.observed === "number" ? c.observed.toFixed(3) : "—"}</td>
                      <td>
                        <StatusBadge status={c.ok ? "ok" : "échec"}>{c.ok ? "ok" : "échec"}</StatusBadge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ) : (
            <div className="empty-state" style={{ marginTop: 14 }}>Calibration absente du résumé générateur.</div>
          )}
          <div className="pill-row" style={{ marginTop: 14 }}>
            <span className="badge badge-neutral">doublons {fmtPercent(raw.duplicate_rate, 2)}</span>
            <span className="badge badge-neutral">manquants {fmtPercent(raw.missing_rate, 2)}</span>
            <span className="badge badge-danger">{fmtNumber(raw.failure_rows)} lignes en panne</span>
          </div>
        </div>
      </div>

      <div className="grid grid-2">
        <div className="card">
          <SectionHeader
            title="Audit brut (hors-bounds, NaN, panne)"
            subtitle="Contrôles de domaine par fichier brut avant nettoyage Pig"
            badge={`${fmtNumber(raw.rows)} lignes`}
          />
          <div className="grid grid-2" style={{ gap: 12 }}>
            <div className="kv-item">
              <div className="kv-label">Hors-bornes</div>
              <div className="kv-value">{fmtNumber(raw.out_of_bounds_total)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Numériques invalides</div>
              <div className="kv-value">{fmtNumber(raw.invalid_numeric_total)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Lignes malformées</div>
              <div className="kv-value">{fmtNumber(raw.malformed_rows)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">event_time manquant</div>
              <div className="kv-value">{fmtNumber(raw.missing_event_time)}</div>
            </div>
          </div>
          <div className="kv-list" style={{ marginTop: 14 }}>
            <div className="kv-item">
              <div className="kv-label">Cellules capteur manquantes</div>
              <div className="kv-value">{fmtNumber(raw.missing_sensor_cells)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Identifiants invalides</div>
              <div className="kv-value">{fmtNumber(raw.invalid_machine_id)}</div>
            </div>
          </div>
        </div>

        <div className="card">
          <SectionHeader
            title="Nettoyage Pig & validations"
            subtitle="Lignes retenues après nettoyage + validations aval"
            badge={`taux ${(cleanRate * 100).toFixed(2)} %`}
          />
          <ProgressBar
            label="Lignes conservées après nettoyage"
            value={cleanRate}
            tone={cleanRate >= 0.9 ? "" : "warning"}
            display={`${(cleanRate * 100).toFixed(2)} %`}
          />
          <div className="kv-list" style={{ marginTop: 16 }}>
            <div className="kv-item">
              <div className="kv-label">Brutes → valides → propres</div>
              <div className="kv-value">
                {fmtNumber(cleaning.raw_rows ?? report.cleaning?.raw_rows)} → {fmtNumber(cleaning.valid_rows ?? report.cleaning?.valid_rows)} → {fmtNumber(cleaning.clean_rows ?? report.cleaning?.clean_rows)}
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Lignes retirées</div>
              <div className="kv-value">{fmtNumber(cleaning.removed_rows_total ?? 0)}</div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Entrepôt validé</div>
              <div className="kv-value">
                <StatusBadge status={report.warehouse_validation?.valid ? "ok" : "échec"}>
                  {report.warehouse_validation?.checks_passed ?? 0}/{report.warehouse_validation?.checks_total ?? 0}
                </StatusBadge>
              </div>
            </div>
            <div className="kv-item">
              <div className="kv-label">Empreintes SHA-256</div>
              <div className="kv-value">{fmtNumber(Object.keys(audit.digests || {}).length)} fichier(s)</div>
            </div>
          </div>
          {Object.entries(audit.digests || {}).length > 0 && (
            <div className="table-wrap" style={{ marginTop: 14 }}>
              <table className="data-table">
                <thead>
                  <tr>
                    <th>Fichier</th>
                    <th className="num">Octets</th>
                    <th>SHA-256</th>
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(audit.digests || {}).map(([name, d]) => (
                    <tr key={name}>
                      <td className="mono">{name}</td>
                      <td className="num">{fmtBytes(d.bytes)}</td>
                      <td className="mono" title={d.sha256}>{shaShort(d.sha256)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
