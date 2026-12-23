# Frontend role map — Maintenance Prédictive

Comprehensive React dashboard (Vite + Recharts), split into **5 equal slices**:
every member owns **1 primary page + 1 secondary page + 1 dashboard section
(Accueil) + 1 shared component/hook**. No dedicated frontend lead: the app shell
(`App.jsx`, `api.js`, `styles.css`) is the **shared kernel**, maintained
collectively.

## Pages & navigation (11 vues)

| Groupe de navigation | Primary (membre) | Secondaire (membre) |
|---|---|---|
| Pilotage | `Dashboard.jsx` — tableau de bord global (noyau commun) | — |
| Données & Qualité | `Overview.jsx` (Insaf) | `Quality.jsx` (Insaf) |
| Batch & Machines | `Machines.jsx` (Alae) | `Pipeline.jsx` (Alae) |
| Entrepôt & Benchmarks | `Warehouse.jsx` (Yassmine) | `Benchmark.jsx` (Yassmine) |
| ML & Prédictions | `Predictions.jsx` (Naoufal) | `Model.jsx` (Naoufal) |
| Temps réel | `Alerts.jsx` (Motee) | `Realtime.jsx` (Motee) |

## Allocation par membre (1 primary + 4 peers)

| Membre | Primary | Peer 1 — page secondaire | Peer 2 — section Accueil | Peer 3 — composant partagé | Peer 4 — helper partagé |
|---|---|---|---|---|---|
| **Insaf** (Données & Qualité) | `pages/Overview.jsx` (enrichi : statut ingestion HDFS) | `pages/Quality.jsx` (audit qualité + calibration + digest SHA-256) | `sections/DashboardQuality.jsx` | `components/ProgressBar.jsx` | `api.js`: `fmtDuration`, `shaShort` |
| **Alae** (Batch & Machines) | `pages/Machines.jsx` | `pages/Pipeline.jsx` (parcours 8 étapes, funnel Pig, détails MapReduce) | `sections/DashboardBatch.jsx` | `components/SectionHeader.jsx` | `api.js`: `fmtBytes`, `fmtDigits` |
| **Yassmine** (Entrepôt & Benchmarks) | `pages/Warehouse.jsx` | `pages/Benchmark.jsx` (latences min/méd/max, checksums, gains, galerie PNG) | `sections/DashboardWarehouse.jsx` | `components/ChartCard.jsx` | `hooks/useApi.js` |
| **Naoufal** (ML & Prédictions) | `pages/Predictions.jsx` | `pages/Model.jsx` (contrat de features, manifeste, validation 22/22, parité offline/streaming) | `sections/DashboardModel.jsx` | `components/MetricBar.jsx` | — (noyau commun) |
| **Motee** (Temps réel) | `pages/Alerts.jsx` | `pages/Realtime.jsx` (états HBase, prédictions en flux, seuils, refresh auto) | `sections/DashboardRealtime.jsx` | `components/LivePill.jsx` | `hooks/usePolling.js` |

## Shared kernel (collectif — pas de propriétaire frontend dédié)

- `App.jsx` — coquille : navigation groupée (6 groupes, 11 vues), topbar, statut API
- `api.js` — client fetch + helpers de formatage (chaque membre contribue ses helpers)
- `styles.css` — système de styles (hero, steps, funnel, metric-row, progress…)
- `main.jsx`, `vite.config.js`, `frontend/Dockerfile`, `nginx.conf` (proxy `/api` → backend)

## APIs consommées par le tableau de bord

| Domaine | Endpoints |
|---|---|
| Données & Qualité | `/api/overview`, `/api/quality`, `/api/ingest/manifest`, `/api/ingest/status`, `/api/ingest/summary`, `/api/dataset1` |
| Batch & Machines | `/api/machines`, `/api/machines/{id}`, `/api/batch/summary`, `/api/batch/cleaning`, `/api/batch/daily` |
| Entrepôt & Benchmarks | `/api/warehouse/summary`, `/api/warehouse`, `/api/warehouse/contract`, `/api/warehouse/queries`, `/api/warehouse/benchmark`, `/api/warehouse/plots` |
| ML & Prédictions | `/api/model`, `/api/model/features`, `/api/predictions`, `/api/predictions/summary` |
| Temps réel | `/api/alerts`, `/api/alerts/summary`, `/api/state`, `/api/stream/predictions`, `/api/realtime` |

## Build & lancement

```bash
cd frontend && npm run build          # vérification du build de production
docker compose up -d --build frontend # http://localhost:3000 (proxy /api → backend)
```

Chaque tranche est committée sous l'identité Git de son membre et fusionnée
dans `main` (`--no-ff`), conformément au workflow du backend.
