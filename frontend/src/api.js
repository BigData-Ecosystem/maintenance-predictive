// Client API partagé (noyau commun) + helpers de formatage.
// Les helpers sont répartis entre les membres :
//   fmtNumber / fmtPercent / fmtDateTime — noyau commun
//   fmtBytes / fmtDigits                  — Alae (slice Batch)
//   fmtDuration / shaShort                — Insaf (slice Données & Qualité)
//   fmtTime / riskTone                    — Motee (slice Temps réel)

export async function apiGet(path) {
  const response = await fetch(path, {
    headers: { Accept: "application/json" },
  });
  if (!response.ok) {
    throw new Error(`Erreur API ${response.status} sur ${path}`);
  }
  return response.json();
}

// POST sans corps pour déclencher une action d'administration (console pipeline).
export async function apiPost(path) {
  const response = await fetch(path, {
    method: "POST",
    headers: { Accept: "application/json" },
  });
  if (!response.ok) {
    let detail = "";
    try {
      detail = (await response.json()).detail || "";
    } catch {
      detail = "";
    }
    throw new Error(detail || `Erreur API ${response.status} sur ${path}`);
  }
  return response.json();
}

// Envoi d'un fichier CSV brut vers la console pipeline (corps = fichier).
export async function apiPostFile(path, file) {
  const response = await fetch(path, {
    method: "POST",
    headers: { Accept: "application/json", "Content-Type": "text/csv" },
    body: file,
  });
  if (!response.ok) {
    let detail = "";
    try {
      detail = (await response.json()).detail || "";
    } catch {
      detail = "";
    }
    throw new Error(detail || `Erreur API ${response.status} sur ${path}`);
  }
  return response.json();
}

export function fmtNumber(value, digits = 0) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return Number(value).toLocaleString("fr-FR", {
    minimumFractionDigits: digits,
    maximumFractionDigits: digits,
  });
}

export function fmtPercent(value, digits = 1) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return `${(Number(value) * 100).toFixed(digits)} %`;
}

export function fmtDateTime(value) {
  if (!value) return "—";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return String(value);
  return d.toLocaleString("fr-FR", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

// Alae — slice Batch : octets + arrondi "propre" des mesures.
export function fmtBytes(bytes) {
  const n = Number(bytes || 0);
  if (!n) return "—";
  if (n < 1024) return `${fmtNumber(n)} o`;
  if (n < 1024 * 1024) return `${fmtNumber(n / 1024, 1)} Ko`;
  return `${fmtNumber(n / (1024 * 1024), 2)} Mo`;
}

export function fmtDigits(value, digits = 2) {
  if (value === null || value === undefined || Number.isNaN(Number(value))) return "—";
  return Number(value).toFixed(digits);
}

// Insaf — slice Données & Qualité : durée lisible + empreinte SHA-256 courte.
export function fmtDuration(seconds) {
  const n = Number(seconds || 0);
  if (n <= 0) return "—";
  if (n < 60) return `${fmtNumber(n, 1)} s`;
  const m = Math.floor(n / 60);
  const s = Math.round(n - m * 60);
  return `${m} min${s ? ` ${s} s` : ""}`;
}

export function shaShort(value) {
  if (!value) return "—";
  return `${String(value).slice(0, 12)}…`;
}

// Motee — slice Temps réel : horodatage sans T + niveau de risque.
export function fmtTime(value) {
  if (!value) return "—";
  return String(value).replace("T", " ").slice(0, 19);
}

export function riskTone(prob) {
  if (prob === null || prob === undefined || Number.isNaN(Number(prob))) return "neutral";
  if (Number(prob) >= 0.7) return "danger";
  if (Number(prob) >= 0.4) return "warning";
  return "success";
}
