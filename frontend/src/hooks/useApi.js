// Hook de chargement API réutilisable — Yassmine (slice Entrepôt & Benchmarks).
// Chargement initial + reload explicite + polling silencieux optionnel.
import { useEffect, useRef, useState } from "react";
import { apiGet } from "../api.js";

export default function useApi(path, { interval = 0, initial = null } = {}) {
  const [data, setData] = useState(initial);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const mounted = useRef(true);
  const timer = useRef(null);

  const load = (silent = false) => {
    if (!silent) setLoading(true);
    return apiGet(path)
      .then((res) => {
        if (mounted.current) {
          setData(res);
          setError("");
        }
      })
      .catch((err) => {
        if (mounted.current && !silent) setError(err.message);
      })
      .finally(() => {
        if (mounted.current) setLoading(false);
      });
  };

  useEffect(() => {
    mounted.current = true;
    load();
    if (interval > 0) {
      timer.current = setInterval(() => load(true), interval);
    }
    return () => {
      mounted.current = false;
      clearInterval(timer.current);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [path, interval]);

  return { data, loading, error, reload: () => load(false) };
}
