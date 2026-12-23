// Hook de polling temps réel — Motee (slice Temps réel).
// Incrémente `tick` à chaque intervalle pour déclencher un rechargement silencieux.
import { useEffect, useRef, useState } from "react";

export default function usePolling({ interval = 5000, initialLive = true, enabled = true } = {}) {
  const [live, setLive] = useState(initialLive);
  const [tick, setTick] = useState(0);
  const timer = useRef(null);

  useEffect(() => {
    if (!enabled || !live) return undefined;
    timer.current = setInterval(() => setTick((t) => t + 1), interval);
    return () => clearInterval(timer.current);
  }, [live, interval, enabled]);

  return { live, setLive, tick };
}
