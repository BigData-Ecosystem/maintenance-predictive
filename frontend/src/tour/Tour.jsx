// Visite guidée interactive : spotlight sur les éléments réels, navigation
// automatique entre les pages, carte d'explication, clavier + persistance.
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { TOUR_STEPS } from "./steps.js";

const CARD_WIDTH = 360;
const CARD_GAP = 16;
const VIEW_PAD = 12;

export default function Tour({ activePage, onNavigate, onClose }) {
  const [index, setIndex] = useState(0);
  const [rect, setRect] = useState(null);
  const [cardH, setCardH] = useState(250);
  const [ready, setReady] = useState(false);
  const cardRef = useRef(null);
  const step = TOUR_STEPS[index];
  const isLast = index === TOUR_STEPS.length - 1;

  const findTarget = useCallback(() => {
    if (!step.target) return null;
    return document.querySelector(step.target);
  }, [step]);

  const measureEl = useCallback((el) => {
    if (!el || !el.isConnected) {
      setRect(null);
      return;
    }
    const r = el.getBoundingClientRect();
    if (r.width <= 0 && r.height <= 0) {
      setRect(null);
      return;
    }
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    const pad = 8;
    const top = Math.max(pad, r.top);
    const bottom = Math.min(vh - pad, r.bottom);
    const left = Math.max(pad, r.left);
    const right = Math.min(vw - pad, r.right);
    if (right - left < 4 || bottom - top < 4) {
      setRect(null);
      return;
    }
    const nextRect = {
      top: Math.max(4, top - 6),
      left: Math.max(4, left - 6),
      width: Math.max(8, right - left + 12),
      height: Math.max(8, bottom - top + 12),
    };
    setRect((prev) => {
      if (
        prev &&
        Math.abs(prev.top - nextRect.top) < 0.5 &&
        Math.abs(prev.left - nextRect.left) < 0.5 &&
        Math.abs(prev.width - nextRect.width) < 0.5 &&
        Math.abs(prev.height - nextRect.height) < 0.5
      ) {
        return prev;
      }
      return nextRect;
    });
  }, []);

  // Positionne la cible à chaque étape (navigation automatique si besoin).
  useEffect(() => {
    let cancelled = false;
    const timers = [];
    setReady(false);
    setRect(null);
    const needsNav = Boolean(step.page && activePage !== step.page);
    if (needsNav) onNavigate(step.page);
    const reveal = () => {
      if (cancelled) return;
      const el = findTarget();
      if (!el) {
        setRect(null);
        setReady(true);
        return;
      }
      try {
        el.scrollIntoView({ block: "center", inline: "nearest", behavior: "auto" });
      } catch {
        el.scrollIntoView();
      }
      timers.push(
        setTimeout(() => {
          if (cancelled) return;
          const current = findTarget() || el;
          measureEl(current);
          setReady(true);
        }, 90)
      );
    };
    // Laisse le temps à la transition SPA de la page si on vient de naviguer.
    timers.push(setTimeout(reveal, needsNav ? 320 : 50));
    return () => {
      cancelled = true;
      timers.forEach((id) => clearTimeout(id));
    };
  }, [index, step, activePage, onNavigate, findTarget, measureEl]);

  // Suit les redimensionnements et le défilement (page ou menu).
  useEffect(() => {
    const update = () => {
      const el = findTarget();
      if (el) measureEl(el);
    };
    window.addEventListener("resize", update);
    document.addEventListener("scroll", update, true);
    const id = setInterval(update, 350);
    return () => {
      window.removeEventListener("resize", update);
      document.removeEventListener("scroll", update, true);
      clearInterval(id);
    };
  }, [findTarget, measureEl]);

  useLayoutEffect(() => {
    if (!ready) return;
    const h = cardRef.current?.offsetHeight;
    if (h && Math.abs(h - cardH) > 1) setCardH(h);
  }, [ready, index, rect, cardH]);

  const close = useCallback(() => onClose(), [onClose]);
  const finish = useCallback(() => {
    onNavigate("dashboard");
    onClose();
  }, [onNavigate, onClose]);
  const next = useCallback(() => {
    if (isLast) finish();
    else setIndex((i) => Math.min(i + 1, TOUR_STEPS.length - 1));
  }, [isLast, finish]);
  const prev = useCallback(() => setIndex((i) => Math.max(0, i - 1)), []);

  useEffect(() => {
    const onKey = (event) => {
      if (event.key === "Escape") {
        event.preventDefault();
        close();
      } else if (event.key === "ArrowRight") {
        event.preventDefault();
        next();
      } else if (event.key === "ArrowLeft") {
        event.preventDefault();
        prev();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [next, prev, close]);

  const cardStyle = useMemo(() => {
    if (!rect) return undefined;
    const vw = window.innerWidth;
    const vh = window.innerHeight;
    const width = Math.min(CARD_WIDTH, vw - 24);
    const h = cardH || 250;
    const spaceRight = vw - (rect.left + rect.width) - CARD_GAP - VIEW_PAD;
    const spaceBottom = vh - (rect.top + rect.height) - CARD_GAP - VIEW_PAD;
    const spaceTop = rect.top - CARD_GAP - VIEW_PAD;
    let top;
    let left;
    if (spaceRight >= width && rect.width <= vw * 0.55) {
      left = rect.left + rect.width + CARD_GAP;
      top = rect.top + rect.height / 2 - h / 2;
    } else if (spaceBottom >= Math.min(h, 210)) {
      left = rect.left + rect.width / 2 - width / 2;
      top = rect.top + rect.height + CARD_GAP;
    } else if (spaceTop >= Math.min(h, 210)) {
      left = rect.left + rect.width / 2 - width / 2;
      top = rect.top - CARD_GAP - h;
    } else {
      left = (vw - width) / 2;
      top = vh - h - 16;
    }
    top = Math.min(Math.max(top, VIEW_PAD), Math.max(VIEW_PAD, vh - h - VIEW_PAD));
    left = Math.min(Math.max(left, VIEW_PAD), Math.max(VIEW_PAD, vw - width - VIEW_PAD));
    return { top, left, width };
  }, [rect, cardH]);

  const blockers = rect
    ? [
        { top: 0, left: 0, width: "100vw", height: Math.max(0, rect.top) },
        {
          top: rect.top + rect.height,
          left: 0,
          width: "100vw",
          height: Math.max(0, window.innerHeight - (rect.top + rect.height)),
        },
        { top: rect.top, left: 0, width: Math.max(0, rect.left), height: rect.height },
        {
          top: rect.top,
          left: rect.left + rect.width,
          width: Math.max(0, window.innerWidth - (rect.left + rect.width)),
          height: rect.height,
        },
      ]
    : null;

  return (
    <div className="tour-root" role="dialog" aria-modal="true" aria-label="Visite guidée">
      {blockers ? (
        <>
          {blockers.map((box, i) => (
            <div key={i} className="tour-blocker" style={box} />
          ))}
          <div
            className="tour-spotlight"
            style={{
              top: rect.top,
              left: rect.left,
              width: rect.width,
              height: rect.height,
            }}
          />
          {step.advanceOnClick ? (
            <button
              type="button"
              className="tour-click-catcher"
              style={{
                top: rect.top,
                left: rect.left,
                width: rect.width,
                height: rect.height,
              }}
              onClick={next}
              aria-label="Cliquer sur l'élément surligné pour continuer"
              title="Cliquer pour continuer"
            />
          ) : null}
        </>
      ) : (
        <div className="tour-blocker tour-blocker-full" />
      )}

      {ready ? (
        <div
          ref={cardRef}
          className={`tour-card ${rect ? "" : "tour-card-center"}`}
          style={rect ? cardStyle : undefined}
        >
          <div className="tour-card-top">
            <span className="tour-step-count">
              Étape {index + 1} / {TOUR_STEPS.length}
            </span>
            <button
              type="button"
              className="tour-close"
              onClick={close}
              aria-label="Fermer la visite guidée"
              title="Fermer"
            >
              ×
            </button>
          </div>
          <h3 className="tour-title">{step.title}</h3>
          <p className="tour-body">{step.body}</p>
          <div className="tour-progress" aria-hidden="true">
            {TOUR_STEPS.map((_, i) => (
              <span key={i} className={`tour-dot ${i === index ? "tour-dot-active" : ""}`} />
            ))}
          </div>
          <div className="tour-actions">
            <button type="button" className="tour-skip" onClick={close}>
              {isLast ? "Fermer" : "Passer la visite"}
            </button>
            <div className="tour-nav-buttons">
              {index > 0 ? (
                <button type="button" className="btn" onClick={prev}>
                  Précédent
                </button>
              ) : null}
              <button type="button" className="btn btn-primary" onClick={next}>
                {isLast ? "Terminer" : "Suivant"}
                {!isLast ? <i className="fas fa-arrow-right" style={{ marginLeft: 6 }} /> : null}
              </button>
            </div>
          </div>
        </div>
      ) : null}
    </div>
  );
}
