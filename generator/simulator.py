"""Core simulator used to augment Dataset #1 into the project's factory data.

The original Kaggle dataset (ziya07/smart-manufacturing-iot-cloud-monitoring-dataset)
provides the entity/sensor layout and failure-mode inspiration (temperature,
vibration, pressure + failure labels).  Its absolute value ranges are not
physically plausible for the factory described in the project brief, so the
generator uses calibrated realistic baselines:

* normal:    temperature ~ 60 C, vibration ~ 2 mm/s, pressure ~ 5 bar
* degradation (1-4 h before failure): temperature and vibration rise, pressure drops
* failure:   panne = 1 for 30 min - 2 h, then the machine is repaired
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import List

import numpy as np
import pandas as pd

SCHEMA = ["machine_id", "event_time", "temperature", "vibration", "pression", "panne"]

# Normal operating point (centre, machine-to-machine std)
BASELINE = {
    "temperature": (60.0, 3.0),
    "vibration": (2.0, 0.15),
    "pression": (5.0, 0.12),
}
# Per-measurement Gaussian noise
NOISE_STD = {"temperature": 1.1, "vibration": 0.07, "pression": 0.055}
# Degradation amplitude ranges (min, max)
RAMP_DELTA = {
    "temperature": (22.0, 38.0),
    "vibration": (4.5, 7.5),
    "pression": (1.6, 2.4),
}
RAMP_DURATION_SECONDS = (3600, 4 * 3600)  # 1h - 4h
FAILURE_DURATION_SECONDS = (1800, 7200)  # 30 min - 2h


@dataclass
class FailureEvent:
    start: float
    end: float
    ramp_start: float
    d_temp: float
    d_vib: float
    d_press: float


@dataclass
class MachineProfile:
    machine_id: str
    temp_mu: float
    vib_mu: float
    pres_mu: float
    failures: List[FailureEvent] = field(default_factory=list)


def _clip(value: float, low: float, high: float) -> float:
    return float(min(max(value, low), high))


def build_machine_profile(
    index: int,
    start_epoch: float,
    days: int,
    interval_seconds: int,
    seed: int,
    failure_rate_per_day: float = 0.15,
    ensure_failures: bool = False,
) -> MachineProfile:
    """Create one machine's baseline parameters and its failure schedule."""
    machine_id = f"M{index + 1:03d}"
    rng = np.random.default_rng(seed + index * 7919)

    profile = MachineProfile(
        machine_id=machine_id,
        temp_mu=_clip(rng.normal(*BASELINE["temperature"]), 52.0, 68.0),
        vib_mu=_clip(rng.normal(*BASELINE["vibration"]), 1.5, 2.6),
        pres_mu=_clip(rng.normal(*BASELINE["pression"]), 4.6, 5.4),
    )

    total_seconds = days * 86400.0
    sim_end = start_epoch + total_seconds
    step = max(interval_seconds, 1)

    def random_event(start_low: float, start_high: float) -> FailureEvent | None:
        if start_high <= start_low:
            return None
        ramp = float(rng.integers(RAMP_DURATION_SECONDS[0], RAMP_DURATION_SECONDS[1] + 1))
        dur = float(rng.integers(FAILURE_DURATION_SECONDS[0], FAILURE_DURATION_SECONDS[1] + 1))
        # round to cadence for reproducibility
        ramp = max(step * 2, round(ramp / step) * step)
        dur = max(step, round(dur / step) * step)
        start = float(rng.uniform(start_low, start_high))
        start = round(start / step) * step
        ramp_start = max(start_epoch + step, start - ramp)
        end = min(sim_end, start + dur)
        if end <= start:
            return None
        return FailureEvent(
            start=start,
            end=end,
            ramp_start=ramp_start,
            d_temp=float(rng.uniform(*RAMP_DELTA["temperature"])),
            d_vib=float(rng.uniform(*RAMP_DELTA["vibration"])),
            d_press=float(rng.uniform(*RAMP_DELTA["pression"])),
        )

    for day in range(days):
        if rng.random() >= failure_rate_per_day:
            continue
        day_start = start_epoch + day * 86400.0
        # leave room so ramp + failure mostly fit in the day
        low = day_start + 4 * 3600.0
        high = min(day_start + 22 * 3600.0, sim_end - 1800.0)
        event = random_event(low, high)
        if event is None:
            continue
        if profile.failures and event.ramp_start < profile.failures[-1].end + 1800.0:
            continue
        profile.failures.append(event)

    if ensure_failures and not profile.failures:
        total = total_seconds
        # Place one failure around 55-70 % of the simulated period
        center = start_epoch + total * 0.62
        event = random_event(max(start_epoch + 600, center - 900), min(sim_end - 900, center))
        if event is not None:
            profile.failures.append(event)

    return profile


def simulate_segment(
    profile: MachineProfile,
    start_epoch: float,
    end_epoch: float,
    interval_seconds: int,
    rng: np.random.Generator,
) -> pd.DataFrame:
    """Vectorised simulation of one machine on [start_epoch, end_epoch)."""
    n = int(round((end_epoch - start_epoch) / interval_seconds))
    if n <= 0:
        return pd.DataFrame(columns=SCHEMA)

    t = start_epoch + np.arange(n, dtype=np.float64) * interval_seconds
    hours = ((t - t[0]) // 3600.0) % 24
    # mild daily thermal cycle around the machine baseline
    temp = profile.temp_mu + 0.8 * np.sin((hours - 8.0) * 2.0 * np.pi / 24.0)
    temp += rng.normal(0.0, NOISE_STD["temperature"], n)
    vib = profile.vib_mu + rng.normal(0.0, NOISE_STD["vibration"], n)
    pres = profile.pres_mu + rng.normal(0.0, NOISE_STD["pression"], n)
    panne = np.zeros(n, dtype=np.int8)

    for event in profile.failures:
        if event.end <= start_epoch or event.ramp_start >= end_epoch:
            continue
        ramp_mask = (t >= event.ramp_start) & (t < event.start)
        if ramp_mask.any():
            p = (t[ramp_mask] - event.ramp_start) / max(event.start - event.ramp_start, 1.0)
            p = np.clip(p, 0.0, 1.0)
            smooth = p * p * (3.0 - 2.0 * p)
            temp[ramp_mask] += event.d_temp * smooth
            vib[ramp_mask] += event.d_vib * smooth
            pres[ramp_mask] -= event.d_press * smooth
        fail_mask = (t >= event.start) & (t < event.end)
        if fail_mask.any():
            # At failure the machine stays at the degraded plateau
            extra = 1.0 + 0.03 * np.minimum((t[fail_mask] - event.start) / 3600.0, 2.0)
            temp[fail_mask] += event.d_temp * extra
            vib[fail_mask] += event.d_vib * extra
            pres[fail_mask] -= event.d_press * np.minimum(extra, 1.08)
            panne[fail_mask] = 1

    temp = np.clip(np.round(temp, 2), -20.0, 250.0)
    vib = np.clip(np.round(vib, 3), 0.0, 100.0)
    pres = np.clip(np.round(pres, 3), 0.3, 20.0)

    timestamps = pd.to_datetime(t, unit="s").strftime("%Y-%m-%d %H:%M:%S")
    return pd.DataFrame(
        {
            "machine_id": profile.machine_id,
            "event_time": timestamps,
            "temperature": temp,
            "vibration": vib,
            "pression": pres,
            "panne": panne,
        }
    )
