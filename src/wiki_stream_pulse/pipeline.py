"""Une fuente → parseo → ventanas → detección de picos → Parquet."""

from __future__ import annotations

import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path

from .anomaly import EwmaDetector
from .events import parse_change
from .sink import ParquetSink
from .windows import TumblingWindows, Window

log = logging.getLogger(__name__)

# Series vigiladas: el total de cambios por ventana y, por wiki, solo las de mucho volumen.
MIN_WIKI_CHANGES = 20


@dataclass
class RunSummary:
    received: int = 0
    malformed: int = 0
    accepted: int = 0
    duplicates: int = 0
    late: int = 0
    windows: int = 0
    alerts: list[dict] = field(default_factory=list)


class Pipeline:
    def __init__(
        self,
        out_dir: Path,
        *,
        window: timedelta = timedelta(seconds=60),
        lateness: timedelta = timedelta(seconds=10),
        detector_kwargs: dict | None = None,
    ) -> None:
        self.windows = TumblingWindows(window, lateness)
        self.sink = ParquetSink(out_dir)
        self.detector_kwargs = detector_kwargs or {}
        self.detectors: dict[str, EwmaDetector] = {}
        self.summary = RunSummary()

    def _detector(self, series: str) -> EwmaDetector:
        if series not in self.detectors:
            self.detectors[series] = EwmaDetector(**self.detector_kwargs)
        return self.detectors[series]

    def _on_closed(self, closed: list[Window]) -> None:
        if not closed:
            return
        alerts: list[dict] = []
        for w in closed:
            if w.partial:  # una ventana incompleta parecería una caída de actividad
                continue
            series = {"total_changes": float(w.total)}
            series.update(
                {f"wiki:{wiki}": float(c.changes) for wiki, c in w.per_wiki.items() if c.changes >= MIN_WIKI_CHANGES}
            )
            for name, value in series.items():
                alert = self._detector(name).update(value)
                if alert:
                    alerts.append(
                        {
                            "window_start": w.start,
                            "series": name,
                            "value": alert.value,
                            "expected": alert.expected,
                            "z": alert.z,
                        }
                    )
                    log.info(
                        "Pico en %s a las %s: %.0f (esperado %.1f, z=%.1f)",
                        name,
                        w.start,
                        value,
                        alert.expected,
                        alert.z,
                    )
        self.sink.write_windows(closed)
        self.sink.write_alerts(alerts)
        self.summary.windows += len(closed)
        self.summary.alerts.extend(alerts)

    async def run(
        self,
        source: AsyncIterator[str],
        *,
        max_events: int | None = None,
        max_seconds: float | None = None,
    ) -> RunSummary:
        started = time.monotonic()
        try:
            async for raw in source:
                self.summary.received += 1
                change = parse_change(raw)
                if change is None:
                    self.summary.malformed += 1
                else:
                    self._on_closed(self.windows.add(change))
                if max_events is not None and self.summary.received >= max_events:
                    break
                if max_seconds is not None and time.monotonic() - started >= max_seconds:
                    break
        finally:
            self._on_closed(self.windows.flush())
            stats = self.windows.stats
            self.summary.accepted, self.summary.duplicates, self.summary.late = (
                stats.accepted,
                stats.duplicates,
                stats.late,
            )
        return self.summary
