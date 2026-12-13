"""Ventanas fijas (tumbling) en tiempo de evento, con watermark para eventos tardíos."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from .events import Change


@dataclass(slots=True)
class WikiCounts:
    changes: int = 0
    bot_changes: int = 0
    new_pages: int = 0
    bytes_delta: int = 0


@dataclass(slots=True)
class Window:
    start: datetime
    end: datetime
    per_wiki: dict[str, WikiCounts] = field(default_factory=lambda: defaultdict(WikiCounts))
    seen_ids: set[str] = field(default_factory=set)
    # Parcial: la primera ventana (el stream empezó a mitad de ella) o una cerrada al apagar.
    partial: bool = False

    @property
    def total(self) -> int:
        return sum(c.changes for c in self.per_wiki.values())

    @property
    def bot_share(self) -> float:
        total = self.total
        return sum(c.bot_changes for c in self.per_wiki.values()) / total if total else 0.0


@dataclass(slots=True)
class Stats:
    accepted: int = 0
    duplicates: int = 0
    late: int = 0


class TumblingWindows:
    """Agrupa eventos en ventanas de `size` según su tiempo de evento.

    Una ventana se cierra cuando el watermark (el mayor tiempo visto menos `lateness`) pasa su
    final. Un evento que llega para una ventana ya cerrada se cuenta como tardío y no se suma:
    así las cifras publicadas no cambian después de escribirse.
    """

    def __init__(self, size: timedelta, lateness: timedelta) -> None:
        if size <= timedelta(0):
            raise ValueError("size debe ser positivo")
        self.size = size
        self.lateness = lateness
        self.open: dict[datetime, Window] = {}
        self.max_ts: datetime | None = None
        self.closed_until: datetime | None = None  # todo lo anterior ya se publicó
        self.stats = Stats()

    def _window_start(self, ts: datetime) -> datetime:
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        n = (ts - epoch) // self.size
        return epoch + n * self.size

    @property
    def watermark(self) -> datetime | None:
        return None if self.max_ts is None else self.max_ts - self.lateness

    def add(self, change: Change) -> list[Window]:
        """Suma el evento y devuelve las ventanas que quedaron cerradas por el nuevo watermark."""
        start = self._window_start(change.ts)
        if self.closed_until is not None and start < self.closed_until:
            self.stats.late += 1
            return []
        window = self.open.get(start)
        if window is None:
            first = self.max_ts is None and self.closed_until is None and not self.open
            window = self.open[start] = Window(start=start, end=start + self.size, partial=first)
        if change.event_id in window.seen_ids:
            self.stats.duplicates += 1
            return []
        window.seen_ids.add(change.event_id)
        counts = window.per_wiki[change.wiki]
        counts.changes += 1
        counts.bot_changes += change.bot
        counts.new_pages += change.kind == "new"
        counts.bytes_delta += change.bytes_delta
        self.stats.accepted += 1
        if self.max_ts is None or change.ts > self.max_ts:
            self.max_ts = change.ts
        return self._close(self.watermark)

    def _close(self, watermark: datetime | None) -> list[Window]:
        if watermark is None:
            return []
        ready = sorted(s for s, w in self.open.items() if w.end <= watermark)
        closed = [self.open.pop(s) for s in ready]
        if closed:
            self.closed_until = max(self.closed_until or closed[-1].end, closed[-1].end)
        return closed

    def flush(self) -> list[Window]:
        """Cierra todas las ventanas abiertas (fin del stream o apagado ordenado)."""
        closed = [self.open.pop(s) for s in sorted(self.open)]
        for w in closed:
            w.partial = True
        if closed:
            self.closed_until = closed[-1].end
        return closed
