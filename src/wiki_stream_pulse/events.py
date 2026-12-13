"""Evento de Wikimedia `recentchange` reducido a los campos que usa el pipeline."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class Change:
    event_id: str
    ts: datetime  # tiempo del evento (meta.dt), con zona horaria UTC
    wiki: str
    kind: str  # edit, new, log, categorize
    bot: bool
    bytes_delta: int  # length.new - length.old; 0 si el evento no trae tamaños


def parse_change(raw: str | bytes | dict) -> Change | None:
    """Convierte un JSON de recentchange en Change. Devuelve None si falta algo esencial.

    El stream real trae eventos de otros esquemas y, a veces, líneas cortadas: se descartan
    sin romper el pipeline y el llamador lleva la cuenta.
    """
    try:
        data = raw if isinstance(raw, dict) else json.loads(raw)
        meta = data["meta"]
        ts = datetime.fromisoformat(meta["dt"].replace("Z", "+00:00"))
        if ts.tzinfo is None:
            return None
        length = data.get("length") or {}
        delta = int(length.get("new") or 0) - int(length.get("old") or 0)
        return Change(
            event_id=str(meta["id"]),
            ts=ts,
            wiki=str(data["wiki"]),
            kind=str(data["type"]),
            bot=bool(data.get("bot", False)),
            bytes_delta=delta,
        )
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
