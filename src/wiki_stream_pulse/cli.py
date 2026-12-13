"""Línea de comandos: `wikipulse run` (en vivo o reproduciendo una grabación) y `wikipulse record`."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from datetime import timedelta
from pathlib import Path

from .pipeline import Pipeline
from .sources import replay_events, sse_events

KEEP = ("type", "wiki", "bot", "namespace", "length")


def _strip(raw: str) -> str | None:
    """Deja solo los campos que usa el pipeline: sin usuarios, títulos ni comentarios."""
    try:
        e = json.loads(raw)
        meta = e["meta"]
    except (ValueError, KeyError, TypeError):
        return None
    slim = {"meta": {k: meta.get(k) for k in ("dt", "domain", "id")}}
    slim.update({k: e[k] for k in KEEP if k in e})
    return json.dumps(slim)


async def _record(out: Path, seconds: float) -> int:
    out.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    with out.open("w", encoding="utf-8") as fh:
        async for raw in sse_events():
            slim = _strip(raw)
            if slim:
                fh.write(slim + "\n")
                n += 1
            if loop.time() >= end:
                break
    return n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="wikipulse", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="Procesa el stream (o una grabación) y escribe Parquet")
    run.add_argument("--out", type=Path, default=Path("data/output"))
    run.add_argument("--replay", type=Path, help="Archivo JSONL grabado en lugar del stream en vivo")
    run.add_argument(
        "--speed", type=float, default=0.0, help="Con --replay: 1 = tiempo real, 0 = lo más rápido posible"
    )
    run.add_argument("--window", type=float, default=60, help="Tamaño de ventana en segundos")
    run.add_argument("--lateness", type=float, default=10, help="Tolerancia a eventos tardíos en segundos")
    run.add_argument("--minutes", type=float, help="Detenerse después de N minutos")
    run.add_argument("--max-events", type=int)

    rec = sub.add_parser("record", help="Graba el stream en JSONL (solo campos necesarios)")
    rec.add_argument("--out", type=Path, default=Path("data/sample/recentchange_sample.jsonl"))
    rec.add_argument("--seconds", type=float, default=90)

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.cmd == "record":
        n = asyncio.run(_record(args.out, args.seconds))
        print(f"{n} eventos grabados en {args.out}")
        return

    pipe = Pipeline(args.out, window=timedelta(seconds=args.window), lateness=timedelta(seconds=args.lateness))
    source = replay_events(args.replay, speed=args.speed) if args.replay else sse_events()
    max_seconds = args.minutes * 60 if args.minutes else None
    try:
        s = asyncio.run(pipe.run(source, max_events=args.max_events, max_seconds=max_seconds))
    except KeyboardInterrupt:
        s = pipe.summary
    print(
        f"recibidos={s.received} aceptados={s.accepted} malformados={s.malformed} "
        f"duplicados={s.duplicates} tardíos={s.late} ventanas={s.windows} alertas={len(s.alerts)} → {args.out}"
    )
