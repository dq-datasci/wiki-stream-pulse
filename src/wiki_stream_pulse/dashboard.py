"""Dashboard en vivo: lee el Parquet que escribe el pipeline y se refresca solo.

uv run --extra dashboard streamlit run src/wiki_stream_pulse/dashboard.py -- --out data/output
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

parser = argparse.ArgumentParser()
parser.add_argument("--out", type=Path, default=Path("data/output"))
parser.add_argument("--refresh", type=float, default=5.0)
args, _ = parser.parse_known_args(sys.argv[1:])
WINDOWS = (args.out / "windows" / "*.parquet").as_posix()
ALERTS = (args.out / "alerts" / "*.parquet").as_posix()

st.set_page_config(page_title="Wiki Stream Pulse", page_icon="📡", layout="wide")
st.title("📡 Wiki Stream Pulse")
st.caption("Cambios en todos los proyectos de Wikimedia, agregados por ventana de tiempo de evento.")


def query(sql: str, glob: str):
    if not any(Path(glob).parent.glob("*.parquet")):
        return None
    with duckdb.connect() as con:
        return con.execute(sql.replace("{src}", f"read_parquet('{glob}')")).df()


@st.fragment(run_every=args.refresh)
def live() -> None:
    totals = query(
        """
        SELECT window_start, sum(changes) AS changes,
               sum(bot_changes)::DOUBLE / sum(changes) AS bot_share,
               sum(new_pages) AS new_pages, sum(bytes_delta) AS bytes_delta
        FROM {src} WHERE NOT partial GROUP BY window_start ORDER BY window_start
        """,
        WINDOWS,
    )
    if totals is None or totals.empty:
        st.info(f"Esperando ventanas cerradas en {args.out} … ¿está corriendo `wikipulse run`?")
        return

    last = totals.iloc[-1]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Cambios (última ventana)", f"{int(last.changes):,}")
    c2.metric("Hechos por bots", f"{last.bot_share:.0%}")
    c3.metric("Páginas nuevas", f"{int(last.new_pages):,}")
    c4.metric("Ventanas completas", f"{len(totals):,}")

    alerts = query("SELECT * FROM {src} ORDER BY window_start", ALERTS)
    fig = px.line(totals, x="window_start", y="changes", labels={"window_start": "", "changes": "cambios por ventana"})
    if alerts is not None and not alerts.empty:
        total_alerts = alerts[alerts.series == "total_changes"]
        fig.add_scatter(x=total_alerts.window_start, y=total_alerts.value, mode="markers", name="pico", marker_size=11)
    st.plotly_chart(fig, use_container_width=True)

    left, right = st.columns(2)
    top = query(
        """
        SELECT wiki, sum(changes) AS changes, sum(bot_changes)::DOUBLE / sum(changes) AS bot_share
        FROM {src} GROUP BY wiki ORDER BY changes DESC LIMIT 12
        """,
        WINDOWS,
    )
    left.subheader("Wikis más activas")
    left.plotly_chart(
        px.bar(
            top,
            x="changes",
            y="wiki",
            orientation="h",
            color="bot_share",
            color_continuous_scale=px.colors.sequential.Blues[3:],
            range_color=(0, 1),
        ).update_yaxes(autorange="reversed"),
        use_container_width=True,
    )
    right.subheader("Picos detectados (EWMA, |z| ≥ 3.5)")
    if alerts is None or alerts.empty:
        right.write("Sin picos por ahora.")
    else:
        right.dataframe(
            alerts.sort_values("window_start", ascending=False).round(2), hide_index=True, use_container_width=True
        )


live()
