"""Tema visual e helpers de gráfico do dashboard."""
from __future__ import annotations

import altair as alt
import streamlit as st

# Paleta fixa — regiões BR e CDNs têm cor estável entre painéis.
REGION_COLORS = {
    "N": "#3b82f6",
    "NE": "#8b5cf6",
    "CO": "#06b6d4",
    "SE": "#f59e0b",
    "S": "#22c55e",
}
CDN_COLORS = {
    "cdn-a": "#22c55e",
    "cdn-b": "#ef4444",
    "cdn-c": "#3b82f6",
}

CHART_HEIGHT = 340


def inject_css() -> None:
    st.markdown(
        """
        <style>
          .block-container { padding-top: 1.25rem; max-width: 1400px; }
          div[data-testid="stMetric"] {
            background: linear-gradient(145deg, #151b24 0%, #1a2230 100%);
            border: 1px solid #243044;
            border-radius: 12px;
            padding: 0.85rem 1rem;
          }
          div[data-testid="stMetric"] label { color: #8b9cb3 !important; font-size: 0.78rem; }
          div[data-testid="stMetric"] [data-testid="stMetricValue"] {
            font-size: 1.55rem; font-weight: 700; color: #f1f5f9;
          }
          .dash-header {
            display: flex; align-items: center; justify-content: space-between;
            margin-bottom: 0.5rem;
          }
          .dash-title { font-size: 1.65rem; font-weight: 700; color: #f8fafc; margin: 0; }
          .dash-sub { color: #64748b; font-size: 0.85rem; margin-top: 0.15rem; }
          .live-badge {
            display: inline-flex; align-items: center; gap: 0.45rem;
            background: #14532d; color: #86efac; border: 1px solid #166534;
            border-radius: 999px; padding: 0.35rem 0.85rem; font-size: 0.75rem;
            font-weight: 600; letter-spacing: 0.04em;
          }
          .live-dot {
            width: 8px; height: 8px; border-radius: 50%; background: #22c55e;
            box-shadow: 0 0 8px #22c55e; animation: pulse 1.8s infinite;
          }
          @keyframes pulse {
            0%, 100% { opacity: 1; } 50% { opacity: 0.45; }
          }
          .alert-card {
            background: linear-gradient(90deg, #450a0a 0%, #1a1010 100%);
            border: 1px solid #991b1b; border-left: 4px solid #ef4444;
            border-radius: 10px; padding: 1rem 1.25rem; margin: 0.75rem 0 1rem 0;
          }
          .alert-card h4 { color: #fecaca; margin: 0 0 0.35rem 0; font-size: 1rem; }
          .alert-card p { color: #fca5a5; margin: 0; font-size: 0.88rem; line-height: 1.45; }
          .ok-card {
            background: linear-gradient(90deg, #052e16 0%, #101a14 100%);
            border: 1px solid #166534; border-left: 4px solid #22c55e;
            border-radius: 10px; padding: 0.85rem 1.25rem; margin: 0.75rem 0 1rem 0;
            color: #86efac; font-size: 0.88rem;
          }
          .cdn-pill {
            display: inline-block; border-radius: 6px; padding: 0.15rem 0.5rem;
            font-size: 0.72rem; font-weight: 600;
          }
          .cdn-ok { background: #14532d; color: #86efac; }
          .cdn-bad { background: #450a0a; color: #fca5a5; }
        </style>
        """,
        unsafe_allow_html=True,
    )


def _base_config() -> alt.Config:
    return alt.Config(
        view=alt.ViewConfig(strokeWidth=0),
        axis=alt.AxisConfig(
            gridColor="#243044",
            domainColor="#334155",
            labelColor="#94a3b8",
            titleColor="#cbd5e1",
            tickColor="#334155",
        ),
        legend=alt.LegendConfig(
            labelColor="#cbd5e1",
            titleColor="#e2e8f0",
        ),
        title=alt.TitleConfig(color="#f1f5f9", fontSize=14, anchor="start"),
    )


def ccv_chart(df, height: int = CHART_HEIGHT) -> alt.Chart:
    """CCV empilhado por região."""
    regions = sorted(df["region"].unique())
    domain = regions
    range_ = [REGION_COLORS.get(r, "#64748b") for r in regions]
    return (
        alt.Chart(df)
        .mark_area(opacity=0.82, interpolate="monotone")
        .encode(
            x=alt.X("window_start:T", title="horário (UTC)", axis=alt.Axis(format="%H:%M")),
            y=alt.Y("ccv:Q", title="viewers concorrentes", stack="zero"),
            color=alt.Color("region:N", title="região", scale=alt.Scale(domain=domain, range=range_)),
            tooltip=[
                alt.Tooltip("window_start:T", title="minuto", format="%H:%M"),
                alt.Tooltip("region:N", title="região"),
                alt.Tooltip("ccv:Q", title="CCV", format=",.0f"),
            ],
        )
        .properties(height=height)
        .configure(**_base_config().to_dict())
    )


def rebuffer_chart(df, threshold: float, alert_windows, height: int = CHART_HEIGHT) -> alt.Chart:
    """Rebuffer rolling por CDN com faixa de alerta e destaque da degradação."""
    cdns = sorted(df["cdn"].unique())
    domain = cdns
    range_ = [CDN_COLORS.get(c, "#64748b") for c in cdns]

    base = alt.Chart(df).encode(
        x=alt.X("window_start:T", title="horário (UTC)", axis=alt.Axis(format="%H:%M")),
        y=alt.Y("rebuffer_rolling:Q", title="rebuffer rolling", axis=alt.Axis(format="%")),
        color=alt.Color("cdn:N", title="CDN", scale=alt.Scale(domain=domain, range=range_)),
        tooltip=[
            alt.Tooltip("window_start:T", title="minuto", format="%H:%M"),
            alt.Tooltip("cdn:N", title="CDN"),
            alt.Tooltip("rebuffer_rolling:Q", title="rebuffer", format=".2%"),
        ],
    )
    lines = base.mark_line(strokeWidth=2.5)
    points = base.mark_circle(size=30, opacity=0.0).encode(
        opacity=alt.condition(
            alt.datum.rebuffer_rolling > threshold,
            alt.value(1),
            alt.value(0),
        ),
        size=alt.condition(
            alt.datum.rebuffer_rolling > threshold,
            alt.value(55),
            alt.value(0),
        ),
    )
    rule = alt.Chart().mark_rule(strokeDash=[6, 4], color="#ef4444", strokeWidth=1.5).encode(
        y=alt.datum(threshold)
    )
    text = alt.Chart({"values": [{"y": threshold, "label": f"SLO {threshold:.0%}"}]}).mark_text(
        align="left", dx=6, dy=-6, color="#ef4444", fontSize=11
    ).encode(y="y:Q", text="label:N")

    layers = [lines, points, rule, text]

    # Sombreia o intervalo de degradação detectado (ex.: cdn-b).
    if not alert_windows.empty:
        shade_data = alert_windows[["inicio", "fim", "cdn"]].to_dict("records")
        shade = alt.Chart(alt.Data(values=shade_data)).mark_rect(
            opacity=0.12, color="#ef4444"
        ).encode(
            x=alt.X("inicio:T"),
            x2="fim:T",
        )
        layers = [shade] + layers

    return alt.layer(*layers).properties(height=height).configure(**_base_config().to_dict())


def revenue_chart(df, height: int = 280) -> alt.Chart:
    """Barras horizontais de receita por marker SCTE-35."""
    plot = df.copy()
    plot["label"] = "SCTE " + plot["scte_id"].astype(str)
    plot = plot.sort_values("receita_brl", ascending=True)
    return (
        alt.Chart(plot)
        .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
        .encode(
            y=alt.Y("label:N", title="marker", sort="-x"),
            x=alt.X("receita_brl:Q", title="receita (R$)"),
            color=alt.condition(
                alt.datum.dur_s >= 300,
                alt.value("#f59e0b"),
                alt.value("#3b82f6"),
            ),
            tooltip=[
                alt.Tooltip("label:N", title="marker"),
                alt.Tooltip("inicio:N", title="início"),
                alt.Tooltip("dur_s:Q", title="duração (s)"),
                alt.Tooltip("receita_brl:Q", title="receita", format=",.2f"),
                alt.Tooltip("impressoes:Q", title="impressões", format=",.0f"),
            ],
        )
        .properties(height=height)
        .configure(**_base_config().to_dict())
    )
