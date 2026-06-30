"""Dashboard de servimento (F4) — Operação Maracanã.

Sala de controle da transmissão ao vivo. Quatro painéis exigidos pelo desafio:
  1. CCV por região
  2. Rebuffering rolling de 5 min por CDN
  3. Alerta visual de degradação (cdn-b)
  4. Impacto comercial por marker SCTE-35

Lê a Gold via DuckDB. Rode:  make dashboard
"""
from __future__ import annotations

import importlib
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from maracana.common.config import load_config
from maracana.dashboard import queries as Q
from maracana.dashboard.theme import CDN_COLORS, ccv_chart, inject_css, rebuffer_chart, revenue_chart

# Streamlit mantém módulos importados em sys.modules entre reruns.
# Se o servidor subiu antes de funções novas existirem em queries.py, o reload
# do app.py sozinho não atualiza o módulo — daí o AttributeError. Forçamos reload.
importlib.reload(Q)

st.set_page_config(
    page_title="Operação Maracanã",
    page_icon="📡",
    layout="wide",
    initial_sidebar_state="collapsed",
)
inject_css()
cfg = load_config()


def _brl(value: float) -> str:
    return f"R$ {value:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


def _pct(value: float) -> str:
    return f"{value * 100:.1f}%"


@st.cache_data(show_spinner="Carregando dados…")
def load_all(_cache_version: int = 3):
    """_cache_version força invalidação quando a forma dos dados muda."""
    return Q.load_dashboard_data(cfg)


data = load_all()
k = data["kpis"]
alerts = data["alerts"]
health = data["health"]
overlap = data["overlap"]
ad = data["ad"]
net = data["network"]

# --- Cabeçalho -------------------------------------------------------------
h_left, h_right = st.columns([4, 1])
with h_left:
    st.markdown(
        '<p class="dash-title">Operação Maracanã</p>'
        '<p class="dash-sub">Final do Brasileirão 2026 · telemetria de audiência & QoE · Gold (DuckDB)</p>',
        unsafe_allow_html=True,
    )
with h_right:
    st.markdown(
        '<div style="text-align:right;padding-top:0.4rem;">'
        '<span class="live-badge"><span class="live-dot"></span>AO VIVO</span>'
        f'<div class="dash-sub" style="margin-top:0.4rem;">atualizado {datetime.now(timezone.utc):%H:%M UTC}</div>'
        "</div>",
        unsafe_allow_html=True,
    )

# --- Alertas ---------------------------------------------------------------
if alerts.empty:
    st.markdown(
        '<div class="ok-card">✅ Todas as CDNs dentro do SLO de rebuffering '
        f'(limiar {cfg.alert_rebuffer_threshold:.0%}).</div>',
        unsafe_allow_html=True,
    )
else:
    for _, a in alerts.iterrows():
        ini, fim = a["inicio"].strftime("%H:%M"), a["fim"].strftime("%H:%M")
        overlap_txt = ""
        if not overlap.empty:
            ov = overlap[overlap["cdn"] == a["cdn"]]
            if not ov.empty:
                top = ov.sort_values("receita_brl", ascending=False).iloc[0]
                overlap_txt = (
                    f" Coincide com o break SCTE {int(top['scte_id'])} "
                    f"({_brl(top['receita_brl'])}, {int(top['sessoes'])} sessões simultâneas)."
                )
        st.markdown(
            f'<div class="alert-card">'
            f"<h4>🚨 {a['cdn']} degradada — rebuffer rolling {_pct(a['pico'])}</h4>"
            f"<p>Janela <strong>{ini} – {fim} UTC</strong> "
            f"({int(a['janelas'])} min acima do SLO de {cfg.alert_rebuffer_threshold:.0%}). "
            f"Ação sugerida: rebalancear tráfego.{overlap_txt}</p>"
            f"</div>",
            unsafe_allow_html=True,
        )

# --- KPIs ------------------------------------------------------------------
m1, m2, m3, m4, m5 = st.columns(5)
m1.metric("Pico de CCV", f"{int(k['peak_ccv']):,}".replace(",", "."))
m2.metric("Sessões", f"{int(k['sessions']):,}".replace(",", "."))
m3.metric("Conclusão", f"{k['completion_pct']:.1f}%")
m4.metric("Rebuffer médio", _pct(k["avg_rebuf_ratio"]))
m5.metric("Receita ads", _brl(k["revenue_brl"]))

# --- Audiência + saúde CDN -------------------------------------------------
col_ccv, col_status = st.columns([2.4, 1])

with col_ccv:
    with st.container(border=True):
        st.markdown("**Audiência · CCV por região**")
        st.caption("Viewers concorrentes (sessões distintas/min), empilhados por região.")
        st.altair_chart(ccv_chart(data["ccv"]), width="stretch")

with col_status:
    with st.container(border=True):
        st.markdown("**Saúde das CDNs**")
        st.caption("Pico do rebuffer rolling vs SLO.")
        for _, row in health.iterrows():
            ok = row["status"] == "saudável"
            pill = "cdn-ok" if ok else "cdn-bad"
            icon = "✓" if ok else "!"
            color = CDN_COLORS.get(row["cdn"], "#64748b")
            st.markdown(
                f'<div style="margin-bottom:0.75rem;padding:0.6rem 0.7rem;'
                f'background:#0b0f14;border-radius:8px;border-left:3px solid {color};">'
                f'<div style="display:flex;justify-content:space-between;align-items:center;">'
                f'<strong style="color:#f1f5f9;">{row["cdn"]}</strong>'
                f'<span class="cdn-pill {pill}">{icon} {row["status"]}</span></div>'
                f'<div style="color:#94a3b8;font-size:0.78rem;margin-top:0.3rem;">'
                f'pico {_pct(row["pico"])} · média {_pct(row["media"])} · '
                f'{int(row["acima_slo"])} min acima do SLO</div></div>',
                unsafe_allow_html=True,
            )

# --- QoE / rebuffer --------------------------------------------------------
with st.container(border=True):
    st.markdown(f"**QoE · Rebuffering rolling {cfg.rolling_window_minutes} min por CDN**")
    st.caption(
        "buffer_starts ÷ heartbeats na janela móvel. "
        "Faixa vermelha = intervalo de degradação; linha tracejada = SLO."
    )
    st.altair_chart(
        rebuffer_chart(data["rebuffer"], cfg.alert_rebuffer_threshold, alerts),
        width="stretch",
    )

# --- Schema v2 / network_type (F6) -----------------------------------------
with st.container(border=True):
    st.markdown("**Schema v2 · network_type**")
    st.caption(
        "Campo novo propagado contrato → Silver → Gold. Sessões v1 ficam com "
        "`network_type = unknown` (default BACKWARD)."
    )
    n1, n2, n3 = st.columns(3)
    v2_pct = 100.0 * net["v2_sessions"] / net["total"] if net["total"] else 0
    n1.metric("Sessões v2", f"{net['v2_sessions']:,}".replace(",", "."))
    n2.metric("Total sessões", f"{net['total']:,}".replace(",", "."))
    n3.metric("Share v2", f"{v2_pct:.1f}%")
    if net["by_network"]:
        net_df = pd.DataFrame(
            [{"network_type": k, "sessões": v} for k, v in net["by_network"].items()]
        ).set_index("network_type")
        st.bar_chart(net_df, height=220)

# --- Comercial -------------------------------------------------------------
c_chart, c_table = st.columns([1, 1.6])

with c_chart:
    with st.container(border=True):
        st.markdown("**Receita por marker**")
        st.caption("Laranja = breaks longos (≥ 5 min).")
        st.altair_chart(revenue_chart(ad), width="stretch")

with c_table:
    with st.container(border=True):
        st.markdown("**Impacto comercial · SCTE-35**")
        st.caption("Reconciliação Gold × ad_decisions (ponte marker_id).")
        display = ad.copy()
        display["receita_brl"] = display["receita_brl"].map(_brl)
        display["marker_id"] = display["marker_id"].str[:8] + "…"
        display = display.rename(columns={
            "scte_id": "SCTE",
            "inicio": "início",
            "dur_s": "dur (s)",
            "impressoes": "impressões",
            "anunciantes": "anunc.",
            "receita_brl": "receita",
            "sessoes_simultaneas": "sessões",
            "marker_id": "marker",
        })
        st.dataframe(display, width="stretch", hide_index=True, height=300)
        st.caption(
            f"Total: **{_brl(ad['receita_brl'].sum())}** · "
            f"{int(ad['impressoes'].sum()):,} impressões".replace(",", ".")
        )
