"""
Live analytics dashboard for the real-time e-commerce pipeline.

Reads from Apache Druid's SQL API (Router :8888).
Data path: Python producer → Kafka → Druid → this dashboard.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

DRUID_SQL_URL = "http://localhost:8888/druid/v2/sql"
REFRESH_SECONDS = 5

COLOURS = {
    "ink": "#0F1C2E",
    "muted": "#5B6B7C",
    "line": "#D7DEE7",
    "teal": "#0F766E",
    "steel": "#334155",
    "chart": ["#0F766E", "#1E3A5F", "#0EA5E9", "#64748B", "#F59E0B"],
}

PLOTLY_LAYOUT = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(family="Manrope, sans-serif", color=COLOURS["ink"], size=13),
    margin=dict(l=8, r=8, t=8, b=8),
    hoverlabel=dict(bgcolor="white", font_size=13, font_family="Manrope"),
)

CSS = """
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Manrope:wght@400;500;600;700&family=Syne:wght@600;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    --ink: #0F1C2E;
    --muted: #5B6B7C;
    --line: #D7DEE7;
    --panel: #FFFFFF;
    --teal: #0F766E;
    --teal-soft: #CCFBF1;
    --canvas-1: #F4F7FB;
    --canvas-2: #E8EEF5;
  }

  .stApp {
    background:
      radial-gradient(1200px 500px at 10% -10%, #D8F3EF 0%, transparent 55%),
      radial-gradient(900px 400px at 100% 0%, #D9E6F6 0%, transparent 50%),
      linear-gradient(180deg, var(--canvas-1) 0%, var(--canvas-2) 100%);
    color: var(--ink);
    font-family: "Manrope", sans-serif;
  }

  #MainMenu, footer, header { visibility: hidden; }
  .stDeployButton { display: none; }
  div[data-testid="stToolbar"] { display: none; }
  .block-container {
    padding-top: 1.4rem !important;
    padding-bottom: 2.5rem !important;
    max-width: 1200px;
  }

  .hero {
    display: flex;
    justify-content: space-between;
    align-items: flex-end;
    gap: 1.5rem;
    padding-bottom: 1.25rem;
    border-bottom: 1px solid var(--line);
    margin-bottom: 1.25rem;
  }
  .brand {
    font-family: "Syne", sans-serif;
    font-weight: 800;
    font-size: 2rem;
    letter-spacing: -0.04em;
    line-height: 1.05;
    color: var(--ink);
    margin: 0;
  }
  .brand span { color: var(--teal); }
  .tagline {
    margin: 0.45rem 0 0 0;
    color: var(--muted);
    font-size: 0.95rem;
    font-weight: 500;
    max-width: 38rem;
  }
  .status-wrap { text-align: right; min-width: 11rem; }
  .status-pill {
    display: inline-flex;
    align-items: center;
    gap: 0.45rem;
    background: var(--teal-soft);
    color: var(--teal);
    border: 1px solid #99F6E4;
    padding: 0.35rem 0.75rem;
    font-size: 0.78rem;
    font-weight: 700;
    letter-spacing: 0.04em;
    text-transform: uppercase;
  }
  .status-dot {
    width: 0.5rem;
    height: 0.5rem;
    border-radius: 50%;
    background: var(--teal);
    box-shadow: 0 0 0 3px rgba(15, 118, 110, 0.18);
  }
  .status-meta {
    margin-top: 0.4rem;
    color: var(--muted);
    font-size: 0.78rem;
  }

  .pipe {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.35rem;
    margin: 0 0 1.35rem 0;
    color: var(--muted);
    font-size: 0.8rem;
    font-weight: 600;
  }
  .pipe-step {
    background: var(--panel);
    border: 1px solid var(--line);
    padding: 0.4rem 0.65rem;
    white-space: nowrap;
  }
  .pipe-step.active {
    border-color: var(--teal);
    color: var(--teal);
  }
  .pipe-arrow { color: #94A3B8; padding: 0 0.15rem; }

  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 0.85rem;
    margin-bottom: 1.35rem;
  }
  .kpi {
    background: var(--panel);
    border: 1px solid var(--line);
    border-top: 3px solid var(--teal);
    padding: 1rem 1.05rem 0.95rem;
  }
  .kpi-label {
    font-size: 0.72rem;
    font-weight: 700;
    letter-spacing: 0.08em;
    text-transform: uppercase;
    color: var(--muted);
    margin-bottom: 0.45rem;
  }
  .kpi-value {
    font-family: "Syne", sans-serif;
    font-size: 1.75rem;
    font-weight: 700;
    letter-spacing: -0.03em;
    color: var(--ink);
    line-height: 1.1;
  }
  .kpi-hint {
    margin-top: 0.35rem;
    font-size: 0.75rem;
    color: var(--muted);
  }

  .section-head {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    margin: 0.35rem 0 0.65rem 0;
  }
  .section-title {
    font-family: "Syne", sans-serif;
    font-size: 1.15rem;
    font-weight: 700;
    letter-spacing: -0.02em;
    color: var(--ink);
    margin: 0;
  }
  .section-sub {
    color: var(--muted);
    font-size: 0.8rem;
    font-weight: 500;
  }

  .panel {
    background: var(--panel);
    border: 1px solid var(--line);
    padding: 0.85rem 0.85rem 0.35rem;
    margin-bottom: 0.85rem;
  }

  .footer-bar {
    margin-top: 1rem;
    padding-top: 0.9rem;
    border-top: 1px solid var(--line);
    color: var(--muted);
    font-size: 0.78rem;
    display: flex;
    justify-content: space-between;
    gap: 1rem;
    flex-wrap: wrap;
  }

  div[data-testid="stDataFrame"] {
    border: 1px solid var(--line);
    background: white;
  }

  @media (max-width: 900px) {
    .kpi-grid { grid-template-columns: repeat(2, 1fr); }
    .hero { flex-direction: column; align-items: flex-start; }
    .status-wrap { text-align: left; }
  }
</style>
"""


def run_sql(query: str) -> pd.DataFrame:
    response = requests.post(
        DRUID_SQL_URL,
        json={"query": query},
        headers={"Content-Type": "application/json"},
        timeout=30,
    )
    response.raise_for_status()
    rows = response.json()
    return pd.DataFrame(rows) if rows else pd.DataFrame()


def style_fig(fig: go.Figure, height: int = 320) -> go.Figure:
    fig.update_layout(**PLOTLY_LAYOUT, height=height)
    fig.update_xaxes(
        showgrid=False,
        linecolor=COLOURS["line"],
        tickfont=dict(color=COLOURS["muted"]),
        title=None,
    )
    fig.update_yaxes(
        showgrid=True,
        gridcolor="#EEF2F7",
        linecolor=COLOURS["line"],
        tickfont=dict(color=COLOURS["muted"]),
        title=None,
        zeroline=False,
    )
    return fig


def kpi_html(label: str, value: str, hint: str) -> str:
    return (
        f'<div class="kpi">'
        f'<div class="kpi-label">{label}</div>'
        f'<div class="kpi-value">{value}</div>'
        f'<div class="kpi-hint">{hint}</div>'
        f"</div>"
    )


def render_header(healthy: bool, refreshed_at: str) -> None:
    status_label = "Pipeline live" if healthy else "Pipeline issue"
    st.html(
        f"""
        <div class="hero">
          <div>
            <p class="brand">Northline <span>Commerce</span></p>
            <p class="tagline">
              Real-time UK e-commerce analytics — events stream through Kafka into Druid
              and land here within seconds.
            </p>
          </div>
          <div class="status-wrap">
            <div class="status-pill"><span class="status-dot"></span>{status_label}</div>
            <div class="status-meta">Refreshed {refreshed_at} · every {REFRESH_SECONDS}s</div>
          </div>
        </div>
        <div class="pipe">
          <div class="pipe-step">Producer</div><div class="pipe-arrow">→</div>
          <div class="pipe-step">Kafka</div><div class="pipe-arrow">→</div>
          <div class="pipe-step">Druid</div><div class="pipe-arrow">→</div>
          <div class="pipe-step active">Dashboard</div>
        </div>
        """
    )


def section(title: str, subtitle: str) -> None:
    st.html(
        f"""
        <div class="section-head">
          <h2 class="section-title">{title}</h2>
          <div class="section-sub">{subtitle}</div>
        </div>
        """
    )


st.set_page_config(
    page_title="Northline Commerce · Realtime Analytics",
    page_icon="N",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# st.html keeps <style> intact; st.markdown often prints CSS as visible text
st.html(CSS)


@st.fragment(run_every=timedelta(seconds=REFRESH_SECONDS))
def live_dashboard() -> None:
    now = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")

    try:
        kpi = run_sql(
            """
            SELECT
              COUNT(*) AS events,
              COUNT(DISTINCT user_id) AS users,
              SUM(total_sales) AS revenue,
              SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
            FROM ecommerce_data
            """
        )
        by_device = run_sql(
            """
            SELECT
              device,
              SUM(total_sales) AS total_sales,
              AVG(total_sales) AS avg_sales,
              COUNT(*) AS events
            FROM ecommerce_data
            GROUP BY device
            ORDER BY total_sales DESC
            """
        )
        by_city = run_sql(
            """
            SELECT
              city,
              APPROX_COUNT_DISTINCT(user_id) AS unique_users,
              COUNT(*) AS event_count,
              SUM(total_sales) AS revenue
            FROM ecommerce_data
            GROUP BY city
            ORDER BY event_count DESC
            LIMIT 8
            """
        )
        by_event = run_sql(
            """
            SELECT event_type, COUNT(*) AS event_count
            FROM ecommerce_data
            GROUP BY event_type
            ORDER BY event_count DESC
            """
        )
        timeline = run_sql(
            """
            SELECT
              FLOOR(__time TO MINUTE) AS data_minute,
              COUNT(*) AS event_count,
              SUM(total_sales) AS total_sales
            FROM ecommerce_data
            WHERE __time >= CURRENT_TIMESTAMP - INTERVAL '1' DAY
            GROUP BY FLOOR(__time TO MINUTE)
            ORDER BY data_minute
            """
        )
        recent = run_sql(
            """
            SELECT __time, event_type, city, device, price, quantity, total_sales
            FROM ecommerce_data
            ORDER BY __time DESC
            LIMIT 12
            """
        )
    except requests.RequestException as exc:
        render_header(False, now)
        st.error(
            "Could not reach Druid at http://localhost:8888. "
            "Confirm Docker is running and `docker compose ps` shows healthy services. "
            f"Details: {exc}"
        )
        return

    render_header(True, now)

    if kpi.empty or int(kpi.loc[0, "events"] or 0) == 0:
        st.warning(
            "No rows in `ecommerce_data` yet. "
            "Confirm the Kafka supervisor is RUNNING in Druid, then run `python main.py`."
        )
        return

    events = int(kpi.loc[0, "events"])
    users = int(kpi.loc[0, "users"] or 0)
    revenue = float(kpi.loc[0, "revenue"] or 0)
    purchases = int(kpi.loc[0, "purchases"] or 0)
    purchase_rate = (purchases / events * 100) if events else 0

    st.html(
        f"""
        <div class="kpi-grid">
          {kpi_html("Events ingested", f"{events:,}", "All event types from Kafka")}
          {kpi_html("Unique users", f"{users:,}", "Distinct user_id values")}
          {kpi_html("Gross sales", f"£{revenue:,.0f}", "Sum of price × quantity")}
          {kpi_html("Purchase rate", f"{purchase_rate:.1f}%", f"{purchases:,} purchase events")}
        </div>
        """
    )

    left, right = st.columns(2, gap="medium")

    with left:
        section("Sales by device", "Revenue contribution")
        if not by_device.empty:
            fig = px.bar(
                by_device,
                x="device",
                y="total_sales",
                text="total_sales",
                color="device",
                color_discrete_sequence=COLOURS["chart"],
            )
            fig.update_traces(
                texttemplate="£%{text:,.0f}",
                textposition="outside",
                cliponaxis=False,
                marker_line_width=0,
            )
            fig.update_layout(showlegend=False)
            st.plotly_chart(style_fig(fig, 300), use_container_width=True)

    with right:
        section("Event mix", "Click · view · purchase")
        if not by_event.empty:
            fig = go.Figure(
                data=[
                    go.Pie(
                        labels=by_event["event_type"],
                        values=by_event["event_count"],
                        hole=0.62,
                        marker=dict(colors=COLOURS["chart"][: len(by_event)]),
                        textinfo="label+percent",
                        insidetextorientation="horizontal",
                    )
                ]
            )
            fig.update_layout(**PLOTLY_LAYOUT, height=300, showlegend=False)
            st.plotly_chart(fig, use_container_width=True)

    section("Top UK cities", "Activity and revenue")
    if not by_city.empty:
        fig = px.bar(
            by_city.sort_values("event_count"),
            x="event_count",
            y="city",
            orientation="h",
            color="revenue",
            color_continuous_scale=["#CCFBF1", "#0F766E"],
            labels={"event_count": "Events", "city": "", "revenue": "Revenue"},
        )
        fig.update_traces(marker_line_width=0)
        fig.update_layout(coloraxis_showscale=False)
        st.plotly_chart(style_fig(fig, 340), use_container_width=True)

    section("Throughput", "Events and sales per minute · last 24 hours")
    if not timeline.empty:
        tl = timeline.copy()
        tl["data_minute"] = pd.to_datetime(tl["data_minute"])
        fig = go.Figure()
        fig.add_trace(
            go.Scatter(
                x=tl["data_minute"],
                y=tl["event_count"],
                name="Events",
                mode="lines",
                line=dict(color=COLOURS["teal"], width=2.5),
                fill="tozeroy",
                fillcolor="rgba(15, 118, 110, 0.12)",
            )
        )
        fig.add_trace(
            go.Scatter(
                x=tl["data_minute"],
                y=tl["total_sales"],
                name="Sales (£)",
                mode="lines",
                line=dict(color=COLOURS["steel"], width=2, dash="dot"),
                yaxis="y2",
            )
        )
        fig.update_layout(
            **PLOTLY_LAYOUT,
            height=340,
            legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
            yaxis=dict(title="Events", showgrid=True, gridcolor="#EEF2F7", zeroline=False),
            yaxis2=dict(
                title="Sales",
                overlaying="y",
                side="right",
                showgrid=False,
                zeroline=False,
            ),
            xaxis=dict(showgrid=False),
        )
        st.plotly_chart(fig, use_container_width=True)

    section("Latest events", "Most recent rows from Druid")
    if not recent.empty:
        view = recent.copy()
        view["__time"] = pd.to_datetime(view["__time"]).dt.strftime("%Y-%m-%d %H:%M:%S")
        view["price"] = view["price"].map(lambda x: f"£{float(x):,.2f}")
        view["total_sales"] = view["total_sales"].map(lambda x: f"£{float(x):,.2f}")
        view = view.rename(
            columns={
                "__time": "Time (UTC)",
                "event_type": "Event",
                "city": "City",
                "device": "Device",
                "price": "Price",
                "quantity": "Qty",
                "total_sales": "Sales",
            }
        )
        st.dataframe(view, use_container_width=True, hide_index=True, height=320)

    st.html(
        f"""
        <div class="footer-bar">
          <div>Source: Apache Druid SQL · <code>{DRUID_SQL_URL}</code></div>
          <div>Stack: Python producer → Kafka (KRaft) → Druid → Streamlit</div>
        </div>
        """
    )


live_dashboard()
