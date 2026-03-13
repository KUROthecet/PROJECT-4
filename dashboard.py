"""
dashboard.py — User Behavior Analytics Dashboard
Dark industrial-precision theme | Kafka → Spark → PostgreSQL
"""

import time
from datetime import date

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st

def html_table(df, max_rows=20):
    """Render a DataFrame as a styled HTML table that respects dark theme."""
    rows_html = ""
    for _, row in df.head(max_rows).iterrows():
        cells = "".join(
            f"<td style='padding:8px 14px; border-bottom:1px solid #1e2d45; "
            f"font-family:DM Mono,monospace; font-size:0.82rem; color:#e2e8f0; "
            f"white-space:nowrap;'>{val}</td>"
            for val in row
        )
        rows_html += f"<tr style='transition:background 0.15s;'>{cells}</tr>"

    headers = "".join(
        f"<th style='padding:8px 14px; border-bottom:2px solid #1e2d45; text-align:left; "
        f"font-family:DM Mono,monospace; font-size:0.72rem; font-weight:600; "
        f"text-transform:uppercase; letter-spacing:0.1em; color:#64748b; "
        f"white-space:nowrap;'>{col}</th>"
        for col in df.columns
    )
    table = (
        f"<div style='overflow-x:auto; border:1px solid #1e2d45; border-radius:10px; "
        f"background:#0c1420; margin-top:8px;'>"
        f"<table style='width:100%; border-collapse:collapse;'>"
        f"<thead><tr style='background:#0a1628;'>{headers}</tr></thead>"
        f"<tbody>{rows_html}</tbody>"
        f"</table></div>"
    )
    st.markdown(table, unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# PAGE CONFIG
# ══════════════════════════════════════════════════════════════════════════════
st.set_page_config(
    page_title="Behavior Analytics",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ══════════════════════════════════════════════════════════════════════════════
# GLOBAL CSS — Industrial Precision Theme
# ══════════════════════════════════════════════════════════════════════════════
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Syne:wght@400;600;700;800&family=DM+Mono:wght@400;500&family=DM+Sans:wght@300;400;500&display=swap');

/* ── Root variables ── */
:root {
    --bg-base:     #070c12;
    --bg-card:     #0c1420;
    --bg-card2:    #101928;
    --border:      #1b2840;
    --border-hi:   #243552;
    --teal:        #00d4aa;
    --teal-dim:    rgba(0,212,170,0.08);
    --teal-glow:   rgba(0,212,170,0.25);
    --blue:        #3b82f6;
    --amber:       #f59e0b;
    --rose:        #f43f5e;
    --violet:      #8b5cf6;
    --text-hi:     #f0f6ff;
    --text-mid:    #94a3b8;
    --text-lo:     #3d5166;
    --mono:        'DM Mono', monospace;
    --sans:        'DM Sans', sans-serif;
    --display:     'Syne', sans-serif;
}

/* ── Base reset ── */
html, body, .stApp {
    background: var(--bg-base) !important;
    font-family: var(--sans) !important;
    color: var(--text-hi) !important;
}

/* ── Hide Streamlit chrome ── */
#MainMenu, footer, header { visibility: hidden; }
.block-container { padding: 1.5rem 2rem 3rem !important; max-width: 1440px !important; }

/* ── Sidebar ── */
[data-testid="stSidebar"] {
    background: #080d14 !important;
    border-right: 1px solid var(--border) !important;
}
[data-testid="stSidebar"] * { font-family: var(--sans) !important; }
[data-testid="stSidebar"] label { color: var(--text-mid) !important; font-size: 0.78rem !important; text-transform: uppercase; letter-spacing: 0.08em; }
[data-testid="stSidebar"] input, [data-testid="stSidebar"] select {
    background: var(--bg-card) !important;
    border: 1px solid var(--border-hi) !important;
    border-radius: 6px !important;
    color: var(--text-hi) !important;
    font-family: var(--mono) !important;
    font-size: 0.82rem !important;
}
[data-testid="stSidebar"] input:focus { border-color: var(--teal) !important; box-shadow: 0 0 0 2px var(--teal-glow) !important; }

/* ── Metric cards ── */
[data-testid="metric-container"] {
    background: var(--bg-card) !important;
    border: 1px solid var(--border) !important;
    border-radius: 10px !important;
    padding: 20px 24px !important;
    position: relative;
    overflow: hidden;
}
[data-testid="metric-container"]::before {
    content: '';
    position: absolute;
    top: 0; left: 0; right: 0;
    height: 2px;
    background: linear-gradient(90deg, var(--teal), var(--blue));
}
[data-testid="stMetricLabel"] { color: var(--text-mid) !important; font-size: 0.72rem !important; text-transform: uppercase; letter-spacing: 0.1em; }
[data-testid="stMetricValue"] { color: var(--text-hi) !important; font-family: var(--mono) !important; font-size: 1.9rem !important; font-weight: 500; }
[data-testid="stMetricDelta"] { font-family: var(--mono) !important; font-size: 0.8rem !important; }

/* ── Tabs ── */
[data-testid="stTabs"] [data-testid="stTab"] {
    background: transparent !important;
    border: none !important;
    color: var(--text-mid) !important;
    font-size: 0.8rem !important;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    padding: 8px 16px !important;
    border-bottom: 2px solid transparent !important;
}
[data-testid="stTabs"] [data-testid="stTab"][aria-selected="true"] {
    color: var(--teal) !important;
    border-bottom: 2px solid var(--teal) !important;
}

/* ── Dataframe ── */
[data-testid="stDataFrame"] { border: 1px solid var(--border) !important; border-radius: 8px !important; overflow: hidden; }
.dvn-scroller { background: var(--bg-card) !important; }

/* ── Buttons ── */
[data-testid="baseButton-secondary"] {
    background: var(--bg-card) !important;
    border: 1px solid var(--border-hi) !important;
    color: var(--text-hi) !important;
    border-radius: 8px !important;
    font-size: 0.8rem !important;
    font-family: var(--sans) !important;
    transition: all 0.2s;
}
[data-testid="baseButton-secondary"]:hover {
    border-color: var(--teal) !important;
    color: var(--teal) !important;
    box-shadow: 0 0 12px var(--teal-glow) !important;
}

/* ── Toggle ── */
[data-testid="stToggle"] label { color: var(--text-mid) !important; font-size: 0.78rem !important; }

/* ── Expander ── */
[data-testid="stExpander"] {
    background: var(--bg-card) !important;
    border: 1px solid var(--border) !important;
    border-radius: 8px !important;
}
[data-testid="stExpander"] summary { color: var(--text-mid) !important; font-size: 0.78rem !important; }

/* ── Section card wrapper ── */
.section-card {
    background: var(--bg-card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 20px 24px 16px;
    margin-bottom: 8px;
}

/* ── Section title ── */
.sec-title {
    font-family: var(--display);
    font-size: 0.72rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.18em;
    color: var(--teal);
    margin-bottom: 6px;
}
.sec-subtitle {
    font-family: var(--display);
    font-size: 1.35rem;
    font-weight: 800;
    color: #f0f6ff;
    margin-bottom: 14px;
    letter-spacing: -0.01em;
}

/* ── Rule ── */
.rule {
    height: 1px;
    background: linear-gradient(90deg, var(--border-hi), transparent);
    border: none;
    margin: 28px 0;
}

/* ── Badge pill ── */
.badge {
    display: inline-block;
    padding: 2px 10px;
    border-radius: 20px;
    font-family: var(--mono);
    font-size: 0.72rem;
    font-weight: 500;
    background: var(--teal-dim);
    border: 1px solid rgba(0,212,170,0.3);
    color: var(--teal);
}

/* ── Rank metric (report 3) ── */
.rank-item {
    background: var(--bg-card2);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px 20px;
    margin-bottom: 10px;
    display: flex;
    align-items: center;
    gap: 16px;
    transition: border-color 0.2s, background 0.2s;
}
.rank-item:hover { border-color: rgba(0,212,170,0.3); background: #101e30; }
.rank-num {
    font-family: var(--mono);
    font-size: 1.1rem;
    font-weight: 600;
    color: #475569;
    min-width: 36px;
}
.rank-num.top { color: var(--teal); text-shadow: 0 0 12px rgba(0,212,170,0.5); }
.rank-url {
    flex: 1;
    font-family: var(--mono);
    font-size: 0.82rem;
    color: #94a3b8;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
}
.rank-count {
    font-family: var(--mono);
    font-size: 1.25rem;
    font-weight: 600;
    color: #e2e8f0;
}
.rank-bar-bg { height: 4px; background: #1e2d45; border-radius: 3px; margin-top: 7px; }
.rank-bar-fill { height: 4px; background: linear-gradient(90deg, #00d4aa, #3b82f6); border-radius: 3px; box-shadow: 0 0 6px rgba(0,212,170,0.3); }
</style>
""", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# DB HELPERS
# ══════════════════════════════════════════════════════════════════════════════
_DB_CONF: dict = {
    "host": "127.0.0.1", "port": 5432,
    "dbname": "product_analytics",
    "user": "postgres", "password": "UnigapPostgres@123",
}


def get_connection():
    c = _DB_CONF
    return psycopg2.connect(
        host=c["host"], port=int(c["port"]),
        dbname=c["dbname"], user=c["user"], password=c["password"],
    )


def query(sql: str, params=None) -> pd.DataFrame:
    try:
        conn = get_connection()
        df = pd.read_sql(sql, conn, params=params)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Database error: {e}")
        return pd.DataFrame()


# ══════════════════════════════════════════════════════════════════════════════
# PLOTLY BASE THEME
# ══════════════════════════════════════════════════════════════════════════════
BASE = dict(
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(color="#cbd5e1", family="DM Mono, monospace", size=12),
    margin=dict(l=8, r=8, t=32, b=8),
)

# Default axis styles — use as base, override per-chart in update_layout
def _ax(title=None, showgrid=True, tickfont_size=12):
    return dict(
        title=dict(text=title, font=dict(family="DM Mono", size=11, color="#64748b")) if title else None,
        showgrid=showgrid,
        gridcolor="#1e2d45",
        gridwidth=1,
        zeroline=False,
        linecolor="#1e2d45",
        tickfont=dict(family="DM Mono", size=tickfont_size, color="#cbd5e1"),
    )

PALETTE = ["#00d4aa", "#3b82f6", "#8b5cf6", "#f59e0b", "#f43f5e",
           "#06b6d4", "#10b981", "#ec4899", "#a855f7", "#6366f1"]


# ══════════════════════════════════════════════════════════════════════════════
# SIDEBAR
# ══════════════════════════════════════════════════════════════════════════════
with st.sidebar:
    st.markdown("""
    <div style='padding: 20px 0 8px; border-bottom: 1px solid #1b2840;'>
        <div style='font-family: Syne, sans-serif; font-size: 0.65rem; font-weight: 700;
                    letter-spacing: 0.2em; text-transform: uppercase; color: #00d4aa; margin-bottom: 4px;'>
            ⚡ Pipeline Monitor
        </div>
        <div style='font-family: Syne, sans-serif; font-size: 1.05rem; font-weight: 700; color: #f0f6ff;'>
            User Behavior<br>Analytics
        </div>
    </div>
    """, unsafe_allow_html=True)

    st.markdown("<br>", unsafe_allow_html=True)
    
    # 1. DATABASE CONFIG FIRST
    st.markdown(
        "<div style='font-size:0.65rem; text-transform:uppercase; letter-spacing:0.15em; "
        "color:#3d5166; font-family:DM Mono; margin-bottom:8px;'>🔌 Database Connection</div>",
        unsafe_allow_html=True
    )
    with st.expander("Connection Settings", expanded=False):
        db_host = st.text_input("Host", value=_DB_CONF["host"])
        db_port = st.number_input("Port", value=_DB_CONF["port"], step=1)
        db_name = st.text_input("Database", value=_DB_CONF["dbname"])
        db_user = st.text_input("User", value=_DB_CONF["user"])
        db_pass = st.text_input("Password", value=_DB_CONF["password"], type="password")
        
        # Update config immediately
        _DB_CONF.update({
            "host": db_host, "port": int(db_port),
            "dbname": db_name, "user": db_user, "password": db_pass,
        })

    st.markdown("<div style='height:16px'></div>", unsafe_allow_html=True)

    # 2. REPORT DATE
    st.markdown(
        "<div style='font-size:0.65rem; text-transform:uppercase; letter-spacing:0.15em; "
        "color:#3d5166; font-family:DM Mono; margin-bottom:8px;'>📅 Report Date</div>",
        unsafe_allow_html=True
    )
    report_date = st.date_input("", value=date.today(), label_visibility="collapsed")

    st.markdown("<div style='height:16px'></div>", unsafe_allow_html=True)

    # 3. DYNAMIC MAPPINGS
    @st.cache_data(ttl=600)
    def load_mappings(config_rev):
        try:
            countries = query("SELECT country_code, country_name FROM dim_countries ORDER BY country_name")
            products = query("SELECT product_id, product_name FROM dim_products ORDER BY product_name")
            return countries, products
        except Exception:
            return pd.DataFrame(), pd.DataFrame()

    conf_rev = hash(tuple(_DB_CONF.items()))
    df_countries, df_products = load_mappings(conf_rev)

    # Create country options
    country_options = {}
    if not df_countries.empty:
        for _, r in df_countries.iterrows():
            name = r['country_name'] or r['country_code']
            country_options[f"{name} ({r['country_code']})"] = r['country_code']
    if not country_options:
        country_options = {"Chile (cl)": "cl", "Germany (de)": "de", "France (fr)": "fr"}

    # Create product options
    product_options = {}
    if not df_products.empty:
        for _, r in df_products.iterrows():
            name = (r['product_name'] or r['product_id'])[:50]
            product_options[f"{name} (#{r['product_id']})"] = r['product_id']
    if not product_options:
        product_options = {"Engagement Ring #96672": "96672"}

    st.markdown(
        "<div style='font-size:0.65rem; text-transform:uppercase; letter-spacing:0.15em; "
        "color:#3d5166; font-family:DM Mono; margin-bottom:8px;'>🔍 Filters</div>",
        unsafe_allow_html=True
    )
    sel_country_label = st.selectbox("Country (Report 4)", options=list(country_options.keys()), index=0)
    country_input = country_options[sel_country_label]

    sel_product_label = st.selectbox("Product ID (Report 5)", options=list(product_options.keys()), index=0)
    product_input = product_options[sel_product_label]

    st.markdown("<div style='height:12px'></div>", unsafe_allow_html=True)
    auto_refresh = st.toggle("Auto Refresh (30s)", value=False)
    if st.button("↺  Refresh Now", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.markdown("""
    <div style='margin-top:24px; padding-top:16px; border-top:1px solid #1b2840;
                font-size:0.68rem; color:#3d5166; font-family:DM Mono; line-height:1.8;'>
        <span style='color:#00d4aa'>●</span> Live stream connected<br>
        Version 2.0 · Built with Streamlit
    </div>
    """, unsafe_allow_html=True)

if auto_refresh:
    time.sleep(30)
    st.cache_data.clear()
    st.rerun()


# ══════════════════════════════════════════════════════════════════════════════
# HEADER
# ══════════════════════════════════════════════════════════════════════════════
st.markdown(f"""
<div style='display:flex; align-items:flex-end; justify-content:space-between;
            padding-bottom: 20px; border-bottom: 1px solid #1b2840; margin-bottom: 24px;'>
    <div>
        <div style='font-family: Syne, sans-serif; font-size: 0.65rem; font-weight: 700;
                    text-transform: uppercase; letter-spacing: 0.2em; color: #00d4aa; margin-bottom: 6px;'>
            ⚡ Real-time Analytics Platform
        </div>
        <div style='font-family: Syne, sans-serif; font-size: 2rem; font-weight: 800;
                    color: #f0f6ff; letter-spacing: -0.02em; line-height: 1.1;'>
            User Behavior<br>
            <span style='background: linear-gradient(90deg, #00d4aa, #3b82f6);
                         -webkit-background-clip: text; -webkit-text-fill-color: transparent;'>
                Analytics
            </span>
        </div>
    </div>
    <div style='text-align:right; font-family: DM Mono; font-size: 0.75rem; color: #3d5166;'>
        <div style='color: #f0f6ff; font-size: 0.95rem; margin-bottom: 2px;'>{report_date.strftime('%d %b %Y')}</div>
        <div>REPORT DATE</div>
        <div style='margin-top:8px; display:inline-flex; align-items:center; gap:6px;
                    background:#0c1420; border:1px solid #1b2840; border-radius:20px; padding:4px 12px;'>
            <span style='width:7px;height:7px;border-radius:50%;background:#00d4aa;
                         box-shadow:0 0 8px #00d4aa; display:inline-block;'></span>
            <span style='color:#00d4aa; font-size:0.68rem;'>STREAM ACTIVE</span>
        </div>
    </div>
</div>
""", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# KPI CARDS
# ══════════════════════════════════════════════════════════════════════════════
@st.cache_data(ttl=30)
def load_kpis(d):
    tv = query("SELECT COALESCE(SUM(view_count),0) AS n FROM top_products_daily WHERE report_date=%s", (d,))
    tp = query("SELECT COUNT(DISTINCT product_id) AS n FROM top_products_daily WHERE report_date=%s", (d,))
    tc = query("SELECT COUNT(DISTINCT country) AS n FROM top_countries_daily WHERE report_date=%s", (d,))
    tr = query("SELECT COUNT(DISTINCT referrer_url) AS n FROM top_referrers_daily WHERE report_date=%s", (d,))
    return (
        int(tv["n"].iloc[0]) if not tv.empty else 0,
        int(tp["n"].iloc[0]) if not tp.empty else 0,
        int(tc["n"].iloc[0]) if not tc.empty else 0,
        int(tr["n"].iloc[0]) if not tr.empty else 0,
    )


v1, v2, v3, v4 = load_kpis(str(report_date))
k1, k2, k3, k4 = st.columns(4)
k1.metric("Total Views Today",   f"{v1:,}")
k2.metric("Unique Products",     f"{v2:,}")
k3.metric("Countries Reached",   f"{v3:,}")
k4.metric("Referrer Sources",    f"{v4:,}")

st.markdown("<div class='rule'></div>", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# REPORT 1 & 2
# ══════════════════════════════════════════════════════════════════════════════
c_left, c_right = st.columns(2, gap="large")


# ── Report 1: Top 10 Products ────────────────────────────────────────────────
with c_left:
    st.markdown("""
    <div class='sec-title'>Report 01</div>
    <div class='sec-subtitle'>Top 10 Products by Views</div>
    """, unsafe_allow_html=True)

    @st.cache_data(ttl=30)
    def load_r1(d):
        return query("""
            SELECT COALESCE(p.product_name, t.product_id) AS product_name, t.view_count, t.product_id
            FROM top_products_daily t
            LEFT JOIN dim_products p ON t.product_id = p.product_id
            WHERE t.report_date = %s
            ORDER BY t.view_count DESC LIMIT 10
        """, (d,))

    df1 = load_r1(str(report_date))
    if df1.empty:
        st.info("No data available for this date.")
    else:
        df1 = df1.sort_values("view_count", ascending=True)
        max_v = df1["view_count"].max()

        fig1 = go.Figure()
        colors = [
            f"rgba(0,212,170,{0.4 + 0.6 * (i / (len(df1) - 1)) if len(df1) > 1 else 1})"
            for i in range(len(df1))
        ]
        fig1.add_trace(go.Bar(
            x=df1["view_count"],
            y=df1["product_name"].astype(str),
            orientation="h",
            marker=dict(color=colors, line=dict(width=0)),
            text=df1["view_count"],
            textposition="outside",
            textfont=dict(family="DM Mono", size=11, color="#e2e8f0"),
            hovertemplate="<b>%{y}</b> (ID: %{customdata})<br>Views: %{x:,}<extra></extra>",
            customdata=df1["product_id"]
        ))
        fig1.update_layout(
            **BASE,
            height=380,
            xaxis={**_ax(), "range": [0, max_v * 1.35]},
            yaxis={**_ax(showgrid=False), "type": "category"},
        )
        st.plotly_chart(fig1, use_container_width=True, config={"displayModeBar": False})

        # Compact table
        display1 = df1.sort_values("view_count", ascending=False).reset_index(drop=True)
        display1.index = display1.index + 1
        html_table(display1[["product_name", "view_count"]].rename(columns={"product_name": "Product", "view_count": "Views"}))


# ── Report 2: Top 10 Countries ───────────────────────────────────────────────
with c_right:
    st.markdown("""
    <div class='sec-title'>Report 02</div>
    <div class='sec-subtitle'>Top 10 Countries by Views</div>
    """, unsafe_allow_html=True)

    @st.cache_data(ttl=30)
    def load_r2(d):
        return query("""
            SELECT COALESCE(c.country_name, t.country) AS country_name, t.view_count
            FROM top_countries_daily t
            LEFT JOIN dim_countries c ON t.country = c.country_code
            WHERE t.report_date = %s
            ORDER BY t.view_count DESC LIMIT 10
        """, (d,))

    df2 = load_r2(str(report_date))
    if df2.empty:
        st.info("No data available for this date.")
    else:
        # Copy & enforce order (largest -> smallest)
        df2 = df2.copy().sort_values("view_count", ascending=False).reset_index(drop=True)

        labels = df2["country_name"]
        values = df2["view_count"].astype(int)
        colors = PALETTE[: len(df2)]  # reuse palette
        # "Pop" the largest slice a bit for emphasis
        pull = [0.08 if i == 0 else 0.0 for i in range(len(df2))]

        fig2 = go.Figure(go.Pie(
            labels=labels,
            values=values,
            hole=0.55,
            sort=False,               # respect our ordering
            direction="clockwise",
            marker=dict(colors=colors, line=dict(color="#070c12", width=2)),
            textinfo="percent",       # percent on chart; full label shown in legend
            textposition="outside",
            insidetextorientation="radial",
            pull=pull,
            hovertemplate="<b>%{label}</b><br>Views: %{value:,}<br>Share: %{percent}<extra></extra>",
        ))

        # Style text and show legend
        fig2.update_traces(
            textfont=dict(family="DM Mono", size=12, color="#e2e8f0"),
            showlegend=True
        )

        # Center annotation for total
        total_views = values.sum()
        fig2.add_annotation(
            text=f"<span style='font-size:26px; font-weight:700'>{total_views:,}</span><br>"
                 f"<span style='font-size:11px; letter-spacing:0.14em;'>TOTAL</span>",
            x=0.5, y=0.5, showarrow=False, font=dict(family="DM Mono", color="#f0f6ff"),
            align="center"
        )

        # Layout: keep margins to allow legend on the right
        fig2.update_layout(
            **BASE,
            height=420,
            legend=dict(
                orientation="v",
                x=0.95, y=0.5, xanchor="left",
                font=dict(family="DM Mono", size=11, color="#cbd5e1"),
                bgcolor="rgba(0,0,0,0)",
            ),
        )

        st.plotly_chart(fig2, use_container_width=True, config={"displayModeBar": False})

        # Compact table under the chart
        display2 = df2.reset_index(drop=True)
        display2.index = display2.index + 1
        html_table(display2.rename(columns={"country": "Country", "view_count": "Views"}))

st.markdown("<div class='rule'></div>", unsafe_allow_html=True)

# ══════════════════════════════════════════════════════════════════════════════
# REPORT 3: Top 5 Referrers
# ══════════════════════════════════════════════════════════════════════════════
st.markdown("""
<div class='sec-title'>Report 03</div>
<div class='sec-subtitle'>Top 5 Referrer URLs</div>
""", unsafe_allow_html=True)


@st.cache_data(ttl=30)
def load_r3(d):
    return query("""
        SELECT referrer_url, view_count
        FROM top_referrers_daily
        WHERE report_date = %s
        ORDER BY view_count DESC LIMIT 5
    """, (d,))


df3 = load_r3(str(report_date))
if df3.empty:
    st.info("No data available for this date.")
else:
    col_chart, col_list = st.columns([3, 2], gap="large")

    with col_chart:
        df3_sorted = df3.sort_values("view_count", ascending=True)
        labels = df3_sorted["referrer_url"].apply(
            lambda u: (u.replace("https://", "").replace("http://", "").rstrip("/") or "(direct)")[:45]
        )
        fig3 = go.Figure()
        fig3.add_trace(go.Bar(
            x=df3_sorted["view_count"],
            y=labels,
            orientation="h",
            marker=dict(
                color=PALETTE[:len(df3)],
                line=dict(width=0),
            ),
            text=df3_sorted["view_count"],
            textposition="outside",
            textfont=dict(family="DM Mono", size=13, color="#e2e8f0"),
            hovertemplate="<b>%{y}</b><br>Views: %{x:,}<extra></extra>",
        ))
        fig3.update_layout(
            **BASE,
            height=240,
            xaxis={**_ax(), "range": [0, df3["view_count"].max() * 1.35]},
            yaxis={**_ax(showgrid=False), "tickfont": dict(family="DM Mono", size=11, color="#cbd5e1")},
        )
        st.plotly_chart(fig3, use_container_width=True, config={"displayModeBar": False})

    with col_list:
        max_v3 = df3["view_count"].max()
        for i, row in enumerate(df3.itertuples()):
            url_label = (row.referrer_url.replace("https://", "").replace("http://", "").rstrip("/") or "(direct)")
            pct = int(row.view_count / max_v3 * 100)
            rank_cls = "top" if i == 0 else ""
            st.markdown(f"""
            <div class='rank-item'>
                <div class='rank-num {rank_cls}'>#{i+1:02d}</div>
                <div style='flex:1; min-width:0;'>
                    <div class='rank-url'>{url_label}</div>
                    <div class='rank-bar-bg'>
                        <div class='rank-bar-fill' style='width:{pct}%;'></div>
                    </div>
                </div>
                <div class='rank-count'>{row.view_count:,}</div>
            </div>
            """, unsafe_allow_html=True)

st.markdown("<div class='rule'></div>", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# REPORT 4 & 5
# ══════════════════════════════════════════════════════════════════════════════
c4, c5 = st.columns(2, gap="large")


# ── Report 4: Stores by Country ──────────────────────────────────────────────
with c4:
    st.markdown(f"""
    <div class='sec-title'>Report 04</div>
    <div class='sec-subtitle'>
        Store Views &nbsp;<span class='badge'>{country_input.upper()}</span>
    </div>
    """, unsafe_allow_html=True)

    @st.cache_data(ttl=30)
    def load_r4(d, country):
        return query("""
            SELECT store_id, view_count
            FROM store_views_by_country
            WHERE report_date = %s AND country = %s
            ORDER BY view_count DESC
        """, (d, country))

    df4 = load_r4(str(report_date), country_input)
    if df4.empty:
        st.warning(f"No data for country = '{country_input}'")
    else:
        fig4 = go.Figure()
        fig4.add_trace(go.Bar(
            x=df4["store_id"].astype(str),
            y=df4["view_count"],
            marker=dict(
                color=PALETTE[:len(df4)],
                line=dict(width=0),
            ),
            text=df4["view_count"],
            textposition="outside",
            textfont=dict(family="DM Mono", size=13, color="#e2e8f0"),
            hovertemplate="Store <b>%{x}</b><br>Views: %{y:,}<extra></extra>",
        ))
        fig4.update_layout(
            **BASE,
            height=340,
            xaxis={**_ax("Store ID", showgrid=False)},
            yaxis={**_ax("Views"), "range": [0, df4["view_count"].max() * 1.35]},
        )
        st.plotly_chart(fig4, use_container_width=True, config={"displayModeBar": False})
        html_table(df4.rename(columns={"store_id": "Store ID", "view_count": "Views"}).reset_index(drop=True))


# ── Report 5: Product Hourly Views ───────────────────────────────────────────
with c5:
    st.markdown(f"""
    <div class='sec-title'>Report 05</div>
    <div class='sec-subtitle'>
        Hourly Views &nbsp;<span class='badge'>#{product_input}</span>
    </div>
    """, unsafe_allow_html=True)

    @st.cache_data(ttl=30)
    def load_r5(d, pid):
        return query("""
            SELECT t.hour, t.view_count, COALESCE(p.product_name, t.product_id) AS product_name
            FROM product_views_by_hour t
            LEFT JOIN dim_products p ON t.product_id = p.product_id
            WHERE t.report_date = %s AND t.product_id = %s
            ORDER BY t.hour
        """, (d, pid))

    df5 = load_r5(str(report_date), product_input)
    if df5.empty:
        st.warning(f"No data for product_id = '{product_input}'")
    else:
        p_name = df5["product_name"].iloc[0]
        st.markdown(f"<div style='font-size:0.75rem; color:#64748b; margin-top:-10px; margin-bottom:10px;'>{p_name}</div>", unsafe_allow_html=True)
        
        all_hours = pd.DataFrame({"hour": range(24)})
        df5 = all_hours.merge(df5, on="hour", how="left").fillna(0)
        df5["view_count"] = df5["view_count"].astype(int)

        max_v5 = df5["view_count"].max() or 1
        fig5 = go.Figure()
        # Area fill
        fig5.add_trace(go.Scatter(
            x=df5["hour"], y=df5["view_count"],
            mode="none", fill="tozeroy",
            fillcolor="rgba(0,212,170,0.10)",
            hoverinfo="skip",
        ))
        # Line
        fig5.add_trace(go.Scatter(
            x=df5["hour"], y=df5["view_count"],
            mode="lines+markers+text",
            line=dict(color="#00d4aa", width=3, shape="spline"),
            marker=dict(
                size=[14 if v > 0 else 5 for v in df5["view_count"]],
                color=["#00d4aa" if v > 0 else "#1e2d45" for v in df5["view_count"]],
                line=dict(color="#070c12", width=2),
            ),
            text=[str(v) if v > 0 else "" for v in df5["view_count"]],
            textposition="top center",
            textfont=dict(family="DM Mono", size=14, color="#00d4aa"),
            hovertemplate="<b>%{x}:00</b><br>Views: %{y:,}<extra></extra>",
        ))
        fig5.update_layout(
            **BASE,
            showlegend=False,
            height=340,
            xaxis={**_ax("Hour of Day"),
                   "tickvals": list(range(0, 24, 3)),
                   "ticktext": [f"{h:02d}:00" for h in range(0, 24, 3)]},
            yaxis={**_ax("Views"), "range": [0, max_v5 * 1.5]},
        )
        st.plotly_chart(fig5, use_container_width=True, config={"displayModeBar": False})

        active = df5[df5["view_count"] > 0].reset_index(drop=True)
        html_table(active.rename(columns={"hour": "Hour", "view_count": "Views"}))

st.markdown("<div class='rule'></div>", unsafe_allow_html=True)


# ══════════════════════════════════════════════════════════════════════════════
# REPORT 6: Browser & OS Heatmap
# ══════════════════════════════════════════════════════════════════════════════
st.markdown("""
<div class='sec-title'>Report 06</div>
<div class='sec-subtitle'>Views by Browser & OS — Hourly Distribution</div>
""", unsafe_allow_html=True)


@st.cache_data(ttl=30)
def load_r6(d):
    return query("""
        SELECT browser, os, hour, view_count
        FROM browser_os_views_by_hour
        WHERE report_date = %s
        ORDER BY view_count DESC, hour
    """, (d,))


df6 = load_r6(str(report_date))
if df6.empty:
    st.info("No data available for this date.")
else:
    tab_bar, tab_hm_browser, tab_hm_os, tab_raw = st.tabs([
        "  Bar Chart  ", "  Browser Heatmap  ", "  OS Heatmap  ", "  Raw Data  "
    ])

    with tab_bar:
        df6_agg = df6.groupby(["browser", "os"])["view_count"].sum().reset_index()
        df6_agg = df6_agg.sort_values("view_count", ascending=True)
        df6_agg["label"] = df6_agg["browser"] + "  ·  " + df6_agg["os"]
        browsers = df6_agg["browser"].unique().tolist()
        color_map = {b: PALETTE[i % len(PALETTE)] for i, b in enumerate(browsers)}

        fig6a = go.Figure()
        for browser in browsers:
            mask = df6_agg["browser"] == browser
            sub = df6_agg[mask]
            fig6a.add_trace(go.Bar(
                x=sub["view_count"],
                y=sub["label"],
                orientation="h",
                name=browser,
                marker=dict(color=color_map[browser], line=dict(width=0)),
                text=sub["view_count"],
                textposition="outside",
                textfont=dict(family="DM Mono", size=13, color="#e2e8f0"),
                hovertemplate=f"<b>{browser}</b><br>%{{y}}<br>Views: %{{x:,}}<extra></extra>",
            ))
        fig6a.update_layout(
            **BASE,
            showlegend=True,
            legend=dict(
                orientation="h", x=0, y=1.08,
                font=dict(family="DM Mono", size=12, color="#cbd5e1"),
                bgcolor="rgba(0,0,0,0)",
            ),
            height=max(320, len(df6_agg) * 52),
            xaxis={**_ax(), "range": [0, df6_agg["view_count"].max() * 1.35]},
            yaxis={**_ax(showgrid=False), "tickfont": dict(family="DM Mono", size=11, color="#cbd5e1")},
        )
        st.plotly_chart(fig6a, use_container_width=True, config={"displayModeBar": False})

    with tab_hm_browser:
        pivot_b = df6.pivot_table(
            index="browser", columns="hour",
            values="view_count", aggfunc="sum", fill_value=0
        )
        # Reindex columns to all 24 hours
        all_hours_idx = list(range(24))
        pivot_b = pivot_b.reindex(columns=all_hours_idx, fill_value=0)

        fig6b = go.Figure(go.Heatmap(
            z=pivot_b.values,
            x=[f"{h:02d}:00" for h in pivot_b.columns],
            y=pivot_b.index.tolist(),
            colorscale=[[0, "#0c1420"], [0.5, "#006b55"], [1, "#00d4aa"]],
            showscale=True,
            colorbar=dict(
                thickness=10, len=0.8,
                tickfont=dict(family="DM Mono", size=9, color="#94a3b8"),
                outlinewidth=0,
            ),
            hovertemplate="<b>%{y}</b><br>Hour: %{x}<br>Views: %{z:,}<extra></extra>",
            text=pivot_b.values,
            texttemplate="%{text}",
            textfont=dict(family="DM Mono", size=11, color="#e2e8f0"),
        ))
        fig6b.update_layout(
            **BASE,
            height=max(240, len(pivot_b) * 70),
            xaxis={**_ax("Hour", showgrid=False), "tickfont": dict(family="DM Mono", size=10, color="#cbd5e1")},
            yaxis={**_ax("Browser", showgrid=False), "tickfont": dict(family="DM Mono", size=11, color="#cbd5e1")},
        )
        st.plotly_chart(fig6b, use_container_width=True, config={"displayModeBar": False})

    with tab_hm_os:
        pivot_o = df6.pivot_table(
            index="os", columns="hour",
            values="view_count", aggfunc="sum", fill_value=0
        )
        pivot_o = pivot_o.reindex(columns=all_hours_idx, fill_value=0)

        fig6c = go.Figure(go.Heatmap(
            z=pivot_o.values,
            x=[f"{h:02d}:00" for h in pivot_o.columns],
            y=pivot_o.index.tolist(),
            colorscale=[[0, "#0d1520"], [0.5, "#1d3a6b"], [1, "#3b82f6"]],
            showscale=True,
            colorbar=dict(
                thickness=10, len=0.8,
                tickfont=dict(family="DM Mono", size=9, color="#94a3b8"),
                outlinewidth=0,
            ),
            hovertemplate="<b>%{y}</b><br>Hour: %{x}<br>Views: %{z:,}<extra></extra>",
            text=pivot_o.values,
            texttemplate="%{text}",
            textfont=dict(family="DM Mono", size=11, color="#e2e8f0"),
        ))
        fig6c.update_layout(
            **BASE,
            height=max(240, len(pivot_o) * 70),
            xaxis={**_ax("Hour", showgrid=False), "tickfont": dict(family="DM Mono", size=10, color="#cbd5e1")},
            yaxis={**_ax("OS", showgrid=False), "tickfont": dict(family="DM Mono", size=11, color="#cbd5e1")},
        )
        st.plotly_chart(fig6c, use_container_width=True, config={"displayModeBar": False})

    with tab_raw:
        html_table(df6.rename(columns={
                "browser": "Browser", "os": "OS",
                "hour": "Hour", "view_count": "Views"
            }).reset_index(drop=True))


# ══════════════════════════════════════════════════════════════════════════════
# FOOTER
# ══════════════════════════════════════════════════════════════════════════════
st.markdown(f"""
<div style='margin-top:40px; padding-top:16px; border-top:1px solid #1b2840;
            display:flex; justify-content:space-between; align-items:center;'>
    <div style='font-family:DM Mono; font-size:0.7rem; color:#3d5166;'>
        User Behavior Analytics · Pipeline: Kafka → Spark Structured Streaming → PostgreSQL
    </div>
    <div style='font-family:DM Mono; font-size:0.7rem; color:#3d5166;'>
        Report date: {report_date} &nbsp;·&nbsp;
        Auto-refresh: {'ON (30s)' if auto_refresh else 'OFF'}
    </div>
</div>
""", unsafe_allow_html=True)