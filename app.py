import datetime as dt

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

ACCENT = "#B3432B"
MAG_ORDER = ["Minor", "Light", "Moderate", "Strong"]
DEPTH_ORDER = ["Shallow", "Intermediate", "Deep"]

st.set_page_config(page_title="Monitor gempa per window UTC", layout="wide")


@st.cache_data(ttl=600, show_spinner="Memuat data dari Supabase...")
def query(sql):
    conn = psycopg2.connect(sslmode="require", options="-c timezone=UTC", **st.secrets["postgres"])
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])
    finally:
        conn.close()


def show(fig):
    fig.update_layout(margin=dict(l=0, r=0, t=40, b=0))
    st.plotly_chart(fig)


st.title("Gempa bumi per window UTC")
try:
    df = query("SELECT * FROM fact_earthquake")
    runs = query("SELECT * FROM pipeline_run_audit ORDER BY created_at DESC LIMIT 50")
except Exception:
    st.error("Database tidak bisa dibaca. Periksa Secrets [postgres] dan pastikan schema.sql sudah dijalankan.")
    st.stop()
if df.empty:
    st.info("Fact table masih kosong. Jalankan notebook ETL, lalu muat ulang halaman.")
    st.stop()

df["event_time_utc"] = pd.to_datetime(df["event_time_utc"], utc=True)
df["alert"] = df["alert"].fillna("none")
df["event_type"] = df["event_type"].fillna("unknown")

with st.sidebar:
    st.header("Filter")
    if st.button("Muat ulang data"):
        st.cache_data.clear()
        st.rerun()
    first, last = df["event_time_utc"].min().date(), df["event_time_utc"].max().date()
    dates = st.date_input("Rentang tanggal (UTC)", (first, last), min_value=first, max_value=last)
    hours = st.slider("Jam UTC", 0, 23, (0, 23))
    regions = st.multiselect("Negara atau wilayah", sorted(df["region"].unique()), placeholder="Semua wilayah")
    mag_max = max(float(df["magnitude"].max()), 0.1)
    depth_max = max(float(df["depth_km"].max()), 0.1)
    mag = st.slider("Magnitudo", 0.0, mag_max, (0.0, mag_max))
    mag_cat = st.multiselect("Kategori magnitudo", MAG_ORDER, default=MAG_ORDER)
    depth = st.slider("Kedalaman (km)", 0.0, depth_max, (0.0, depth_max))
    depth_cat = st.multiselect("Kategori kedalaman", DEPTH_ORDER, default=DEPTH_ORDER)
    tsunami = st.selectbox("Flag tsunami", ["Semua", "Ya", "Tidak"])
    alerts = st.multiselect("Level alert", sorted(df["alert"].unique()), placeholder="Semua level")
    types = st.multiselect("Tipe event", sorted(df["event_type"].unique()), placeholder="Semua tipe")

# date_input mengembalikan satu nilai selama pengguna belum memilih tanggal kedua.
picked = dates if isinstance(dates, (tuple, list)) else (dates,)
start_date, end_date = picked[0], picked[-1]
mask = (
    df["event_time_utc"].dt.date.between(start_date, end_date)
    & df["event_hour_utc"].between(*hours)
    & df["magnitude"].between(*mag) & df["magnitude_category"].isin(mag_cat)
    & df["depth_km"].between(*depth) & df["depth_category"].isin(depth_cat)
)
if regions:
    mask &= df["region"].isin(regions)
if tsunami != "Semua":
    mask &= df["tsunami"].fillna(0).eq(1 if tsunami == "Ya" else 0)
if alerts:
    mask &= df["alert"].isin(alerts)
if types:
    mask &= df["event_type"].isin(types)
view = df[mask]

cols = st.columns(4)
cols[0].metric("Event terfilter", f"{len(view):,}", help=f"Total di database: {len(df):,}")
cols[0].caption(f"dari {len(df):,} di database")
cols[1].metric("Magnitudo maksimum", "-" if view.empty else f"{view['magnitude'].max():.1f}")
cols[2].metric("Median kedalaman (km)", "-" if view.empty else f"{view['depth_km'].median():.1f}")
cols[3].metric("Flag tsunami", int(view["tsunami"].fillna(0).sum()))
if view.empty:
    st.warning("Tidak ada event yang cocok. Longgarkan salah satu filter.")

trend, dist, geo, data, history = st.tabs(["Tren", "Distribusi", "Wilayah dan peta", "Data", "Riwayat run"])
with trend:
    if not view.empty:
        step = st.radio("Interval", ["Harian", "Per jam"], horizontal=True)
        series = view.set_index("event_time_utc").resample("D" if step == "Harian" else "h").size()
        show(px.line(series.rename("event").reset_index(), x="event_time_utc", y="event",
                     color_discrete_sequence=[ACCENT], title="Jumlah event (UTC)"))
with dist:
    if not view.empty:
        left, right = st.columns(2)
        with left:
            show(px.histogram(view, x="magnitude", title="Sebaran magnitudo",
                              color_discrete_sequence=[ACCENT]))
        with right:
            show(px.histogram(view, x="depth_km", title="Sebaran kedalaman (km)",
                              color_discrete_sequence=[ACCENT]))
        st.subheader("Kedalaman terhadap tsunami dan significance")
        st.dataframe(view.groupby("depth_category").agg(
            event=("event_id", "size"), rata_magnitudo=("magnitude", "mean"),
            rata_significance=("significance", "mean"), proporsi_tsunami=("tsunami", "mean")).round(3))
with geo:
    if not view.empty:
        top = view["region"].value_counts().head(15).rename_axis("region").reset_index(name="event")
        show(px.bar(top, x="event", y="region", orientation="h", title="Wilayah dengan event terbanyak",
                    color_discrete_sequence=[ACCENT]).update_yaxes(autorange="reversed"))
        fig = px.scatter_geo(view, lat="latitude", lon="longitude", color="depth_category",
                             size=view["magnitude"].clip(lower=0.5), hover_name="place",
                             category_orders={"depth_category": DEPTH_ORDER},
                             hover_data=["magnitude", "depth_km", "event_time_utc"],
                             title="Episentrum", projection="natural earth")
        show(fig)
with data:
    text = st.text_input("Cari lokasi atau ID event")
    table = view
    if text:
        table = view[view["place"].str.contains(text, case=False, na=False, regex=False)
                     | view["event_id"].str.contains(text, case=False, regex=False)]
    st.dataframe(table.sort_values("event_time_utc", ascending=False), hide_index=True)
    st.download_button("Unduh CSV", table.to_csv(index=False), "gempa_terfilter.csv", "text/csv")
with history:
    if runs.empty:
        st.info("Belum ada run tercatat.")
    else:
        st.dataframe(runs.astype({"run_id": str}), hide_index=True)
