"""Dashboard interaktif untuk katalog gempa Indonesia dan sekitarnya."""

from pathlib import Path
from zlib import error as CompressedDataError

import pandas as pd
import plotly.graph_objects as go
import streamlit as st


OUTPUT_DIR = Path(__file__).resolve().parent / "hasil"
DEPTH_CLASSES = ("dangkal", "menengah", "dalam")
MAGNITUDE_CLASSES = ("<4", "4–<5", "5–<6", "≥6")
DEPTH_LABELS = {
    "dangkal": "Dangkal · <70 km",
    "menengah": "Menengah · 70–<300 km",
    "dalam": "Dalam · ≥300 km",
}
MODEL_LABELS = {"mayoritas": "Kelas mayoritas", "regresi_logistik": "Regresi logistik"}
INK = "#142c37"
MUTED = "#526a75"
GRID = "#dce7e9"
TEAL = "#247c7a"
ACCENT = "#b84b32"
PALETTE = ("#4c9290", "#28647d", "#b84b32", "#705d99", "#807447")
HEAT_COLORS = [(0, "#e7f1ef"), (0.55, "#62a7a2"), (1, "#175366")]
POINTS_PER_TYPE = 2_000
EVENT_TYPES = {
    "event_id": "string", "event_date": "string", "year": "Int64",
    "latitude": "float64", "longitude": "float64", "depth_km": "float64", "magnitude": "float64",
    "magnitude_type": "string", "depth_class": "string", "magnitude_class": "string",
    "grid_lat": "Int64", "grid_lon": "Int64", "place": "string",
}

STYLE = """
<style>
    .stApp {background: #f5f8f8; color: #142c37; color-scheme: light;}
    [data-testid="stHeader"] {background: #f5f8f8;}
    [data-testid="stSidebar"], [data-testid="stSidebarContent"] {background: #e8f1f0;}
    .block-container {max-width: 1440px; padding-top: 3.25rem; padding-bottom: 3rem;}
    .stApp h1, .stApp h2, .stApp h3, .stApp p, .stApp label {color: #142c37;}
    .catalog-hero {
        background: linear-gradient(120deg, #112e38, #1b514f);
        border-radius: 16px;
        padding: clamp(1.35rem, 4vw, 2.45rem);
        margin-bottom: 0.2rem;
    }
    .catalog-hero .catalog-scope {
        color: #b8dfd9;
        font-size: 0.86rem;
        font-weight: 650;
        letter-spacing: 0.065em;
        margin: 0;
        text-transform: uppercase;
    }
    .catalog-hero h1 {color: #fbffff; font-size: clamp(2.35rem, 5vw, 4.1rem);
        letter-spacing: -0.065em; line-height: 1.03; margin: 0; padding: 0.38rem 0 0.58rem;}
    .catalog-hero p {color: #def0ee; font-size: 1.04rem; margin: 0; max-width: 58ch;}
    [data-testid="stMetric"] {background: #fff; border: 1px solid #dce7e9;
        border-top: 3px solid #67a8a1; border-radius: 11px; padding: 0.82rem 1rem;}
    [data-testid="stMetricValue"] {color: #142c37; font-size: clamp(1.55rem, 2.5vw, 2.4rem);
        letter-spacing: -0.04em;}
    [data-testid="stMetricLabel"] p {color: #425c68; font-weight: 600;}
    [data-testid="stCaptionContainer"] p {color: #526a75;}
    [data-testid="stPlotlyChart"] {background: #fff; border: 1px solid #dce7e9; border-radius: 11px;}
    .stTabs [role="tablist"] {gap: 1.45rem;}
    .stTabs [role="tab"] p {font-weight: 650; font-size: 0.97rem;}
    .stTabs [data-baseweb="tab-highlight"] {background-color: #247c7a;}
    [data-testid="stWidgetLabel"] p {font-weight: 600;}
    [data-baseweb="tag"] {background-color: #246c69; color: #fff;}
    [data-baseweb="tag"] span {color: #fff;}
    [data-baseweb="slider"] [role="slider"] {background-color: #246c69;}
    [data-testid="stThumbValue"] {color: #246c69;}
    @media(max-width: 600px) {.block-container {padding-top: 2.7rem;}}
</style>
"""


@st.cache_data
def read_table(path: Path, modified_ns: int) -> pd.DataFrame:
    """Baca ekspor Spark dan perbarui cache saat berkas berubah."""
    return pd.read_csv(path, keep_default_na=False, na_values=[""])


def load_table(filename: str) -> pd.DataFrame:
    path = OUTPUT_DIR / filename
    return read_table(path, path.stat().st_mtime_ns)


def read_events(source, *, compression: str = "infer") -> pd.DataFrame:
    events = pd.read_csv(
        source, compression=compression, usecols=list(EVENT_TYPES), dtype=EVENT_TYPES,
        keep_default_na=False, na_values=[""],
    )
    events["event_date"] = pd.to_datetime(events["event_date"], format="%Y-%m-%d")
    if events.drop(columns=["place", "magnitude_type"]).isna().any().any():
        raise ValueError("Kolom wajib mengandung nilai kosong.")
    valid = (
        events["latitude"].between(-90, 90) & events["longitude"].between(-180, 180)
        & events["grid_lat"].between(-90, 90) & events["grid_lon"].between(-180, 180)
        & events["depth_km"].between(0, 700) & events["magnitude"].between(-2, 10)
        & events["year"].eq(events["event_date"].dt.year)
        & events["depth_class"].isin(DEPTH_CLASSES) & events["magnitude_class"].isin(MAGNITUDE_CLASSES)
    )
    if not valid.all():
        raise ValueError("Nilai kejadian di luar skema ekspor analitik.")
    return events.assign(is_m5=events["magnitude"].ge(5))


@st.cache_data
def read_local_events(path: Path, modified_ns: int) -> pd.DataFrame:
    return read_events(path)


def load_events() -> pd.DataFrame:
    path = OUTPUT_DIR / "dashboard_events.csv.gz"
    try:
        if path.is_file():
            return read_local_events(path, path.stat().st_mtime_ns)

        uploaded = st.file_uploader(
            "Unggah ekspor dashboard", type=["gz"],
            help="Gunakan hasil/dashboard_events.csv.gz dari pipeline PySpark.",
        )
        if uploaded is None:
            st.info("Jalankan pipeline PySpark atau unggah ekspor analitik jika Anda memiliki izin untuk menggunakannya.")
            st.stop()
        uploaded.seek(0)
        return read_events(uploaded, compression="gzip")
    except (OSError, EOFError, CompressedDataError, ValueError):
        st.error("Ekspor gagal dibaca. Gunakan berkas CSV gzip asli dari pipeline dan periksa kelengkapan datanya.")
        st.stop()


def format_id(value: int | float, decimals: int = 0) -> str:
    return f"{value:,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def apply_filters(events: pd.DataFrame) -> pd.DataFrame:
    st.sidebar.header("Filter katalog")
    year_min, year_max = int(events["year"].min()), int(events["year"].max())
    years = (year_min, year_max)
    if year_min < year_max:
        years = st.sidebar.slider("Tahun (UTC)", year_min, year_max, years)

    magnitude_min = float(events["magnitude"].min())
    magnitude_max = float(events["magnitude"].max())
    magnitudes = (magnitude_min, magnitude_max)
    if magnitude_min < magnitude_max:
        magnitudes = st.sidebar.slider("Magnitudo", magnitude_min, magnitude_max, magnitudes, step=0.1)

    depth_names = tuple(category.capitalize() for category in DEPTH_CLASSES)
    selected_depths = st.sidebar.multiselect(
        "Kelas kedalaman", depth_names, default=depth_names,
        help="Dangkal <70 km, menengah 70–<300 km, dan dalam ≥300 km.",
    )
    depth_classes = [name.lower() for name in selected_depths]
    location = st.sidebar.text_input("Cari nama lokasi", placeholder="Ketik nama kota atau wilayah").strip()

    mask = (
        events["year"].between(*years)
        & events["magnitude"].between(*magnitudes)
        & events["depth_class"].isin(depth_classes)
    )
    if location:
        mask &= events["place"].str.contains(location, case=False, regex=False, na=False)

    with st.sidebar.expander("Batas koordinat"):
        for field, label in (("longitude", "Bujur (°E)"), ("latitude", "Lintang (°)")):
            lower = float(events["grid_lon" if field == "longitude" else "grid_lat"].min())
            upper = float(events["grid_lon" if field == "longitude" else "grid_lat"].max() + 1)
            bounds = st.slider(label, lower, upper, (lower, upper), step=0.1)
            mask &= events[field].between(*bounds)

    st.sidebar.caption("Filter waktu memakai UTC.")
    return events.loc[mask]


def chart(fig: go.Figure, *, x: str = "", y: str = "", height: int = 320) -> None:
    fig.update_layout(
        height=height,
        paper_bgcolor="#fff",
        plot_bgcolor="#fff",
        font={"color": INK, "family": "Arial, sans-serif", "size": 12},
        margin={"l": 65, "r": 22, "t": 22, "b": 54},
        legend={"orientation": "h", "y": 1.03, "x": 0},
        hoverlabel={"bgcolor": INK, "font": {"color": "#ffffff"}},
        separators=",.",
    )
    fig.update_xaxes(title_text=x, gridcolor=GRID, zerolinecolor=GRID, automargin=True)
    fig.update_yaxes(title_text=y, gridcolor=GRID, zerolinecolor=GRID, automargin=True)
    st.plotly_chart(fig, use_container_width=True, theme=None, config={"displaylogo": False})


def count_bars(values: pd.Series, colors: list[str] | str) -> go.Figure:
    return go.Figure(
        go.Bar(
            x=values.index.to_list(), y=values.to_list(), marker_color=colors,
            hovertemplate="%{x}<br>%{y:,d} kejadian<extra></extra>",
        )
    )


def grid_table(events: pd.DataFrame) -> pd.DataFrame:
    return events.groupby(["grid_lon", "grid_lat"], as_index=False).agg(
        n=("event_id", "size"), m5=("is_m5", "sum")
    )


def grid_chart(cells: pd.DataFrame, all_events: pd.DataFrame, value: str) -> go.Figure:
    longitude = list(range(int(all_events["grid_lon"].min()), int(all_events["grid_lon"].max()) + 1))
    latitude = list(range(int(all_events["grid_lat"].min()), int(all_events["grid_lat"].max()) + 1))

    def matrix(column: str) -> list[list[float]]:
        return cells.pivot(index="grid_lat", columns="grid_lon", values=column).reindex(
            index=latitude, columns=longitude
        ).values.tolist()

    is_rate = value == "rate"
    color_label = "% M ≥ 5" if is_rate else "Kejadian"
    hover_value = (
        "%{z:.1f}% M ≥ 5<br>n = %{customdata:,d}" if is_rate else "%{z:,d} kejadian"
    )
    text = [[f"Sel {lat}°, {lon}°" for lon in longitude] for lat in latitude]
    fig = go.Figure(
        go.Heatmap(
            x=[lon + 0.5 for lon in longitude], y=[lat + 0.5 for lat in latitude],
            z=matrix(value), customdata=matrix("n"), text=text,
            colorscale=HEAT_COLORS, colorbar={"title": color_label, "thickness": 12},
            zmin=0, zmax=100 if is_rate else None, showscale=True, hoverongaps=False,
            xgap=1, ygap=1,
            hovertemplate=f"%{{text}}<br>{hover_value}<extra></extra>",
        )
    )
    fig.update_xaxes(range=[longitude[0], longitude[-1] + 1], dtick=2, showgrid=False)
    fig.update_yaxes(
        range=[latitude[0], latitude[-1] + 1], dtick=2, showgrid=False, scaleanchor="x", scaleratio=1
    )
    return fig


def catalog_charts(events: pd.DataFrame, all_events: pd.DataFrame) -> None:
    left, right = st.columns(2, gap="large")
    with left:
        st.subheader("Kejadian per tahun")
        st.caption("Warna jingga menandai tahun dengan cakupan parsial.")
        counts = events.groupby("year").size()
        year_range = range(int(counts.index.min()), int(counts.index.max()) + 1)
        counts = counts.reindex(year_range, fill_value=0)
        counts.index = counts.index.map(str)
        first_date = pd.Timestamp(all_events["event_date"].min())
        last_date = pd.Timestamp(all_events["event_date"].max())
        partial = set()
        if (first_date.month, first_date.day) != (1, 1):
            partial.add(str(first_date.year))
        if (last_date.month, last_date.day) != (12, 31):
            partial.add(str(last_date.year))
        fig = count_bars(counts, [ACCENT if year in partial else TEAL for year in counts.index])
        chart(fig, x="Tahun", y="Jumlah kejadian")
    with right:
        st.subheader("Distribusi magnitudo")
        st.caption("Jumlah kejadian pada tiap kelas magnitudo dalam hasil filter.")
        counts = events.groupby("magnitude_class").size().reindex(MAGNITUDE_CLASSES, fill_value=0)
        chart(count_bars(counts, ["#84aaa8", TEAL, "#d08951", ACCENT]), x="Kelas magnitudo", y="Jumlah kejadian")

    left, right = st.columns(2, gap="large")
    with left:
        st.subheader("Distribusi kedalaman")
        st.caption("Kelas kedalaman dihitung dari kedalaman hiposentrum dalam kilometer.")
        counts = events.groupby("depth_class").size().reindex(DEPTH_CLASSES, fill_value=0)
        counts.index = counts.index.map(DEPTH_LABELS)
        chart(count_bars(counts, list(PALETTE[:3])), y="Jumlah kejadian", height=390)
    with right:
        st.subheader("Sebaran episentrum")
        st.caption("Warna menunjukkan jumlah kejadian per sel 1° × 1°. Arah utara berada di atas.")
        fig = grid_chart(grid_table(events), all_events, "n")
        chart(fig, x="Bujur (°E)", y="Lintang (°)", height=390)


def depth_rate_chart(events: pd.DataFrame) -> None:
    st.subheader("Proporsi M ≥ 5 menurut kedalaman")
    st.caption("Penyebutnya adalah seluruh kejadian dalam kelas kedalaman setelah filter.")
    groups = events.groupby("depth_class")["is_m5"].agg(["sum", "size"]).reindex(DEPTH_CLASSES).dropna()
    rates = groups["sum"].div(groups["size"]).mul(100)
    labels = groups.index.map(DEPTH_LABELS)
    fig = go.Figure(go.Bar(
        x=labels.to_list(), y=rates.to_list(), marker_color=TEAL,
        customdata=groups[["sum", "size"]].values.tolist(),
        text=[f"{format_id(rate, 1)}%" for rate in rates], textposition="outside", cliponaxis=False,
        hovertemplate="%{x}<br>%{y:.1f}% M ≥ 5<br>%{customdata[0]:,d} dari %{customdata[1]:,d} kejadian<extra></extra>",
    ))
    fig.update_yaxes(ticksuffix="%", range=[0, min(100, max(20, rates.max() * 1.22))])
    chart(fig, y="Proporsi M ≥ 5", height=386)


def grid_rate_chart(events: pd.DataFrame, all_events: pd.DataFrame) -> None:
    st.subheader("Proporsi M ≥ 5 per sel koordinat")
    st.caption("Sel dengan sedikitnya 30 kejadian dalam hasil filter ditampilkan.")
    cells = grid_table(events).query("n >= 30").copy()
    if cells.empty:
        st.info("Belum ada sel dengan sedikitnya 30 kejadian pada hasil filter ini.")
        return
    cells["rate"] = cells["m5"].div(cells["n"]).mul(100)
    fig = grid_chart(cells, all_events, "rate")
    chart(fig, x="Bujur (°E)", y="Lintang (°)", height=386)


def association_chart(events: pd.DataFrame) -> None:
    st.subheader("Kedalaman dan magnitudo menurut tipe")
    st.caption(
        "Korelasi Pearson memakai semua catatan pada tiap tipe dengan n ≥ 30. "
        f"Grafik menampilkan hingga {format_id(POINTS_PER_TYPE)} titik per tipe."
    )
    groups = events.groupby("magnitude_type", sort=True)
    fig = go.Figure()
    for index, (kind, group) in enumerate((kind, group) for kind, group in groups if len(group) >= 30):
        r = group["depth_km"].corr(group["magnitude"])
        coefficient = format_id(r, 2) if pd.notna(r) else "tidak terdefinisi"
        visible = group.sample(n=POINTS_PER_TYPE, random_state=42) if len(group) > POINTS_PER_TYPE else group
        fig.add_trace(go.Scattergl(
            x=visible["depth_km"].to_list(), y=visible["magnitude"].to_list(), mode="markers",
            name=f"{kind} · r {coefficient} · n {format_id(len(group))}",
            marker={"size": 6, "color": PALETTE[index % len(PALETTE)], "opacity": 0.55},
            hovertemplate="%{x:.1f} km<br>M %{y:.1f}<extra>%{fullData.name}</extra>",
        ))
    if not fig.data:
        st.info("Belum ada tipe magnitudo dengan sedikitnya 30 kejadian pada hasil filter ini.")
        return
    fig.add_hline(y=5, line_dash="dot", line_color=MUTED)
    chart(fig, x="Kedalaman (km)", y="Magnitudo", height=380)


def model_chart() -> None:
    st.subheader("Evaluasi klasifikasi M ≥ 5")
    st.caption("Evaluasi memakai set uji kronologis tetap dari pipeline, dengan cakupan terpisah dari filter katalog.")
    try:
        test = load_table("a08_metrics.csv").query("split == 'uji'")
    except FileNotFoundError:
        st.info("Hasil evaluasi belum tersedia. Jalankan pipeline untuk membuat hasil tahap analisis.")
        return
    if test.empty:
        st.info("Belum ada hasil evaluasi pada set uji.")
        return

    scores = {"pr_auc": "PR-AUC", "precision": "Presisi", "recall": "Recall", "f1": "F1"}
    fig = go.Figure()
    for row in test.itertuples(index=False):
        name = MODEL_LABELS.get(row.model, row.model)
        fig.add_trace(go.Bar(
            x=list(scores.values()), y=[getattr(row, score) for score in scores], name=name,
            marker_color=TEAL if row.model == "regresi_logistik" else "#879da5",
            hovertemplate="%{x}: %{y:.3f}<extra>%{fullData.name}</extra>",
        ))
    fig.update_yaxes(range=[0, 1], dtick=0.2)
    chart(fig, y="Skor", height=380)
    sample = test.iloc[0]
    st.caption(
        f"Set uji berisi {format_id(sample['n'])} kejadian, termasuk {format_id(sample['positives'])} kasus M ≥ 5. "
        "Model mengklasifikasikan kejadian tercatat yang sudah memiliki lokasi dan kedalaman."
    )


def main() -> None:
    st.set_page_config(page_title="Gempa Bumi Indonesia dan Sekitarnya", page_icon="🌏", layout="wide")
    st.markdown(STYLE, unsafe_allow_html=True)
    st.markdown(
        """
        <div class="catalog-hero">
          <p class="catalog-scope">Katalog gempa bumi</p>
          <h1>Indonesia dan Sekitarnya</h1>
          <p>Pola spasial dan temporal gempa tercatat serta evaluasi klasifikasi magnitudo M ≥ 5.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )

    all_events = load_events()
    if all_events.empty:
        st.warning("Ekspor katalog kosong. Periksa data masukan dan log validasi.")
        st.stop()

    selected = apply_filters(all_events)
    if selected.empty:
        st.warning("Tidak ada kejadian yang cocok. Perluas rentang pencarian atau pilih kelas kedalaman lain.")
        with st.expander("Evaluasi model"):
            model_chart()
        st.stop()

    biggest = selected["magnitude"].max()
    positive_share = selected["is_m5"].mean() * 100
    st.caption(f"{format_id(len(selected))} dari {format_id(len(all_events))} kejadian katalog sesuai filter saat ini.")
    kpis = st.columns(4)
    kpis[0].metric("Kejadian tercatat", format_id(len(selected)))
    kpis[1].metric("Proporsi M ≥ 5", f"{format_id(positive_share, 1)}%")
    kpis[2].metric("Magnitudo maksimum", f"M {format_id(biggest, 2)}")
    kpis[3].metric("Kedalaman median", f"{format_id(selected['depth_km'].median(), 1)} km")

    overview, diagnosis, model = st.tabs(["Pola katalog", "Kedalaman dan lokasi", "Evaluasi model"])
    with overview:
        catalog_charts(selected, all_events)
    with diagnosis:
        left, right = st.columns(2, gap="large")
        with left:
            depth_rate_chart(selected)
        with right:
            grid_rate_chart(selected, all_events)
        association_chart(selected)
    with model:
        model_chart()

    dates = all_events["event_date"]
    first, last = dates.min().strftime("%d/%m/%Y"), dates.max().strftime("%d/%m/%Y")
    st.caption(
        f"Sumber Vigiliant / RepoGempa BMKG, {first}–{last} (UTC). "
        "Perbedaan cakupan pencatatan dan tipe magnitudo dapat memengaruhi perbandingan."
    )


if __name__ == "__main__":
    main()
