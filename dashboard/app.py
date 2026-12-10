"""Delivery story from a published MySQL snapshot and recorded ETA benchmarks."""
from __future__ import annotations

from html import escape
import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError

import insights
from operations import load_dispatch, load_lifecycle
from serving import LATEST_RUN_SQL, load_snapshot


INK = "#172c43"
TEAL = "#087e78"
MINT = "#9fcfca"
AMBER = "#b84f24"
MUTED = "#587087"
ETA_REPORTS = Path(__file__).resolve().parents[1] / "reports" / "eta"
REPLAY_DIR = Path(os.getenv("V3_REPLAY_DIR", str(ETA_REPORTS.parent / "v3" / "replay")))

STYLE = """
<style>
[data-testid="stMain"] {background-color: rgba(67, 110, 143, .065);}
.block-container {max-width: 1310px; padding-top: 2rem; padding-bottom: 3rem;}
.report-hero {padding: 30px 36px 32px; border-radius: 21px; color: #f8fbff;
  background: linear-gradient(112deg,#17324d 4%,#224a60 62%,#21615f 100%);}
.report-hero h1 {color: #fff; font-size: clamp(1.95rem,4.5vw,3rem); line-height: 1.12;
  letter-spacing: -0.045em; margin: 10px 0 8px; padding: 0;}
.report-hero p {color: #e5edf6; margin: 0; font-size: 1.04rem;}
.report-hero .report-source {color: #adede1; font-size: .82rem; font-weight: 600;}
.report-nav {display: grid; gap: .36rem; margin-bottom: .95rem;}
.report-nav a {display: block; color: inherit; text-decoration: none;
  padding: .52rem .68rem; border-radius: .45rem; font-weight: 550;}
.report-nav a:hover, .report-nav a:focus-visible {
  background: color-mix(in srgb, currentColor 10%, transparent); text-decoration: underline;}
[data-testid="stMetric"] {background: color-mix(in srgb, currentColor 3%, transparent);
  border: 1px solid color-mix(in srgb, currentColor 17%, transparent);
  border-top: 3px solid #9fcfca; border-radius: 12px; padding: 12px 14px 10px;}
[data-testid="stMetricValue"] {font-size: clamp(1.3rem,2.45vw,2.1rem);
  letter-spacing: -.045em; font-variant-numeric: tabular-nums;}
[data-testid="stMetricLabel"] p {white-space: normal;}
.report-takeaway {border-left: 3px solid #087e78; background: rgba(8, 126, 120, .12);
  border-radius: 0 8px 8px 0; padding: .76rem 1rem; line-height: 1.58;}
.report-takeaway strong {font-weight: 650;}
@media(max-width: 640px) {
  .block-container {padding-top: 1.25rem;}
  .report-hero {padding: 22px;}
}
</style>
"""

DB_URL = URL.create("mysql+pymysql", username=os.getenv("MYSQL_USER", "delivery"),
                    password=os.getenv("MYSQL_PASSWORD", "delivery"), host=os.getenv("MYSQL_HOST", "mysql"),
                    port=int(os.getenv("MYSQL_PORT", "3306")), database=os.getenv("MYSQL_DB", "delivery_source"))


@st.cache_resource
def db_engine():
    return create_engine(DB_URL, pool_pre_ping=True, pool_recycle=1800)


def read_serving():
    with db_engine().connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        def read_run():
            try:
                result = connection.execute(text(LATEST_RUN_SQL)).mappings().first()
            except ProgrammingError as error:
                if error.orig.args[0] == 1146:
                    return None
                raise
            return dict(result) if result else None

        def read_table(name):
            try:
                with connection.execute(text(f"SELECT * FROM `{name}`")) as result:
                    return pd.DataFrame.from_records(result.fetchall(), columns=list(result.keys()), coerce_float=True)
            except ProgrammingError as error:
                if error.orig.args[0] == 1146:
                    return None
                raise

        return load_snapshot(read_run, read_table)


def number(value, decimals=0):
    if pd.isna(value):
        return "—"
    return f"{float(value):,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def percent(value):
    return "—" if pd.isna(value) else f"{number(value, 1)}%"


def duration(value):
    if pd.isna(value):
        return "—"
    hours, minutes = divmod(round(float(value)), 60)
    if hours:
        return f"{hours} giờ {minutes:02d} phút" if minutes else f"{hours} giờ"
    return f"{minutes} phút"


def date_range(start, end):
    if pd.isna(start) or pd.isna(end):
        return ""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    if start == end:
        return f"{start:%d/%m/%Y}"
    return f"{start:%d/%m}–{end:%d/%m/%Y}" if start.year == end.year else f"{start:%d/%m/%Y}–{end:%d/%m/%Y}"


def chart(figure, *, height=305):
    figure.update_layout(
        template="plotly_white", height=height, margin=dict(l=5, r=12, t=22, b=8),
        paper_bgcolor="#fff", plot_bgcolor="#fff", separators=",.",
        font=dict(color=INK, family="Segoe UI, sans-serif", size=13),
        legend=dict(orientation="h", y=1.05, x=0, font=dict(size=12)),
    )
    figure.update_xaxes(gridcolor="#e8edf2", zeroline=False, automargin=True)
    figure.update_yaxes(gridcolor="#e8edf2", zeroline=False, automargin=True)
    st.plotly_chart(figure, width="stretch", theme=None, config={"displayModeBar": False, "scrollZoom": False})


def takeaway(body):
    st.markdown(f'<div class="report-takeaway">{body}</div>', unsafe_allow_html=True)


def hero(period=""):
    source = f"LaDe-D · {period}" if period else "LaDe-D · Yantai"
    st.markdown(
        f'<header class="report-hero"><div class="report-source">{escape(source)}</div>'
        "<h1>Giao hàng ở Yantai</h1>"
        "<p>Từ lúc shipper nhận đơn đến khi giao xong.</p></header>",
        unsafe_allow_html=True,
    )


def render_overview(summary, weekly, threshold):
    st.header("Giao hàng mất bao lâu?", anchor="van-hanh")
    volume, median, tail, late = st.columns(4, gap="small")
    volume.metric("Đơn đã giao", number(summary.total_orders),
                  help="Tổng đơn hợp lệ trong bảng fact của lần chạy.")
    median.metric("Thời gian điển hình", duration(summary.get("median_delivery_minutes")),
                  help="Trung vị. Khoảng một nửa số đơn hoàn tất trong thời lượng này.")
    tail.metric("90% đơn giao trong", duration(summary.get("p90_delivery_minutes")),
                help="Phân vị 90. Khoảng 9 trên 10 đơn hoàn tất trong thời lượng này.")
    late_label = f"Đơn vượt {duration(threshold)}" if pd.notna(threshold) else "Vượt ngưỡng theo dõi"
    late.metric(late_label, percent(summary.late_rate * 100),
                help="Tỷ lệ đơn có thời lượng lớn hơn ngưỡng theo dõi của lần chạy.")

    median_min = summary.get("median_delivery_minutes")
    tail_min = summary.get("p90_delivery_minutes")
    over_day = summary.get("over_24h_rate")
    if pd.notna(tail_min) and pd.notna(median_min) and pd.notna(over_day):
        takeaway(f"Mốc của 90% đơn dài hơn thời gian điển hình <strong>{duration(tail_min - median_min)}</strong>. "
                 f"<strong>{percent(over_day * 100)}</strong> số đơn mất hơn một ngày.")

    with st.container(border=True):
        st.subheader("Số đơn theo tuần nhận")
        figure = go.Figure()
        for label, counts, color in (
            ("Trong ngưỡng", weekly.total_orders - weekly.late_orders_est, MINT),
            ("Vượt ngưỡng", weekly.late_orders_est, AMBER),
        ):
            figure.add_bar(
                name=label, x=weekly.week, y=counts, marker_color=color,
                hovertemplate="Tuần từ %{x|%d/%m}<br>%{y:,.0f} đơn<extra>" + label + "</extra>",
            )
        figure.update_layout(barmode="stack", bargap=.24)
        figure.update_xaxes(tickformat="%d/%m")
        figure.update_yaxes(title="Số đơn", tickformat=",.0f", rangemode="tozero")
        chart(figure)
        st.caption("Tuần bắt đầu vào thứ Hai. Tuần đầu và cuối có thể thiếu ngày. "
                   "Số đơn vượt ngưỡng được ước tính từ tỷ lệ trong MySQL.")


def render_locations(tables, overview):
    st.header("Nơi nào tập trung nhiều đơn vượt ngưỡng?", anchor="diem-tap-trung")
    regions = insights.rank_late_orders(tables["agg_region_summary"], "region_id")
    if regions.empty:
        st.info("Lần chạy này chưa có đủ số liệu theo khu vực.")
        return

    lead = regions.iloc[0]
    late_total = regions.late_orders_est.sum()
    if late_total > 0:
        lead_id = escape(str(regions.region_id.iloc[0]))
        takeaway(f"Ưu tiên kiểm tra <strong>vùng {lead_id}</strong> với khoảng "
                 f"<strong>{number(lead.late_orders_est)} đơn vượt ngưỡng</strong>, "
                 f"chiếm {percent(100 * lead.late_orders_est / late_total)} số đơn vượt ngưỡng trên toàn Yantai.")
    else:
        st.caption("Các vùng được ghi nhận đều nằm trong ngưỡng theo dõi của lần chạy.")

    region_id = st.selectbox(
        "Xem chi tiết khu vực", regions.region_id.tolist(), format_func=lambda value: f"Vùng {value}",
        key="story_region",
    )
    left, right = st.columns([1.1, 1], gap="medium")
    with left, st.container(border=True):
        top = regions.head(7)
        shown = (top if region_id in top.region_id.values else
                 pd.concat([top.iloc[:-1], regions.loc[regions.region_id.eq(region_id)]]))
        shown = shown.iloc[::-1]
        st.subheader("Khu vực theo số đơn vượt ngưỡng")
        figure = go.Figure(go.Bar(
            x=shown.late_orders_est, y=shown.region_id.map(lambda value: f"Vùng {value}"),
            orientation="h", marker_color=[AMBER if value == region_id else MINT for value in shown.region_id],
            customdata=shown.assign(rate_pct=shown.late_rate.mul(100))[["total_orders", "rate_pct"]],
            hovertemplate="%{y}<br>Khoảng %{x:,.0f} đơn vượt ngưỡng<br>"
                          "%{customdata[1]:.1f}% của %{customdata[0]:,.0f} đơn<extra></extra>",
        ))
        figure.update_xaxes(title="Số đơn vượt ngưỡng (ước tính)", rangemode="tozero")
        chart(figure)
        st.caption("Chọn vùng để đọc đồng thời số đơn, tỷ lệ và diễn biến theo tuần.")

    with right, st.container(border=True):
        row = regions.loc[regions.region_id.eq(region_id)].iloc[0]
        st.subheader(f"Vùng {region_id} qua các tuần")
        st.write(f"**{number(row.total_orders)} đơn**, **{percent(row.late_rate * 100)}** vượt ngưỡng "
                 f"và thời gian giao điển hình **{duration(row.get('median_delivery_minutes'))}**.")
        daily = tables["agg_region_daily"]
        region_weekly = insights.weekly_activity(daily.loc[daily.region_id.eq(region_id)])
        figure = go.Figure(go.Scatter(
            x=region_weekly.week, y=region_weekly.late_rate.mul(100), mode="lines+markers",
            line=dict(color=AMBER, width=2.8), customdata=region_weekly.total_orders,
            hovertemplate="Tuần từ %{x|%d/%m}<br>%{y:.1f}% vượt ngưỡng · %{customdata:,.0f} đơn<extra></extra>",
        ))
        if pd.notna(overview.late_rate):
            figure.add_hline(y=overview.late_rate * 100, line_dash="dash", line_color=MUTED)
        figure.update_xaxes(tickformat="%d/%m")
        figure.update_yaxes(title="Đơn vượt ngưỡng (%)", rangemode="tozero")
        chart(figure, height=238)
        st.caption("Nét đứt là tỷ lệ của toàn thành phố trong cả kỳ.")

    with st.expander("Chi tiết theo giờ nhận"):
        hourly = insights.rank_late_orders(tables["agg_hourly"], "accept_hour")
        if not hourly.empty and hourly.late_orders_est.sum() > 0:
            peak = hourly.iloc[0]
            st.write(f"Trên toàn Yantai, khung **{int(peak.accept_hour):02d}:00–"
                     f"{(int(peak.accept_hour) + 1) % 24:02d}:00** góp nhiều đơn vượt ngưỡng nhất "
                     f"(khoảng **{number(peak.late_orders_est)} đơn** trên {number(peak.total_orders)} đơn nhận).")
        st.dataframe(hourly[["accept_hour", "total_orders", "late_rate", "late_orders_est"]].assign(
            late_rate=hourly.late_rate.map(lambda value: percent(value * 100)),
            late_orders_est=hourly.late_orders_est.round(),
        ).rename(columns={"accept_hour": "Giờ nhận", "total_orders": "Số đơn",
                          "late_rate": "Tỷ lệ vượt ngưỡng", "late_orders_est": "Vượt ngưỡng (ước tính)"}),
            hide_index=True, width="stretch")

    with st.expander("Shipper có khu vực chính tại vùng đã chọn"):
        couriers = tables["agg_courier_performance"]
        ranked = insights.rank_late_orders(couriers.loc[couriers.main_region_id.eq(region_id)], "courier_id")
        st.caption("Bảng tính tất cả đơn của từng shipper. Khu vực chính là nơi shipper giao nhiều đơn nhất.")
        rows = ranked[["courier_id", "total_orders", "late_rate", "late_orders_est", "median_delivery_minutes"]]
        st.dataframe(rows.assign(late_rate=rows.late_rate.map(lambda value: percent(value * 100)),
                                late_orders_est=rows.late_orders_est.round()).rename(columns={
            "courier_id": "Shipper", "total_orders": "Số đơn", "late_rate": "Tỷ lệ vượt ngưỡng",
            "late_orders_est": "Vượt ngưỡng (ước tính)", "median_delivery_minutes": "Trung vị (phút)",
        }), hide_index=True, width="stretch")


def evaluation_period(row):
    start, end = row.get("score_start"), row.get("score_end_exclusive")
    if pd.isna(start) or pd.isna(end):
        return ""
    return date_range(start, pd.Timestamp(end) - pd.Timedelta(days=1))


def render_predictions(tables):
    st.header("ETA hữu ích đến đâu khi nhận đơn?", anchor="eta")
    try:
        summary, windows = insights.eta_benchmark(ETA_REPORTS)
    except (OSError, ValueError):
        st.info("Báo cáo benchmark ba cửa sổ hiện chưa sẵn sàng.")
    else:
        render_eta_benchmark(summary, windows)

    with st.expander("Kết quả Prefect trên CSV lịch sử"):
        render_run_eta(tables)


def render_eta_benchmark(summary, windows):
    st.subheader("Kết quả gộp trên ba cửa sổ phát triển")
    st.caption(f"Đánh giá ngoại tuyến Yantai · Protocol B · {number(summary['n'])} đơn · seed 42 · Hiệu chỉnh cố định")
    st.caption("Cam kết giờ giao với khách cần kết quả trên một giai đoạn vận hành độc lập.")
    a, b, c, d = st.columns(4, gap="small")
    a.metric("Sai số tuyệt đối trung bình", f"{number(summary.mae, 1)} phút",
             help="MAE từ mô hình dự báo điểm trên toàn bộ đơn chấm.")
    a.caption(f"Mốc vùng–giờ {number(summary.region_hour_mae, 1)} phút")
    b.metric("Độ phủ khoảng 80%", percent(summary.interval_coverage_pct),
             help="Tỷ lệ thời lượng thực tế nằm giữa hai cận dự đoán.")
    b.caption(f"KTC 95% {percent(summary.interval_ci95_low_pct)}–{percent(summary.interval_ci95_high_pct)}")
    c.metric("Độ rộng trung vị", duration(summary.median_width_min))
    d.metric("Trong hạn P90 của mô hình", percent(summary.promise_coverage_pct),
             help="Tỷ lệ đơn giao xong trong hạn P90. Mô hình tính hạn riêng cho mỗi đơn từ lúc nhận.")
    d.caption(f"KTC 95% {percent(summary.promise_ci95_low_pct)}–{percent(summary.promise_ci95_high_pct)}")
    st.write(f"Hạn P90 tính từ lúc nhận đơn có **trung vị {duration(summary.median_promise_min)}** "
             f"và trung bình {duration(summary.mean_promise_min)}. "
             f"Dự báo điểm lệch quá 30 phút ở **{number(100 - summary.acc30_pct)} trên 100 đơn**.")

    rows = pd.DataFrame({
        "Ngày nhận": windows.apply(evaluation_period, axis=1),
        "Số đơn": windows["n"].map(number),
        "MAE (phút)": windows.mae.map(lambda value: number(value, 2)),
        "Sai số trong 30 phút": windows.acc30_pct.map(percent),
        "Độ phủ khoảng 80%": windows.interval_coverage_pct.map(percent),
        "Trong hạn P90 của mô hình": windows.promise_coverage_pct.map(percent),
    })
    st.dataframe(rows, hide_index=True, width="stretch")
    coverage = windows.interval_coverage_pct
    on_time = windows.promise_coverage_pct
    takeaway(f"Qua ba cửa sổ, độ phủ nằm trong <strong>{percent(coverage.min())}–{percent(coverage.max())}</strong> "
             f"so với mốc 80%. Tỷ lệ trong hạn P90 nằm trong "
             f"<strong>{percent(on_time.min())}–{percent(on_time.max())}</strong> so với mốc 90%.")


def render_run_eta(tables):
    scored = insights.point_score_window(tables["eta_safe_metrics"])
    if scored.empty:
        st.info("Lần chạy này chưa ghi kết quả dự báo điểm.")
    else:
        first = scored.iloc[0]
        scope = {
            "rolling_validation": "Cửa sổ phát triển cuối",
            "calibration": "Tập hiệu chỉnh",
        }.get(first.get("evaluation_scope"), "Tập kiểm tra lịch sử" if first.get("split") == "test"
              else "Tập đánh giá lịch sử")
        period = evaluation_period(first)
        size = f"{number(first['n'])} đơn" if pd.notna(first.get("n")) else ""
        variant = first.get("variant")
        st.caption(" · ".join(part for part in ("Protocol B", scope, period, size, variant) if pd.notna(part) and part))
        if first.get("evaluation_scope") == "rolling_validation":
            st.caption("Với CSV Yantai đã đăng ký, tập chấm của Prefect là cửa sổ cuối của benchmark ba cửa sổ.")

        values = scored.reindex(columns=["mae", "acc30_pct", "acc60_pct"]).mean()
        cards = [
            (label, formatted) for value, label, formatted in (
                (values.mae, "Sai số tuyệt đối trung bình", duration(values.mae)),
                (values.acc30_pct, "Sai số trong 30 phút", percent(values.acc30_pct)),
                (values.acc60_pct, "Sai số trong 60 phút", percent(values.acc60_pct)),
            ) if pd.notna(value)
        ]
        if cards:
            for column, (label, formatted) in zip(st.columns(len(cards), gap="small"), cards):
                column.metric(label, formatted)
        columns = {"seed": "Seed", "mae": "MAE (phút)", "wape_pct": "WAPE (%)",
                   "acc30_pct": "Trong 30 phút (%)", "acc60_pct": "Trong 60 phút (%)"}
        st.caption("Mỗi dòng là một seed huấn luyện trên cùng tập chấm.")
        st.dataframe(scored.loc[:, [key for key in columns if key in scored]].round(2).rename(columns=columns),
                     hide_index=True, width="stretch")

    intervals = tables.get("eta_interval_metrics")
    summary = intervals.loc[intervals.scope.eq("window")] if intervals is not None and "scope" in intervals else None
    if summary is None or summary.empty:
        st.caption("Chưa có kết quả khoảng ETA khớp với mã lượt chạy này.")
    else:
        render_intervals(intervals, summary.iloc[0])


def render_intervals(intervals, summary):
    st.subheader("Mức bất định của dự báo")
    st.caption(f"Cửa sổ phát triển cuối · {evaluation_period(summary)} · "
               f"{number(summary['n'])} đơn · seed {number(summary.seed)}")
    a, b, c = st.columns(3, gap="small")
    a.metric("Độ phủ khoảng 80%", percent(summary.interval_coverage_pct),
             help="Tỷ lệ thời lượng thực tế nằm giữa hai cận dự đoán.")
    b.metric("Độ rộng điển hình", duration(summary.median_width_min),
             help="Trung vị độ dài giữa cận dưới và cận trên của khoảng 80%.")
    c.metric("Trong hạn P90 của mô hình", percent(summary.promise_coverage_pct),
             help="Tỷ lệ đơn giao xong trước hoặc tại hạn P90 đã hiệu chỉnh.")
    if pd.notna(summary.get("median_promise_min")):
        c.caption(f"Hạn P90 trung vị {duration(summary.median_promise_min)} sau lúc nhận")

    batches = intervals.loc[intervals.scope.eq("batch_size")].copy()
    left, right = st.columns([1.1, 1], gap="medium")
    with left, st.container(border=True):
        st.write("**Độ phủ theo cỡ lô nhận đơn**")
        if not batches.empty:
            batches["batch"] = pd.Categorical(batches.group_label.astype(str), ["1", "2-3", "4+"], ordered=True)
            batches = batches.sort_values("batch")
            figure = go.Figure(go.Bar(
                x=batches.group_label, y=batches.interval_coverage_pct,
                marker_color=[TEAL if value >= 80 else AMBER for value in batches.interval_coverage_pct],
                customdata=batches["n"], hovertemplate="Lô %{x} đơn<br>%{y:.1f}% trên %{customdata:,.0f} đơn<extra></extra>",
            ))
            figure.add_hline(y=80, line_dash="dash", line_color=MUTED)
            figure.update_xaxes(type="category", title="Số đơn cùng shipper và thời điểm nhận")
            figure.update_yaxes(title="Độ phủ (%)", range=[0, 100])
            chart(figure, height=240)
        st.caption("Cỡ lô được xác định từ dữ liệu lịch sử. Nét đứt đánh dấu mức phủ 80%.")
    with right, st.container(border=True):
        st.write(f"**Cờ nguy cơ vượt {duration(summary.deadline_minutes)}**")
        st.write(f"Trong tập chấm, **{percent(summary.late_risk_flag_rate_pct)}** đơn bị gắn cờ. "
                 f"Tỷ lệ giao quá hạn thực tế là **{percent(summary.deadline_late_base_pct)}**.")
        if pd.notna(summary.late_risk_precision_pct):
            st.write(f"Trong các đơn bị gắn cờ, **{percent(summary.late_risk_precision_pct)}** thực sự quá hạn.")
        st.caption("Cờ bật khi hạn P90 đã hiệu chỉnh vượt hạn minh họa.")


def render_methods(tables, run):
    st.header("Đối chiếu nghiên cứu và dữ liệu", anchor="doi-chieu")
    with st.expander("Protocol P · Tái lập bài báo LaDe"):
        st.caption("Dự báo thời gian còn lại sau một lần giao. Tập đánh giá gồm các cặp có nhãn 1–120 phút. "
                   "Tốc độ và cách dựng tập đơn chờ có phụ thuộc dữ liệu tương lai.")
        paper = insights.paper_summary(tables["eta_paper_metrics"])
        st.dataframe(paper.reindex(columns=["mae", "rmse_paper", "acc20"]).rename_axis("Mô hình").round(2).rename(columns={
            "mae": "MAE (phút)", "rmse_paper": "RMSE theo bài báo", "acc20": "ACC@20 (%)",
        }), width="stretch")
        st.write("**Số liệu tham chiếu trong bài báo**")
        st.dataframe(pd.DataFrame.from_dict(insights.PAPER, orient="index", columns=[
            "MAE (phút)", "RMSE theo bài báo", "ACC@20 (%)",
        ]), width="stretch")

    with st.expander("Spark LR/GBT · Mốc tham chiếu thời lượng giao"):
        metrics = insights.spark_baseline_metrics(tables["ml_metrics"])
        st.caption("Bảng `ml_metrics` lấy từ baseline của notebook 04 trong Prefect. "
                   "Đối chứng Spark và LightGBM trên cùng 24.647 đơn thuộc benchmark Protocol B trong báo cáo nghiên cứu.")
        if metrics.cohort.eq("test (tất cả)").any():
            st.caption("Tập kiểm tra gồm các đơn từ ngày cắt. Lát không quá 24 giờ được báo cáo riêng.")
        else:
            st.caption("Tập kiểm tra lịch sử giữ đơn GPS hợp lệ, tối đa 50 km và tối đa 24 giờ.")
        st.dataframe(metrics, width="stretch", hide_index=True)

    with st.expander("Nguồn số liệu và tải bảng CSV"):
        st.caption(f"Lần chạy {run['run_id']} hoàn tất lúc {run['ended_at']} UTC.")
        st.dataframe(tables["pipeline_run_info"], width="stretch", hide_index=True)
        choice = st.selectbox("Bảng MySQL", list(tables), key="download_table")
        st.download_button("Tải CSV", tables[choice].to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"{choice}.csv", mime="text/csv")


def render_order_lifecycle():
    st.subheader("Tra cứu vòng đời đơn hàng")
    with st.form("dispatch_order_lookup"):
        order_id = st.text_input("Mã đơn hàng").strip()
        st.form_submit_button("Tra cứu")
    if not order_id:
        return
    status, order = load_lifecycle(REPLAY_DIR, order_id)
    if status != "READY":
        message = (
            "Chưa thấy mã đơn này tại mốc replay hiện tại."
            if status == "NOT_FOUND" else "Tra cứu chưa khả dụng. Hãy tải lại sau khi công bố mốc replay."
        )
        st.info(message)
        return

    states = {"OPEN": "Đang giao", "DELIVERED": "Đã giao", "DELIVERY_ONLY": "Thiếu lần nhận",
              "INVALID_TIMELINE": "Thứ tự sự kiện không hợp lệ"}
    st.write(f"**Đơn {order_id}** · {states.get(order['status'], order['status'])}")
    stages = [("Nhận đơn", "accept_ts"), ("Ghi dự đoán", "issued_at"),
              ("Giao đơn", "delivery_ts"), ("Đối soát", "evaluated_at")]
    timeline = [{"Mốc": label, "Giờ Yantai": pd.Timestamp(order[column]).strftime("%H:%M:%S %d/%m/%Y")}
                for label, column in stages if order[column]]
    st.table(pd.DataFrame(timeline))
    if order["issued_at"]:
        st.write(
            f"ETA P50 **{duration(order['p50_minutes'])}** · Khoảng 80% "
            f"**{duration(order['lower_80_minutes'])} – {duration(order['upper_80_minutes'])}** · "
            f"Hạn P90 **{duration(order['promise_p90_minutes'])}** từ lúc nhận"
        )
    else:
        st.caption("Đơn này chưa có dự đoán tại các mốc đã công bố.")
    if order["evaluated_at"]:
        st.write(f"Thời lượng thực tế **{duration(order['actual_minutes'])}** · "
                 f"Sai số tuyệt đối **{duration(order['absolute_error_minutes'])}**")
    elif order["issued_at"]:
        st.caption("Chưa có kết quả giao hợp lệ để đối chiếu với dự đoán.")


def render_dispatch():
    st.title("Điều phối mô phỏng")
    status, snapshot = load_dispatch(REPLAY_DIR)
    if status != "READY":
        messages = {
            "EMPTY": "Chưa có danh sách. Hoàn tất replay và công bố danh sách cho ca.",
            "RUNNING": "Batch replay đang ghi dở. Chạy tiếp batch trước khi xem danh sách.",
            "STALE": "Danh sách thuộc mốc replay cũ. Công bố lại cho mốc hiện tại.",
            "INVALID": "Tệp điều phối chưa đọc được. Kiểm tra kết quả của lệnh công bố.",
        }
        st.info(messages[status])
        return

    as_of = pd.Timestamp(snapshot["as_of"])
    st.caption(f"Dữ liệu LaDe-D trước {as_of:%H:%M %d/%m/%Y} · giờ Yantai")
    open_card, eligible_card, review_card = st.columns(3)
    open_card.metric("Đơn còn mở", number(snapshot["open_orders"]))
    eligible_card.metric("Đơn đủ điều kiện", number(snapshot["eligible_orders"]))
    review_card.metric("Đề xuất theo dõi", number(snapshot["selected_orders"]))
    st.write(
        f"{number(snapshot['overdue_orders'])} đơn đã qua mốc, "
        f"{number(snapshot['unscored_orders'])} đơn chưa có điểm và "
        f"{number(snapshot['above_deadline_p90'])} đơn đủ điều kiện có hạn P90 vượt mốc."
    )
    st.caption(
        f"Mốc mô phỏng là {duration(snapshot['deadline_minutes'])} từ lúc nhận. "
        "Xếp đơn theo hạn P90 dài nhất trước. "
        f"Chọn tối đa 20% làm tròn lên và không quá {number(snapshot['capacity'])} lượt của ca."
    )
    if not snapshot["rows"]:
        st.info("Ca này chưa có đơn được đề xuất theo dõi.")
    else:
        rows = pd.DataFrame(snapshot["rows"])
        rows["accept_ts"] = pd.to_datetime(rows.accept_ts).dt.strftime("%H:%M %d/%m")
        st.dataframe(rows, hide_index=True, width="stretch",
                     column_config={"order_id": "Đơn", "region_id": "Vùng", "courier_id": "Shipper",
                                    "accept_ts": "Lúc nhận", "minutes_to_deadline": "Phút còn tới mốc",
                                    "p50_minutes": "P50 (phút)", "lower_80_minutes": "Cận dưới 80% (phút)",
                                    "upper_80_minutes": "Cận trên 80% (phút)", "promise_p90_minutes": "Hạn P90 (phút)",
                                    "late_risk": "P90 vượt mốc"})

    evaluation = snapshot.get("evaluation")
    if evaluation is not None:
        st.subheader("Đối soát sau giao")
        st.write(
            f"Đã ghi {number(evaluation['logged'])} dự đoán. "
            f"Đã đối soát {number(evaluation['evaluated'])}, chờ giao {number(evaluation['pending_delivery'])}, "
            f"đã đóng chưa đối soát {number(evaluation['closed_without_evaluation'])}."
        )
        if evaluation["evaluated"]:
            mae, coverage, promise = st.columns(3)
            mae.metric("MAE P50", duration(evaluation["mae_minutes"]))
            coverage.metric("Nằm trong khoảng 80%", percent(100 * evaluation["coverage_80"]))
            promise.metric("Trong hạn P90", percent(100 * evaluation["met_p90"]))
    render_order_lifecycle()


def main():
    st.set_page_config(page_title="Giao hàng ở Yantai", layout="wide", initial_sidebar_state="expanded")
    st.markdown(STYLE, unsafe_allow_html=True)
    with st.sidebar:
        st.caption("LADE-D")
        st.markdown("### Giao hàng ở Yantai")
        page = st.radio("Trang", ["Phân tích lịch sử", "Điều phối mô phỏng"], key="view")
        st.button("Làm mới dữ liệu", width="stretch")

    if page == "Điều phối mô phỏng":
        render_dispatch()
        return

    try:
        status, run, tables = read_serving()
    except SQLAlchemyError:
        status, run, tables = "UNAVAILABLE", None, {}
    if status != "COMPLETED":
        hero()
        messages = {
            "EMPTY": "Chưa có lần chạy Prefect được ghi nhận.",
            "RUNNING": "Pipeline đang xử lý. Làm mới khi lần chạy hoàn tất.",
            "FAILED": "Lần chạy gần nhất thất bại. Xem bước cuối trong Prefect.",
            "INTERRUPTED": "Lần chạy gần nhất bị gián đoạn. Cần một lần chạy Prefect hoàn tất để công bố số liệu.",
            "INCOMPLETE": "Dữ liệu serving thiếu bảng hoặc có mã lần chạy khác nhau.",
            "CHANGED": "Trạng thái pipeline vừa thay đổi. Bấm làm mới để đọc lại.",
            "UNAVAILABLE": "Hiện chưa kết nối được MySQL.",
        }
        st.warning(messages.get(status, "Trạng thái lần chạy chưa xác định."))
        if run:
            st.caption(f"Lần chạy {run['run_id']} · {run['stage']}")
        return

    with st.sidebar:
        st.markdown(
            '<nav class="report-nav" aria-label="Mạch phân tích">'
            '<a href="#van-hanh">Quy mô và thời gian giao</a>'
            '<a href="#diem-tap-trung">Khu vực cần kiểm tra</a>'
            '<a href="#eta">ETA lúc nhận</a>'
            '<a href="#doi-chieu">Đối chiếu và dữ liệu</a>'
            '</nav>', unsafe_allow_html=True,
        )

    daily = tables["agg_region_daily"]
    dates = pd.to_datetime(daily.order_date)
    hero(date_range(dates.min(), dates.max()))
    summary = tables["agg_overview"].iloc[0]
    threshold = tables["pipeline_run_info"].iloc[0].get("late_threshold_min")
    weekly = insights.weekly_activity(daily)
    render_overview(summary, weekly, threshold)
    render_locations(tables, summary)
    render_predictions(tables)
    render_methods(tables, run)


if __name__ == "__main__":
    main()
