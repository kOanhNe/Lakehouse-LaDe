"""Dashboard TLCN. Đọc một lượt MySQL đã hoàn tất."""
import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError

import insights
from serving import LATEST_RUN_SQL, load_snapshot

TEAL = "#007c78"
ORANGE = "#c45224"
BLUE = "#3c6395"
st.set_page_config(page_title="Yên Đài · Giao hàng chặng cuối", layout="wide")
st.markdown("""<style>
.block-container {max-width:1320px;padding-top:3.6rem}
[data-testid="stMetricValue"] {font-weight:600;font-size:1.85rem}
[data-testid="stMetricLabel"] p {font-size:1rem}
[data-testid="stMetric"] {border-top:3px solid #16867e;padding:12px 4px}
div[data-baseweb="tab-list"] {gap:1.7rem}
</style>""", unsafe_allow_html=True)

DB_URL = URL.create("mysql+pymysql", username=os.getenv("MYSQL_USER", "delivery"),
                    password=os.environ["MYSQL_PASSWORD"], host=os.getenv("MYSQL_HOST", "mysql"),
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


def plot(fig, height=310):
    fig.update_layout(height=height, margin=dict(t=15, l=8, r=10, b=8),
                      legend=dict(orientation="h", title=None, y=1.15), hovermode="x unified")
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


def cards(pairs):
    for column, (label, value) in zip(st.columns(len(pairs)), pairs):
        column.metric(label, value)


def group_table(rows, key, label):
    data = rows[[key, "total_orders", "median_delivery_minutes", "over_threshold", "late_rate"]].copy()
    data["late_rate"] = (100 * data.late_rate).round(2)
    data.columns = [label, "Đơn nhận", "Trung vị (phút)", "Vượt ngưỡng", "Tỷ lệ (%)"]
    st.dataframe(data, hide_index=True, width="stretch")


def choose_region(name, options, default):
    options = sorted(options)
    return st.selectbox(name, options, index=options.index(default) if default in options else 0)


def overview(tables, total):
    daily = tables["agg_daily_balance"].sort_values("date_key")
    st.subheader("Cân đối đơn theo ngày")
    choices = pd.to_datetime(daily.full_date).dt.date.to_list()
    reference = pd.Timestamp("2022-09-13").date()
    day = st.selectbox("Ngày quan sát tại Yên Đài", choices, format_func=lambda x: x.strftime("%d/%m/%Y"),
                       index=choices.index(reference) if reference in choices else 0, width=260)
    row = daily.iloc[choices.index(day)]
    cards([("Chờ đầu ngày", number(row.opening)), ("Nhận trong ngày", number(row.accepted)),
           ("Giao trong ngày", number(row.delivered)), ("Chờ cuối ngày", number(row.closing))])
    st.write(f"**{number(row.opening)} + {number(row.accepted)} − {number(row.delivered)} "
             f"= {number(row.closing)} đơn.** Số giao tính cả đơn nhận từ những ngày trước.")
    st.caption("Dựng lại từ các đơn có thời lượng dương. Dữ liệu thiếu sự kiện hủy và có thể thiếu đơn chưa ghi nhận giao.")
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Số đơn theo tuần nhận")
        weekly = insights.weekly_activity(tables["agg_region_daily"])
        plot(px.bar(weekly, x="week", y="total_orders", color_discrete_sequence=[TEAL],
                    labels={"week": "Tuần bắt đầu vào thứ Hai", "total_orders": "Đơn nhận"}))
    with right:
        st.subheader("Phân bố thời lượng")
        dist = tables["agg_duration"].sort_values("bucket")
        labels = ["≤60", "60–120", "120–240", "240–360", "360–480", "480–720", "720–1440", ">1440"]
        plot(px.bar(dist, y=dist.bucket.map(dict(enumerate(labels, 1))), x="total_orders", orientation="h",
                    color_discrete_sequence=[BLUE], labels={"total_orders": "Đơn", "y": "Phút"})
             .update_yaxes(autorange="reversed", type="category", title="Phút"))
        st.caption("Mỗi khoảng mở ở cận dưới, đóng ở cận trên.")
    st.caption(f"Trung vị {number(total.median_delivery_minutes)} phút · P90 toàn kỳ "
               f"{number(total.p90_delivery_minutes)} phút · {number(total.couriers)} shipper.")


def areas(tables):
    rows = tables["agg_region_summary"]
    ranked = insights.rank_late_orders(rows, "region_id")
    volume, rate = ranked.iloc[0], rows.loc[rows.late_rate.idxmax()]
    st.subheader("Rà soát theo vùng của đơn")
    st.write(f"Vùng **{number(volume.region_id)}** có nhiều đơn vượt nhất ({number(volume.over_threshold)}). "
             f"Vùng **{number(rate.region_id)}** có tỷ lệ cao nhất "
             f"({number(rate.over_threshold)}/{number(rate.total_orders)} đơn, {number(rate.late_rate * 100, 2)}%).")
    a, b = st.columns(2)
    for col, field, label, color in [(a, "over_threshold", "Số đơn vượt ngưỡng", TEAL),
                                     (b, "late_rate", "Tỷ lệ vượt ngưỡng", ORANGE)]:
        with col:
            ordered = rows.sort_values(field, ascending=False)
            fig = px.bar(ordered, x=ordered.region_id.astype(str), y=field, color_discrete_sequence=[color],
                         labels={field: label}, hover_data=["total_orders"])
            if field == "late_rate":
                fig.update_yaxes(tickformat=".0%")
            plot(fig.update_xaxes(type="category", title="Vùng"))
    region = choose_region("Xem theo tuần nhận", rows.region_id.unique(), 146)
    daily = tables["agg_region_daily"]
    weekly = insights.weekly_activity(daily[daily.region_id.eq(region)])
    plot(px.line(weekly, x="week", y="late_rate", markers=True, color_discrete_sequence=[ORANGE],
                 labels={"week": "Tuần nhận", "late_rate": "Tỷ lệ vượt"}, hover_data=["total_orders"])
         .update_yaxes(tickformat=".0%"), 245)
    group_table(ranked, "region_id", "Vùng")


def hours(tables):
    st.subheader("Khung giờ nào cần rà soát?")
    data = tables["agg_region_hourly"]
    region = st.selectbox("Phạm vi theo vùng của đơn", ["Toàn thành phố", *sorted(data.region_id.unique())])
    rows = (tables["agg_hourly"] if isinstance(region, str) else data[data.region_id == region]).sort_values("accept_hour")
    peak, ratio = rows.loc[rows.over_threshold.idxmax()], rows.loc[rows.late_rate.idxmax()]
    st.write(f"**{int(peak.accept_hour):02d} giờ** có nhiều đơn vượt nhất ({number(peak.over_threshold)}). "
             f"**{int(ratio.accept_hour):02d} giờ** có tỷ lệ cao nhất "
             f"({number(ratio.late_rate * 100, 2)}% trên {number(ratio.total_orders)} đơn).")
    a, b = st.columns(2)
    with a:
        plot(px.bar(rows, x="accept_hour", y="over_threshold", color_discrete_sequence=[TEAL],
                    labels={"accept_hour": "Giờ nhận", "over_threshold": "Đơn vượt"}, hover_data=["total_orders"]))
    with b:
        plot(px.line(rows, x="accept_hour", y="late_rate", markers=True, color_discrete_sequence=[ORANGE],
                     labels={"accept_hour": "Giờ nhận", "late_rate": "Tỷ lệ vượt"}).update_yaxes(tickformat=".0%"))
    st.caption("Đối chiếu 06 giờ và 10 giờ theo vùng. Khác biệt về số đơn và nhân sự có thể ảnh hưởng kết quả.")
    group_table(rows, "accept_hour", "Giờ nhận")


def sensitivity(tables):
    st.subheader("Ảnh hưởng của nhóm trên 24 giờ")
    data = tables["agg_sensitivity"].set_index("cohort")
    full, short = data.loc["all"], data.loc["up_to_24h"]
    long_count = full.total_orders - short.total_orders
    cards([("Giao khác ngày", number(full.cross_day)), ("Trên 24 giờ", number(long_count)),
           ("Qua ngày, tối đa 24 giờ", number(short.cross_day))])
    detail = data[["total_orders", "mean_min", "median_min", "p90_min", "over_threshold"]].copy()
    detail.columns = ["Đơn", "Trung bình (phút)", "Trung vị", "P90", "Vượt ngưỡng"]
    st.dataframe(detail.rename(index={"all": "Toàn bộ", "up_to_24h": "Tối đa 24 giờ"}).round(2), width="stretch")
    rows = tables["agg_region_summary"]
    area = choose_region("So sánh trong vùng", rows.region_id.unique(), 146)
    row = rows.loc[rows.region_id.eq(area)].iloc[0]
    st.write(f"Vùng {area} có **{number(row.over_24h)}/{number(row.total_orders)} đơn** trên 24 giờ. "
             f"Nếu tách nhóm này, trung vị thay đổi từ **{number(row.median_delivery_minutes, 1)}** "
             f"thành **{number(row.median_up_to_24h, 1)} phút**.")
    st.info("Silver giữ các đơn này và gắn cờ. Cần lịch ca, tuyến thực tế hoặc nhật ký quét để kiểm tra nguyên nhân.")


def couriers(tables):
    row = tables["agg_scd2"].iloc[0]
    st.subheader("Lịch sử vùng chính của shipper")
    cards([("Shipper", number(row.couriers)), ("Phiên bản SCD2", number(row.versions)),
           ("Đơn đổi vùng nếu dùng bản mới nhất", number(row.reassigned))])
    st.write(f"Có **{number(row.order_vs_history)} đơn** có vùng giao khác vùng chính của shipper ngày nhận. "
             "Vùng chính xác định theo số đơn nhận, khi hòa chọn mã nhỏ hơn.")
    rows = tables["agg_courier_performance"]
    region = choose_region("Vùng chính của shipper trong cả kỳ", rows.main_region_id.unique(), 111)
    st.caption("Bảng dưới tính trên mọi đơn của mỗi shipper, kể cả đơn ở vùng khác.")
    group_table(rows[rows.main_region_id.eq(region)].sort_values("total_orders", ascending=False), "courier_id", "Shipper")


def eta(tables):
    st.subheader("Protocol B · Dự đoán lúc nhận đơn")
    scores = insights.point_score_window(tables["eta_safe_metrics"]).sort_values("seed")
    row = scores.iloc[0]
    st.write(f"Chấm lượt nhận từ {row.score_start} đến trước {row.score_end_exclusive}. "
             "Chọn tối đa **12 đơn có thời lượng dương cho mỗi shipper mỗi ngày**. Điều kiện này chỉ biết sau giao.")
    cards([("Đơn mỗi seed", number(row.n)), ("Số seed", number(len(scores))),
           ("MAE trung bình (phút)", number(scores.mae.mean(), 2))])
    st.dataframe(scores[["seed", "n", "mae", "rmse", "acc30_pct"]].round(2), hide_index=True, width="stretch")
    st.caption("Protocol B đọc Bronze bằng Spark rồi huấn luyện với pandas và LightGBM. "
               "Bảng 4.8 dùng tập ứng viên riêng từ CSV và hồi quy NumPy 21 đặc trưng. "
               "Xem notebook 06 để đối chiếu ba phương pháp trên cùng mã đơn.")
    with st.expander("Spark MLlib · Tập chấm từ Fact"):
        st.write("Tám biến số và hai biến phân loại. Hồi quy này dùng tập chấm và đặc trưng khác Bảng 4.8.")
        st.dataframe(insights.spark_baseline_metrics(tables["ml_metrics"]), hide_index=True)
        st.dataframe(tables["agg_region_error"].sort_values("region_id"), hide_index=True)


def main():
    st.title("Giao hàng chặng cuối tại Yên Đài")
    st.button("Đọc lại dữ liệu")
    try:
        status, run, tables = read_serving()
    except SQLAlchemyError:
        st.error("Chưa kết nối được MySQL. Kiểm tra dịch vụ và cấu hình.")
        return
    if status != "COMPLETED":
        st.warning(f"Chưa có dữ liệu đồng nhất để hiển thị ({status}). Hãy kiểm tra lượt chạy Prefect.")
        return
    info = tables["pipeline_run_info"].iloc[0]
    total = tables["agg_overview"].iloc[0]
    daily = tables["agg_daily_balance"]
    st.caption(f"LaDe-D  /  {daily.full_date.min():%d/%m/%Y} – {daily.full_date.max():%d/%m/%Y}  /  "
               f"{number(total.total_orders)} đơn có thời lượng dương  /  {number(total.regions)} vùng")
    st.write(f"**{number(total.over_threshold)} đơn** vượt ngưỡng theo dõi **{number(info.late_threshold_min)} phút**. "
             "Dữ liệu không có giờ hẹn khách hàng để đánh giá SLA.")
    tabs = st.tabs(["Tổng quan", "Vùng giao", "Giờ nhận", "Trên 24 giờ", "Shipper", "ETA minh họa"])
    with tabs[0]:
        overview(tables, total)
    for tab, section in zip(tabs[1:], [areas, hours, sensitivity, couriers, eta]):
        with tab:
            section(tables)
    st.caption(f"Prefect {run['prefect_run_id']} · MySQL {run['run_id']}")


main()
