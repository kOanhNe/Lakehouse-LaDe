"""Dashboard TLCN. Đọc một lượt MySQL đã hoàn tất."""
import os

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import ProgrammingError, SQLAlchemyError

import insights
import eta_ui
from serving import LATEST_RUN_SQL, load_snapshot

TEAL = "#007c78"
ORANGE = "#c45224"
BLUE = "#3c6395"
st.set_page_config(page_title="Yên Đài · Giao hàng chặng cuối", layout="wide")
st.markdown("""<style>
.block-container {max-width:1220px;padding:3.6rem 2.2rem 3rem}
.brand{color:#007469;font-size:.85rem;letter-spacing:.1em;font-weight:750;margin-bottom:.3rem}
[data-testid="stVerticalBlock"]{gap:.75rem}
[data-testid="stMetric"]{min-width:0}
[data-testid="stBaseButton-primary"]{background:#006c65;border-color:#006c65}
.eta-lane{display:grid;grid-template-columns:9rem 1fr 9rem;align-items:center;gap:1.1rem;padding:.35rem 0}
.eta-lane strong{text-align:right;font-variant-numeric:tabular-nums}
.eta-track{height:7px;background:#dfe7ed;border-radius:5px}
.eta-track div{height:100%;position:relative;border-radius:5px}
.eta-track div:after{content:"";position:absolute;right:-6px;top:-3px;width:13px;height:13px;border-radius:50%;background:currentColor}
@media(max-width:720px){.block-container{padding:3.5rem 1rem}.eta-lane{grid-template-columns:1fr auto;gap:.6rem}.eta-track{grid-column:1/3;grid-row:2}}
[data-testid="stMetricValue"] {font-weight:600;font-size:1.85rem}
[data-testid="stMetricLabel"] p {font-size:1rem}
[data-testid="stMetric"] {border-top:3px solid #16867e;padding:12px 4px}
[data-testid="stCaptionContainer"]{opacity:1!important}
[data-testid="stCaptionContainer"] p{font-size:1rem!important;color:var(--text-color)!important;opacity:1!important}
[data-testid="stTableStyledTable"] :is(th,td) p{font-size:1.1rem!important}
[data-testid="stTableStyledTable"] th p{font-weight:600}
[data-testid="stBaseButton-segmented_controlActive"]{background:#d9f1ed!important;color:#005b53!important;border-color:#007469!important}
[data-testid="stBaseButton-primary"]:hover,[data-testid="stBaseButton-primary"]:focus{background:#005950!important;border-color:#005950!important}
[data-testid="stBaseButton-primary"]:focus-visible{outline:3px solid #93c5fd}
[data-testid="stBaseButton-segmented_control"] p,[data-testid="stBaseButton-segmented_controlActive"] p{font-size:1rem;font-weight:600}
[data-testid="stMetric"]{padding:6px 4px}
[data-testid="stVerticalBlock"] h3{padding-top:.4rem}
</style>""", unsafe_allow_html=True)

@st.cache_resource
def db_engine():
    url = URL.create("mysql+pymysql", username=os.getenv("MYSQL_USER", "delivery"),
                     password=os.getenv("MYSQL_PASSWORD"), host=os.getenv("MYSQL_HOST", "mysql"),
                     port=int(os.getenv("MYSQL_PORT", "3306")), database=os.getenv("MYSQL_DB", "delivery_source"))
    return create_engine(url, connect_args={"connect_timeout": 3}, pool_pre_ping=True, pool_recycle=1800)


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
    st.caption("Bốn số trên theo ngày chọn. Tồn là số đơn còn chờ tại mốc, không cộng tồn nhiều ngày thành số đơn duy nhất. Biểu đồ dưới dùng toàn kỳ.")
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Số đơn theo tuần nhận")
        weekly = insights.weekly_activity(tables["agg_region_daily"])
        plot(px.bar(weekly, x="week", y="total_orders", color_discrete_sequence=[TEAL],
                    labels={"week": "Tuần bắt đầu vào thứ Hai", "total_orders": "Đơn nhận"}))
        peak = weekly.loc[weekly.total_orders.idxmax()]
        st.caption(f"Tuần từ {peak.week:%d/%m} có nhiều lượt nhận nhất · {number(peak.total_orders)} đơn. Tuần biên có thể thiếu ngày.")
    with right:
        st.subheader("Phân bố thời lượng")
        dist = tables["agg_duration"].sort_values("bucket")
        labels = ["≤60", "60–120", "120–240", "240–360", "360–480", "480–720", "720–1440", ">1440"]
        plot(px.bar(dist, y=dist.bucket.map(dict(enumerate(labels, 1))), x="total_orders", orientation="h",
                    color_discrete_sequence=[BLUE], labels={"total_orders": "Đơn", "y": "Phút"})
             .update_yaxes(autorange="reversed", type="category", title="Phút"))
        top = dist.loc[dist.total_orders.idxmax()]
        st.caption(f"Nhóm {labels[int(top.bucket)-1]} phút có nhiều đơn nhất ({number(top.total_orders)}). Mở ở cận dưới, đóng ở cận trên.")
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
    longest = rows.loc[rows.median_delivery_minutes.idxmax()]
    st.caption(f"Toàn kỳ · Vùng {number(longest.region_id)} có trung vị cao nhất, {number(longest.median_delivery_minutes,1)} phút trên {number(longest.total_orders)} đơn.")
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
    st.caption(f"Vùng {region} · {number(weekly.total_orders.sum())} đơn · Đường tuần dùng số vượt chia số nhận từng tuần. Bảng dưới giữ tất cả vùng.")
    group_table(ranked, "region_id", "Vùng")


def hours(tables):
    st.subheader("Khung giờ nào cần rà soát?")
    data = tables["agg_region_hourly"]
    region = st.selectbox("Phạm vi theo vùng của đơn", ["Toàn thành phố", *sorted(data.region_id.unique())])
    rows = (tables["agg_hourly"] if isinstance(region, str) else data[data.region_id == region]).sort_values("accept_hour")
    st.caption(f"Toàn kỳ · {region} · {number(rows.total_orders.sum())} đơn · Mẫu số mỗi tỷ lệ là số nhận trong giờ.")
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
    if not {"all","up_to_24h"}.issubset(data.index):
        st.warning("Thiếu nhóm toàn bộ hoặc nhóm tối đa 24 giờ để đối chiếu.")
        return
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
    cards([("Shipper", number(row.couriers)), ("Phiên bản vùng", number(row.versions)),
           ("Đơn đổi vùng nếu dùng bản mới nhất", number(row.reassigned))])
    st.write(f"Có **{number(row.order_vs_history)} đơn** có vùng giao khác vùng chính của shipper ngày nhận. "
             "Vùng chính xác định theo số đơn nhận, khi hòa chọn mã nhỏ hơn.")
    rows = tables["agg_courier_performance"]
    region = choose_region("Vùng chính của shipper trong cả kỳ", rows.main_region_id.unique(), 111)
    st.caption("Bảng dưới tính trên mọi đơn của mỗi shipper, kể cả đơn ở vùng khác.")
    group_table(rows[rows.main_region_id.eq(region)].sort_values("total_orders", ascending=False), "courier_id", "Shipper")


def eta(tables):
    st.subheader("Protocol B · Dự đoán lúc nhận đơn")
    scores = insights.point_score_window(tables["eta_safe_metrics"])
    if scores.empty:
        st.info("Chưa có Protocol B cho lượt này.")
        spark_results(tables)
        return
    scores = scores.sort_values("seed")
    row = scores.iloc[0]
    st.write(f"Chấm lượt nhận từ {row.score_start} đến trước {row.score_end_exclusive}. "
             "Chọn tối đa **12 đơn có thời lượng dương cho mỗi shipper mỗi ngày**. Điều kiện này chỉ biết sau giao.")
    cards([("Đơn mỗi seed", number(row.n)), ("Số seed", number(len(scores))),
           ("MAE trung bình (phút)", number(scores.mae.mean(), 2))])
    st.caption("MAE và RMSE tính bằng phút. acc30_pct tính theo phần trăm.")
    st.dataframe(scores[["seed", "n", "mae", "rmse", "acc30_pct"]].round(2), hide_index=True, width="stretch")
    st.caption("Protocol B đọc Bronze bằng Spark rồi huấn luyện với pandas và LightGBM. "
               "Bảng 4.8 dùng tập ứng viên riêng từ CSV và hồi quy NumPy 21 đặc trưng. "
               "Xem notebook 06 để đối chiếu ba phương pháp trên cùng mã đơn.")
    spark_results(tables)


def spark_results(tables):
    with st.expander("Spark MLlib · Tập chấm từ Fact"):
        st.write("Tám biến số và hai biến phân loại. Hồi quy này dùng tập chấm và đặc trưng khác Bảng 4.8.")
        st.dataframe(insights.spark_baseline_metrics(tables["ml_metrics"]), hide_index=True)
        st.dataframe(tables["agg_region_error"].sort_values("region_id"), hide_index=True)


def operational(page):
    if not os.getenv("MYSQL_PASSWORD"):
        st.info("Chưa cấu hình MySQL. Dự đoán và đánh giá ngoại tuyến vẫn dùng được khi có bộ ETA.")
        return
    try:
        status, run, tables = read_serving()
    except (SQLAlchemyError, ValueError):
        st.warning("Chưa kết nối được MySQL. Kiểm tra dịch vụ và cấu hình. Dữ liệu ETA được đọc riêng.")
        return
    if status != "COMPLETED":
        st.warning("Chưa có lượt công bố hoàn tất và đồng nhất. Tạm ẩn số liệu vận hành.")
        with st.expander("Trạng thái phục vụ"):
            st.code(str(status))
        return
    info = tables["pipeline_run_info"].iloc[0]
    total = tables["agg_overview"].iloc[0]
    daily = tables["agg_daily_balance"]
    st.caption(f"Yên Đài  ·  Nhận và giao {daily.full_date.min():%d/%m/%Y} – {daily.full_date.max():%d/%m/%Y}  ·  "
               f"{number(total.total_orders)} đơn hợp lệ  ·  {number(total.regions)} vùng  ·  Dữ liệu lịch sử")
    st.write(f"**{number(total.over_threshold)} đơn ({number(100*total.over_threshold/total.total_orders,2)}%)** vượt ngưỡng theo dõi **{number(info.late_threshold_min)} phút**. "
             "Không có giờ hẹn để đánh giá giao đúng hạn.")
    if page == 0:
        overview(tables,total)
        with st.expander("Lakehouse giữ lại những gì?"):
            st.write("Bronze giữ bản ghi nguồn. Silver tách đơn không hợp lệ sang Rejected. "
                     "Fact nối hai ngày nhận và giao với lịch sử vùng. Báo cáo chỉ mở khi mã công bố đồng nhất.")
            st.write("Các chỉ số trên dùng đơn có thời lượng dương. Bảng phục vụ không cung cấp trực tiếp tổng số dòng bị loại.")
    elif page == 1:
        choice = st.radio("Góc nhìn",["Vùng giao","Giờ nhận","Trên 24 giờ","Shipper"], horizontal=True,
                          label_visibility="collapsed")
        {"Vùng giao":areas,"Giờ nhận":hours,"Trên 24 giờ":sensitivity,"Shipper":couriers}[choice](tables)
    else:
        eta(tables)
    with st.expander("Kiểm tra lượt công bố"):
        st.write(f"{status} · Kết thúc {run['ended_at']} · Chỉ đọc các bảng cùng mã của lượt mới nhất.")
        st.code(f"Prefect {run['prefect_run_id']}\nMySQL {run['run_id']}")
        st.button("Đọc lại dữ liệu")


def main():
    st.markdown('<div class="brand">LADE &nbsp; / &nbsp; YÊN ĐÀI &nbsp; &nbsp; · &nbsp; &nbsp; GIAO HÀNG CHẶNG CUỐI</div>',unsafe_allow_html=True)
    pages = ["01  Tổng quan giao hàng","02  Phân tích vận hành","03  Dự đoán giao hàng","04  Đánh giá mô hình"]
    nav = st.segmented_control("Chức năng",pages,default=pages[2],width="stretch",label_visibility="collapsed")
    if nav is not None:
        st.session_state.current_page = pages.index(nav)
    page = st.session_state.get("current_page", 2)
    if page in (2,3):
        eta_ui.offline(page==3)
        if page==2:
            return
    try:
        if page==3:
            with st.expander("Đối soát kỹ thuật · Protocol B và Spark trên tập khác",expanded=False):
                operational(page)
        else:
            operational(page)
    except Exception:
        st.warning("Bảng phục vụ thiếu trường hoặc không đọc được. Kiểm tra dữ liệu của lượt công bố.")


main()
