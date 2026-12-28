"""Read one validated immutable publication per render."""
import pandas as pd
import plotly.express as px
import streamlit as st
from dashboard import insights, eta_delta as eta_ui
from dashboard import delta_reader as dr
from dashboard.insights import number

TEAL = "#007c78"
ORANGE = "#c45224"
BLUE = "#3c6395"
STYLE = """<style>
.block-container {max-width:1240px;padding:2.9rem 2rem 3rem}
.brand {color:#08776e;font-size:.85rem;letter-spacing:.1em;font-weight:750}
[data-testid="stVerticalBlock"]{gap:.58rem}
[data-testid="stMetric"]{min-width:0;border-top:3px solid #16867e;padding:8px 2px 2px}
[data-testid="stMetricValue"]{font-weight:650;font-size:clamp(1.25rem,2vw,1.8rem)}
[data-testid="stMetricLabel"] p{font-size:.98rem}
[data-testid="stCaptionContainer"] p{font-size:.94rem!important;opacity:1!important;color:var(--text-color)!important}
[data-testid="stBaseButton-primary"]{background:#006c65;border-color:#006c65}
[data-testid="stBaseButton-primary"]:hover{background:#005950;border-color:#005950}
[data-testid="stButtonGroup"] button {min-height:2.7rem;font-weight:600}
[data-testid="stButtonGroup"] button[kind="segmented_controlActive"] {background:#e2f4ef;color:#005b53;border-color:#007469}
[data-testid="stVerticalBlock"] h3{padding-top:.4rem}
.eta-lane{display:grid;grid-template-columns:9rem 1fr 8rem;align-items:center;gap:1rem;padding:.36rem 0}
.eta-lane strong{text-align:right;font-variant-numeric:tabular-nums}
.eta-track{height:7px;background:#dce5ec;border-radius:9px}
.eta-track div{height:100%;border-radius:9px;position:relative}
.eta-track div:after{content:"";position:absolute;right:-5px;top:-3px;width:13px;height:13px;background:currentColor;border-radius:50%}
.eta-title{font-weight:700;font-size:1rem}
.eta-clock{font-size:1.7rem;letter-spacing:-.02em;font-weight:680;margin:.18rem 0}
@media(max-width:780px){
.block-container{padding:3.5rem 1rem}
.eta-lane{grid-template-columns:6.8rem 1fr 6.4rem;gap:.6rem;font-size:.83rem}
[data-testid="stButtonGroup"] [role=group]{flex-wrap:wrap}
[data-testid="stButtonGroup"] button{flex:1 0 48%;white-space:normal}
}
</style>"""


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
             f"= {number(row.closing)} đơn.** Số giao bao gồm cả đơn đã nhận từ các ngày trước.")
    st.caption("Bốn số trên tính theo ngày đã chọn. Hai biểu đồ dưới đây tổng hợp toàn kỳ.")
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
    st.caption("Chỉ tính đơn có thời lượng dương. Dữ liệu có thể thiếu đơn hủy hoặc chưa giao. Không cộng số dư của nhiều ngày.")
    st.caption(f"Trung vị {number(total.median_delivery_minutes)} phút · P90 toàn kỳ "
               f"{number(total.p90_delivery_minutes)} phút · {number(total.couriers)} nhân viên giao hàng.")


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
    st.caption("Cần đọc tỷ lệ cùng số đơn nhận để nhận biết giờ có ít quan sát.")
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
    st.subheader("Lịch sử vùng chính của nhân viên giao hàng")
    cards([("Nhân viên", number(row.couriers)), ("Phiên bản vùng", number(row.versions)),
           ("Đơn đổi vùng nếu dùng bản mới nhất", number(row.reassigned))])
    st.write(f"Có **{number(row.order_vs_history)} đơn** có vùng giao khác vùng chính của nhân viên giao hàng ngày nhận. "
             "Vùng chính xác định theo số đơn nhận, khi hòa chọn mã nhỏ hơn.")
    st.caption("Vùng hoạt động được suy ra từ đơn nhận. Dữ liệu không có lịch điều chuyển nhân sự.")
    rows = tables["agg_courier_performance"]
    region = choose_region("Vùng chính của nhân viên giao hàng trong cả kỳ", rows.main_region_id.unique(), 111)
    st.caption("Bảng dưới tính trên mọi đơn của mỗi nhân viên giao hàng, kể cả đơn ở vùng khác.")
    group_table(rows[rows.main_region_id.eq(region)].sort_values("total_orders", ascending=False), "courier_id", "Nhân viên")


def quality(m, frame):
    tables = m["tables"]
    counts = {name: tables[name]["rows"] for name in ("bronze", "silver", "rejected", "fact")}
    st.subheader("Chất lượng dữ liệu và công bố")
    cards([(key.title(), number(count)) for key, count in counts.items()])
    partition = counts["bronze"] == counts["silver"] + counts["rejected"]
    valid = counts["silver"] == counts["fact"] and counts["bronze"] > 0
    if not partition or not valid:
        st.error("Chênh lệch số dòng giữa các tầng.")
        return
    st.write(f"**{number(counts['silver']/counts['bronze']*100, 3)}%** đơn hợp lệ. "
             "Silver giữ đơn qua ngày, đơn trên 24 giờ và đơn thiếu GPS nếu thời lượng dương.")
    rejects = frame("rejected")
    if len(rejects):
        data = rejects.groupby(["reject_reason", "q_zero_duration", "q_negative_duration"]).size().reset_index()
        data.columns = ["Mã lý do", "Bằng 0 phút", "Âm", "Số đơn"]
        st.dataframe(data, hide_index=True)
    st.write(f"**{m['status']}** · Kết thúc {m['ended_at']}")
    st.code(f"Prefect    {m['prefect_run_id']}\nRun        {m['run_id']}\nAttempt    {m['attempt_id']}\nCSV SHA256 {m['source_sha256']}")
    if m["checks"]["passed"]:
        st.success("Đã qua kiểm tra trước công bố. Xem kết quả kiểm tra khóa, chiều và lược đồ bên dưới.")
    with st.expander("Kết quả kiểm tra của pipeline"):
        st.json(m["checks"])
    info = pd.DataFrame([dict(table=k, rows=v["rows"], version=v["version"], uuid=v["id"])
                         for k, v in tables.items()])
    info.columns = ["Bảng", "Dòng", "Phiên bản Delta", "UUID"]
    st.dataframe(info, hide_index=True, width="stretch")
    with st.expander("Thời gian thực thi (giây)"):
        st.json(m["timings"])


def fields(data):
    row = data.iloc[0]
    return pd.DataFrame({"Trường": row.index, "Giá trị": ["—" if pd.isna(v) else str(v) for v in row]})


def lineage(m, frame):
    st.subheader("Truy vết từ đơn hàng đến chỉ số")
    st.caption(f"Nguồn CSV · {m['source_uri']} · Snapshot {m['attempt_id']}")
    mode = st.radio("Hướng truy vết", ["Từ mã đơn", "Từ vùng và ngày nhận"], horizontal=True)
    if mode == "Từ vùng và ngày nhận":
        groups = frame("agg_region_daily")
        area = st.selectbox("Vùng giao", sorted(groups.region_id.unique()))
        daily = groups[groups.region_id.eq(area)]
        day = st.selectbox("Ngày nhận", sorted(daily.order_date.unique()))
        members = insights.group_members(frame("fact"), area, day)
        summary = daily[daily.order_date == day].iloc[0]
        over = members.delivery_minutes.gt(m["threshold"]).sum()
        if len(members) != summary.total_orders or over != summary.over_threshold:
            raise ValueError("KPI membership mismatch")
        st.write(f"Đối chiếu Fact với Gold · **{number(len(members))} đơn**, **{number(over)} vượt ngưỡng**.")
        st.dataframe(members, hide_index=True, height=190)
        identifier = st.selectbox("Chọn đơn từ Fact", members.order_id.astype(str).tolist())
    else:
        default = frame("state").order_id.iloc[0]
        identifier = st.text_input("Nhập order_id", value=str(default), key="trace_id").strip()
    with st.spinner("Đang đối chiếu các khóa trên cùng bản công bố…"):
        trace = insights.trace_order(frame, identifier)
    if not trace:
        st.warning("Không tìm thấy mã đơn trong Bronze.")
        return
    with st.expander("CSV → Bronze · Bản ghi gốc"):
        st.dataframe(fields(trace["bronze"]), hide_index=True)
    if "rejected" in trace:
        invalid = trace["rejected"]
        st.warning(f"Rejected · {invalid.reject_reason.iloc[0]}. Đơn không tham gia Fact và KPI thời lượng.")
        st.dataframe(fields(invalid), hide_index=True)
        return
    order = trace["fact"].iloc[0]
    hist = trace["dim_courier.courier_sk"].iloc[0]
    cards([("Thời lượng (phút)", number(order.delivery_minutes, 1)), ("Vùng giao", str(order.region_id)),
           ("Vùng hoạt động", str(order.courier_region_id)), ("Nhân viên", str(order.courier_id))])
    st.write(f"Phiên bản SCD2 **{hist.courier_sk}** · Hiệu lực từ {hist.effective_date} "
             f"đến trước {hist.end_date}. Vùng suy ra theo số đơn trong ngày.")
    if order.q_accept_gps_invalid:
        st.info("GPS lúc nhận thiếu hoặc không hợp lệ. Đơn vẫn tham gia KPI thời lượng.")
    if order.q_cross_day:
        st.info("Giao khác ngày nhận. Hai ngày sự kiện đóng góp vào hai mốc số dư.")
    with st.expander("Silver → Fact → Dimension"):
        labels = [key for key in trace if key in ("silver", "fact") or key.startswith("dim_")]
        key = st.selectbox("Kiểm tra bản ghi", labels)
        st.dataframe(fields(trace[key]), hide_index=True)
    st.write("**Nhóm KPI của đơn**")
    daily = trace["agg_region_daily"].iloc[0]
    st.caption(f"Vùng {order.region_id} · ngày nhận {order.order_date} · {number(daily.total_orders)} đơn, "
               f"{number(daily.over_threshold)} vượt ngưỡng. Các nhóm liên kết bằng khóa từ Fact.")
    kpi = st.selectbox("Nhóm tổng hợp", [key for key in trace if key.startswith("agg_")])
    st.dataframe(trace[kpi], hide_index=True)
    if trace["state"].empty:
        st.info("Không thuộc tập ứng viên ETA của lần chạy này.")
    else:
        with st.expander("Đặc trưng tại thời điểm nhận"):
            st.dataframe(fields(trace["state"][m["ml"]["features"]]), hide_index=True)
        st.dataframe(trace["predictions"][["configuration", "predicted_minutes", "absolute_error"]].rename(
            columns={"configuration": "Cấu hình", "predicted_minutes": "Dự đoán (phút)",
                     "absolute_error": "Sai số tuyệt đối (phút)"}), hide_index=True)


@st.cache_data(max_entries=36, ttl=300, show_spinner=False)
def cached(digest, name, entry):
    return dr.load(dr.client(), entry)


NAV = {
    "Tổng quan": "01  Tổng quan giao hàng",
    "Phân tích": "02  Phân tích vận hành",
    "Dự đoán": "03  Dự đoán giao hàng",
    "Mô hình": "04  Đánh giá mô hình",
}


def open_tool(name):
    st.session_state.section = None
    st.session_state.tool = name


def navigation():
    brand, quality_link, trace_link = st.columns([6, 1.3, 1.2], vertical_alignment="center")
    brand.markdown('<div class="brand">LADE &nbsp; / &nbsp; YÊN ĐÀI &nbsp; · &nbsp; GIAO HÀNG CHẶNG CUỐI</div>',
                   unsafe_allow_html=True)
    for col, name in [(quality_link, "Chất lượng"), (trace_link, "Truy vết")]:
        col.button(name, on_click=open_tool, args=(name,), width="stretch", type="tertiary")
    st.session_state.setdefault("section", "Tổng quan")
    page = st.segmented_control("Chức năng", list(NAV), key="section", format_func=NAV.get,
                                width="stretch", label_visibility="collapsed")
    return page or st.session_state.get("tool", "Tổng quan")


def main():
    st.set_page_config(page_title="Yên Đài · Giao hàng chặng cuối", layout="wide")
    st.markdown(STYLE, unsafe_allow_html=True)
    page = navigation()
    try:
        m, digest = dr.discover(dr.client())

        def frame(name):
            entry = m["tables"][name]
            if name in ("bronze", "silver", "fact"):
                return dr.load(dr.client(), entry)
            return cached(digest, name, entry)

        if page in ("Tổng quan", "Phân tích"):
            tables = {key: frame(key) for key in dr.AGG}
            total = tables["agg_overview"].iloc[0]
            daily = tables["agg_daily_balance"]
            st.caption(f"Yên Đài · {daily.full_date.min():%d/%m/%Y} – {daily.full_date.max():%d/%m/%Y} · "
                       f"{number(total.total_orders)} đơn hợp lệ · {number(total.regions)} vùng giao")
            st.write(f"**{number(total.over_threshold)} đơn ({number(total.late_rate * 100, 2)}%)** vượt "
                     f"**{number(m['threshold'])} phút**. Không có giờ hẹn để đánh giá giao đúng hạn.")
            if page == "Tổng quan":
                overview(tables, total)
            else:
                options = {"Vùng giao": areas, "Giờ nhận": hours, "Trên 24 giờ": sensitivity, "Nhân viên": couriers}
                view = st.radio("Góc nhìn", list(options), horizontal=True)
                options[view](tables)
        else:
            {"Chất lượng": quality, "Truy vết": lineage, "Mô hình": eta_ui.evaluation,
             "Dự đoán": eta_ui.predict}[page](m, frame)
        st.divider()
        st.caption(f"MinIO · Delta Lake · {m['status']} · Lượt {m['run_id']} · {m['ended_at']}")
    except Exception as exc:
        if getattr(exc, "response", {}).get("Error", {}).get("Code") == "NoSuchKey":
            st.info("Chưa đọc được bản công bố. Nếu đây là máy mới, hãy chạy batch và đợi PUBLISHED rồi tải lại trang.")
            st.code("docker compose run --rm --no-deps batch")
            return
        print("Snapshot unavailable", type(exc).__name__, flush=True)
        st.error("Không thể đọc đầy đủ bản công bố. Kiểm tra MinIO, quyền đọc và kết quả kiểm thử pipeline.")
