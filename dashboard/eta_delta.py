"""Historical evaluation and actual inference from the same versioned experiment."""
import random
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard import delta_reader as dr
from dashboard.insights import clock, number, paired_errors, same_cohort, select_order
from eta.artifacts import infer

METHODS = {"median": "Historical Median", "linear": "Linear Regression", "forest": "Random Forest",
           "lightgbm": "LightGBM · L2", "quantile_raw": "LightGBM · P50 gốc",
           "quantile": "LightGBM · phân vị"}


BLUE, TEAL, ORANGE = "#3658a0", "#007469", "#bc511f"
PAIR = [("median", "Trung vị nhóm", BLUE), ("quantile", "LightGBM", TEAL)]


def describe(m):
    ml = m["ml"]
    with st.expander("Phiên bản mô hình và cửa sổ thời gian"):
        st.caption(f"{ml['settings']['version']} · {ml['experiment_id']} · seed {ml['seed']} · "
               f"Chọn theo tập xác thực · {METHODS[ml['winner']]}")
        st.json(ml["windows"])
        st.dataframe(pd.DataFrame(m["models"].items(), columns=["Tệp", "SHA-256"]), hide_index=True)


def chart(fig):
    fig.update_layout(margin=dict(t=5, b=5, l=6, r=6), height=300, legend_title_text="")
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


def ablation(score):
    # This is a separate historical F3 experiment, never a live Delta table.
    path = Path(__file__).resolve().parents[1] / "docs/results/eta/v3-ablation.csv"
    if score.fold != "F3" or not path.is_file():
        return
    data = pd.read_csv(path)
    fields = ["mae", "acc30_pct", "acc60_pct", "rmse", "medae"]
    if (data.features.tolist() != [4, 6, 21] or not data.n.eq(score.n).all()
            or not np.allclose(data.iloc[-1][fields], score[fields].astype(float), atol=1e-7, rtol=0)):
        st.info("Thí nghiệm 4, 6 và 21 biến có kết quả khác lượt đang xem nên được ẩn.")
        return
    st.subheader("Thêm đặc trưng có giúp giảm sai số?")
    data["Bộ biến"] = data.features.astype(str) + " biến"
    left, right = st.columns([3, 2], vertical_alignment="center")
    with left:
        fig = px.bar(data, x="Bộ biến", y="mae", text=data.mae.map(lambda v: number(v, 2)),
                     labels={"mae": "MAE (phút)"}, color_discrete_sequence=[TEAL])
        chart(fig.update_traces(textposition="inside", textfont_size=16).update_xaxes(title=None))
    with right:
        st.write("**Sai số càng thấp càng tốt.**")
        st.dataframe(pd.DataFrame({"Bộ biến": data["Bộ biến"],
                               "Lệch ≤ 30 phút": data.acc30_pct.map(lambda v: number(v, 2) + "%")}),
                 hide_index=True)
        st.caption("Thí nghiệm F3 đã lưu riêng trên cùng tập phát triển. So sánh ba bộ đầu vào của LightGBM.")


def error_groups(errors):
    st.subheader("Giao khác ngày có luôn kéo dài hơn 24 giờ?")
    crossed = errors.overnight
    long = errors.actual.gt(1440)
    groups = [("Giao khác ngày nhận", crossed), ("Trên 24 giờ", long),
              ("Khác ngày và tối đa 24 giờ", crossed & ~long)]
    st.dataframe(pd.DataFrame([
        [label, number(mask.sum()), number(errors.loc[mask, "quantile"].mean(), 2)]
        for label, mask in groups
    ], columns=["Nhóm đơn", "Số đơn", "MAE LightGBM (phút)"]), hide_index=True)
    st.caption("Hai dòng cuối chia nhỏ dòng đầu. Ngày giao và thời lượng thực chỉ dùng để phân tích sau khi giao.")
    st.subheader("Nhóm đơn nào khó dự đoán?")
    axes = {
        "Vùng giao": errors.region, "Giờ nhận": errors.hour,
        "Đơn chờ": pd.cut(errors.pending, [-1, 0, 5, 10, 20, 50, np.inf],
                          labels=["0", "1–5", "6–10", "11–20", "21–50", ">50"]),
        "Thời lượng thật": pd.cut(errors.actual, [0, 30, 120, 240, 485, 1440, np.inf],
                                  labels=["≤30", "31–120", "121–240", "241–485", "486–1440", ">1440"]),
        "Ngày giao": crossed.map({True: "Qua ngày", False: "Cùng ngày"}),
    }
    axis = st.selectbox("Phân tích theo", list(axes))
    rows = []
    for label, part in errors.groupby(axes[axis], observed=True, dropna=False):
        rows.append([str(label), len(part), part["median"].mean(), part["quantile"].mean(),
                     part["median"].le(30).mean() * 100, part["quantile"].le(30).mean() * 100])
    worst = max(rows, key=lambda r: r[3])
    st.write(f"**{axis} · {worst[0]}** có sai số LightGBM trung bình cao nhất, **{number(worst[3], 2)} phút** "
             f"trên {number(worst[1])} đơn. Trung vị nhóm lệch {number(worst[2], 2)} phút.")
    st.dataframe(pd.DataFrame(rows, columns=["Nhóm", "Đơn", "MAE trung vị (phút)", "MAE LightGBM (phút)",
                                             "Trung vị ±30 (%)", "LightGBM ±30 (%)"]).round(2),
                 hide_index=True, width="stretch")


def evaluation(m, frame):
    st.subheader("Hai cách dự đoán lệch bao nhiêu phút?")
    metrics = frame("metrics")
    rows = same_cohort(metrics, frame("predictions"), m["ml"]["experiment_id"])
    dates = pd.to_datetime(rows.accept_ts)
    st.caption(f"Yên Đài · {dates.min():%d/%m/%Y} – {dates.max():%d/%m/%Y} · "
               f"{number(metrics.n.iloc[0])} đơn có thời lượng dương · Cùng tập đơn cho cả hai phương pháp.")
    scores = metrics.set_index("configuration")
    for col, (key, label, color) in zip(st.columns(2), PAIR):
        score = scores.loc[key]
        with col.container(border=True):
            st.markdown(f'<span class="eta-title" style="color:{color}">{label}</span>', unsafe_allow_html=True)
            st.metric("Sai số tuyệt đối trung bình", number(score.mae, 2) + " phút")
            st.write(f"**{number(score.acc30_pct, 2)}%** dự đoán lệch tối đa 30 phút")
    gap = scores.at["median", "mae"] - scores.at["quantile", "mae"]
    direction = "thấp hơn" if gap > 0 else "cao hơn"
    if gap:
        st.write(f"Sai số trung bình của LightGBM {direction} trung vị nhóm **{number(abs(gap), 2)} phút**.")
    st.caption("Đánh giá trên dữ liệu lịch sử dùng để phát triển mô hình. Chưa kiểm tra trên tập độc lập. "
               "Sai số dự đoán không đo tỷ lệ giao đúng hẹn.")
    ablation(scores.loc["quantile"])
    error_groups(paired_errors(rows, frame("state")))
    st.subheader("Chi tiết mô hình")
    describe(m)
    table = metrics.assign(model=metrics.configuration.map(METHODS), mib=metrics.model_bytes / 2**20)
    left, right = st.columns(2)
    for col, fields, label in [(left, ["mae", "rmse"], "Sai số (phút)"),
                               (right, ["acc30_pct", "acc60_pct"], "Tỷ lệ trong biên (%)")]:
        with col:
            data = table.melt(id_vars="model", value_vars=fields, var_name="Chỉ số", value_name=label)
            data["Chỉ số"] = data["Chỉ số"].map({"mae": "MAE", "rmse": "RMSE",
                                                 "acc30_pct": "ACC@30", "acc60_pct": "ACC@60"})
            chart(px.bar(data, x=label, y="model", color="Chỉ số", orientation="h", barmode="group",
                         labels={"model": ""}, color_discrete_sequence=["#007c78", "#c45224"]))
    shown = table[["model", "mae", "rmse", "medae", "acc30_pct", "acc60_pct", "train_s", "infer_s", "mib"]].copy()
    shown.columns = ["Cấu hình", "MAE", "RMSE", "MedAE", "ACC@30 (%)", "ACC@60 (%)",
                     "Huấn luyện (s)", "Suy luận (s)", "MiB"]
    st.dataframe(shown.round(4), hide_index=True, width="stretch")
    st.caption("Sai số theo phút. Thời gian suy luận tính trên toàn bộ ứng viên của lượt chạy. "
               "Dự báo phân vị lấy giá trị giữa sau khi chặn âm và sắp thứ tự.")
    choices = table.configuration.tolist()
    key = st.selectbox("Xem chi tiết", choices, index=choices.index(m["ml"]["winner"]), format_func=METHODS.get)
    subset = rows[rows.configuration.eq(key)]
    a, b = st.columns(2)
    with a:
        chart(px.scatter(subset, x="actual_minutes", y="predicted_minutes", opacity=.32, hover_name="order_id",
                         labels={"actual_minutes": "Thực tế (phút)", "predicted_minutes": "Dự đoán (phút)"},
                         color_discrete_sequence=["#007c78"]))
    with b:
        chart(px.histogram(subset, x="absolute_error", nbins=60, color_discrete_sequence=["#3c6395"],
                           labels={"absolute_error": "Sai số tuyệt đối (phút)"}).update_yaxes(title="Đơn"))
    effects = frame("importance")
    rank = effects.loc[effects.configuration.eq(key)].nlargest(10, "importance").sort_values("importance")
    if not rank.empty:
        label = "Giảm độ hỗn tạp" if key == "forest" else "Tổng gain"
        chart(px.bar(rank, y="feature", x="importance", orientation="h", color_discrete_sequence=["#007c78"],
                     labels={"feature": "", "importance": label}))
        st.caption("Với LightGBM phân vị, gain chỉ mô tả bộ cây P50 trước khi sắp thứ tự. "
                   "Không suy ra quan hệ nhân quả hoặc so sánh trực tiếp hai thang đo.")


def recompute(m, state):
    """Pass only approved acceptance features to the model. Never pass evaluation labels."""
    with tempfile.TemporaryDirectory() as work:
        dr.download_models(dr.client(), m, Path(work))
        return infer(Path(work), state.loc[:, m["ml"]["features"]]).iloc[0]


def timeline(start, baseline, prediction, actual=None):
    items = [("Nhận đơn", 0, "#546579"), ('Trung vị nhóm', baseline, BLUE), ('LightGBM', prediction, TEAL)]
    if actual is not None:
        items.append(("Giao thực tế", actual, ORANGE))
    end = max(1, *(x for _,x,_ in items))
    rows = "".join(f'<div class="eta-lane"><b style="color:{color}">{name}</b>'
                   f'<div class="eta-track"><div style="width:{100*x/end:.7f}%;background:{color};color:{color}"></div></div>'
                   f'<strong>{clock(start,x)}</strong></div>' for name,x,color in items)
    st.markdown(f'<div class="eta-scale">{rows}</div>', unsafe_allow_html=True)
    note = " · Đã đổi thang để chứa giờ giao thực tế." if actual is not None and actual > max(baseline,prediction) else ""
    st.caption(f"Cùng thang từ lúc nhận đến {number(end,2)} phút · Giờ Yên Đài làm tròn đến phút{note}")


def change_order(identifier):
    st.session_state.predict_id = identifier
    reset_result()


def reset_result():
    st.session_state.pop("inference", None)
    st.session_state.revealed = False


def choose_order(m, orders):
    valid = orders.loc[orders.configuration.eq("quantile") & orders.evaluation_eligible.eq(True)]
    ids = valid.order_id.astype(str).tolist()
    available = set(orders.order_id.astype(str))
    if st.session_state.get("publication") != m["run_id"] or "predict_id" not in st.session_state:
        st.session_state.publication = m["run_id"]
        change_order("1213589" if "1213589" in available else ids[0])
    dates = pd.to_datetime(valid.accept_ts)
    st.caption(f"Yên Đài · {number(len(ids))} đơn lịch sử có nhãn · {dates.min():%d/%m} – "
               f"{dates.max():%d/%m/%Y} · Chọn một đơn để so sánh hai dự đoán.")
    search, find, shuffle, examples = st.columns([2, 1.2, 1.5, 3])
    identifier = search.text_input("Mã đơn", key="predict_id", on_change=reset_result,
                                   placeholder="Nhập mã đơn", label_visibility="collapsed").strip()
    find.button("Tìm đơn", on_click=reset_result, width="stretch")
    shuffle.button("Ngẫu nhiên", on_click=change_order, args=(random.choice(ids),), width="stretch")
    with examples.popover("Chọn tình huống minh họa", width="stretch"):
        for code, label in [("1213589", "Ví dụ giao trong ngày"), ("3886595", "Giao qua ngày"),
                            ("4128020", "Ví dụ trong báo cáo"), ("2053494", "Thời lượng bằng 0")]:
            if code in available:
                st.button(f"{label} · {code}", width="stretch", on_click=change_order, args=(code,))
    return identifier


def order_summary(row):
    with st.container(border=True):
        for col, (label, value) in zip(st.columns([1.2, 1.7, 1.2, 1, 1.3]), [
            ("Mã đơn", str(row.order_id)), ("Nhận lúc", clock(row.query_ts, 0)),
            ("Shipper", str(row.courier_id)), ("Vùng giao", str(row.candidate_region_id)),
            ("Đơn còn chờ", number(row.pending_order_count)),
        ]):
            col.metric(label, value)
        distance = ("Thiếu GPS hợp lệ" if pd.isna(row.accept_to_stop_km)
                    else f"Cách đích {number(row.accept_to_stop_km, 2)} km theo đường chim bay")
        st.caption(f"{distance} · Nhân viên đã giao {number(row.completed_order_count)} đơn có thời lượng dương.")


def predict(m, frame):
    st.subheader("Lúc nhận đơn, dự kiến mấy giờ giao?")
    candidates, orders = frame("state"), frame("predictions")
    identifier = choose_order(m, orders)
    row = select_order(candidates, identifier)
    if row.empty:
        if not identifier:
            st.info("Nhập mã đơn hoặc chọn tình huống minh họa.")
        elif not select_order(frame("rejected"), identifier).empty:
            st.warning("Đơn thuộc Rejected và không có trạng thái dự đoán trong tập này.")
        elif select_order(frame("bronze"), identifier).empty:
            st.warning("Không tìm thấy mã trong Bronze.")
        else:
            st.info("Có đơn trong nguồn nhưng không thuộc tập ứng viên của mô hình đã công bố.")
        return
    saved = select_order(orders, identifier).set_index("configuration", verify_integrity=True)
    current = row.iloc[0]
    if (len(row) != 1 or not {"median", "quantile"}.issubset(saved.index)
            or not saved.experiment_id.eq(m["ml"]["experiment_id"]).all()
            or not pd.to_datetime(saved.accept_ts).eq(current.query_ts).all()
            or saved.evaluation_eligible.nunique(dropna=False) != 1
            or saved.actual_minutes.nunique(dropna=False) != 1):
        raise ValueError("Prediction key mismatch")
    order_summary(current)
    a, b = st.columns(2)
    a.button("Xem dự đoán đã lưu", width="stretch", on_click=reset_result)
    identity = (m["run_id"], identifier)
    if b.button("Chạy lại mô hình", width="stretch"):
        reset_result()
        with st.spinner("Đang kiểm tra tệp mô hình và tính lại dự đoán…"):
            st.session_state.inference = (identity, recompute(m, row))
    stored = saved.predicted_minutes.loc[["median", "quantile"]].copy()
    stored["lower"] = saved.at["quantile", "lower"]
    stored["upper"] = saved.at["quantile", "upper"]
    token, values = st.session_state.get("inference", (None, None))
    if token != identity:
        values = stored
        st.info("Đang xem dự đoán đã lưu lúc chạy batch. Chọn “Chạy lại mô hình” để tính trực tiếp.")
    elif not np.allclose(values[stored.index], stored, rtol=0, atol=1e-7):
        st.error("Dự đoán hoặc khoảng dự đoán lệch kết quả đã công bố. Kiểm tra lại phiên bản mô hình.")
        return
    else:
        st.success(f"Đã tính lại từ {len(m['ml']['features'])} đặc trưng lúc nhận. Cả hai dự đoán và hai cận đều khớp Delta.")
    start = current.query_ts
    for col, (key, label, color) in zip(st.columns(2), PAIR):
        minutes = values[key]
        with col.container(border=True):
            st.markdown(f'<div class="eta-title" style="color:{color}">{label} · {number(minutes, 2)} phút</div>'
                        f'<div class="eta-clock">{clock(start, minutes)}</div>', unsafe_allow_html=True)
            if key == "median":
                st.caption("Trung vị theo vùng và khung 4 giờ. Nhóm dưới 30 đơn dùng trung vị chung.")
            else:
                st.caption(f"Khoảng dự đoán 80% danh nghĩa · {number(values.lower, 1)} – {number(values.upper, 1)} phút")
    actual = None
    if not saved.at["quantile", "evaluation_eligible"]:
        st.warning("Đơn có dự đoán nhưng thiếu nhãn hợp lệ nên không tính sai số.")
    else:
        st.button("Ẩn kết quả thực tế" if st.session_state.revealed else "Đối chiếu kết quả thực tế",
                     type="primary", width="stretch", on_click=toggle_actual)
        if st.session_state.revealed:
            actual = float(saved.at["quantile", "actual_minutes"])
            st.write(f"**Giao thực tế lúc {clock(start, actual)} · {number(actual, 2)} phút**")
            for col, (key, label, _) in zip(st.columns(2), PAIR):
                delta = values[key] - actual
                direction = "sớm" if delta < 0 else "muộn" if delta > 0 else "đúng giờ thực tế"
                col.write(f"{label} dự đoán {direction} · Sai số tuyệt đối **{number(abs(delta), 2)} phút**")
    timeline(start, values["median"], values["quantile"], actual)
    with st.expander("Mô hình sử dụng thông tin gì?"):
        st.caption("Đầu vào tại lúc nhận. Giá trị thiếu được thay bằng trung vị của tập học.")
        features = m["ml"]["features"]
        st.dataframe(pd.DataFrame({"Đặc trưng": features, "Giá trị": current[features].values,
                                   "Trung vị tập học": [m["ml"]["medians"][k] for k in features]}),
                     hide_index=True, width="stretch")
    describe(m)


def toggle_actual():
    st.session_state.revealed = not st.session_state.revealed
