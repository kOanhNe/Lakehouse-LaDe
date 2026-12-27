"""Historical evaluation and actual inference from the same versioned experiment."""
import tempfile
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard import delta_reader as dr
from dashboard.insights import same_cohort, select_order
from eta.artifacts import infer

METHODS = {"median": "Historical Median", "linear": "Linear Regression", "forest": "Random Forest",
           "lightgbm": "LightGBM · L2", "quantile_raw": "LightGBM · P50 gốc",
           "quantile": "LightGBM · phân vị"}


def describe(m):
    ml = m["ml"]
    st.caption(f"{ml['settings']['version']} · {ml['experiment_id']} · seed {ml['seed']} · "
               f"Chọn theo tập xác thực · {METHODS[ml['winner']]}")
    with st.expander("Phiên bản mô hình và cửa sổ thời gian"):
        st.json(ml["windows"])
        st.dataframe(pd.DataFrame(m["models"].items(), columns=["Tệp", "SHA-256"]), hide_index=True)


def chart(fig):
    fig.update_layout(margin=dict(t=5, b=5, l=6, r=6), height=300, legend_title_text="")
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


def evaluation(m, frame):
    st.subheader("So sánh dự đoán tại thời điểm nhận")
    metrics = frame("metrics")
    rows = same_cohort(metrics, frame("predictions"), m["ml"]["experiment_id"])
    dates = pd.to_datetime(rows.accept_ts)
    st.write(f"{int(metrics.n.iloc[0]):,} đơn có thời lượng dương · {dates.min():%d/%m/%Y} – "
             f"{dates.max():%d/%m/%Y} · Cùng mã đơn và nhãn cho mọi cấu hình.")
    st.caption("Tập lịch sử phục vụ phát triển. Kết quả chưa chứng minh hiệu quả trên dữ liệu độc lập hay vận hành thực.")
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


def predict(m, frame):
    st.subheader("Dự đoán lại một đơn lịch sử")
    describe(m)
    candidates = frame("state")
    orders = frame("predictions")
    winner = m["ml"]["winner"]
    default = orders.loc[orders.configuration.eq(winner) & orders.evaluation_eligible.eq(True), "order_id"].iloc[0]
    identifier = st.text_input("Mã đơn (order_id)", value=str(default), key="predict_id").strip()
    row = select_order(candidates, identifier)
    if row.empty:
        if not select_order(frame("rejected"), identifier).empty:
            st.warning("Đơn thuộc Rejected và không có trạng thái dự đoán trong tập này.")
        elif select_order(frame("bronze"), identifier).empty:
            st.warning("Không tìm thấy mã trong Bronze.")
        else:
            st.info("Có đơn trong nguồn nhưng không thuộc tập ứng viên của mô hình đã công bố.")
        return
    saved = select_order(orders, identifier).set_index("configuration", verify_integrity=True)
    if len(row) != 1 or not saved.experiment_id.eq(m["ml"]["experiment_id"]).all():
        raise ValueError("Prediction key mismatch")
    key = st.selectbox("Cấu hình", list(saved.index), index=list(saved.index).index(winner), format_func=METHODS.get)
    st.caption(f"Nhận lúc {row.query_ts.iloc[0]} · Chỉ dùng sự kiện đã có tại thời điểm nhận. "
               "Giá trị thiếu được điền theo trung vị của tập huấn luyện.")
    with st.expander("Đặc trưng đầu vào trước khi điền thiếu"):
        st.dataframe(row[m["ml"]["features"]].T.rename(columns={row.index[0]: "Giá trị"}))
    identity = (m["run_id"], identifier)
    if st.button("Chạy dự đoán", type="primary"):
        with st.spinner("Đang kiểm tra tệp mô hình và tính dự đoán…"):
            st.session_state.inference = (identity, recompute(m, row))
    if st.session_state.get("inference", (None, None))[0] != identity:
        st.info("Chạy mô hình để đối chiếu với dự đoán lưu sẵn.")
        return
    values = st.session_state.inference[1]
    point = float(values[key])
    previous = float(saved.at[key, "predicted_minutes"])
    a, b = st.columns(2)
    a.metric("Tính lại (phút)", f"{point:.2f}")
    b.metric("Lưu trong Delta (phút)", f"{previous:.2f}")
    if abs(point - previous) > 1e-7:
        st.error("Dự đoán lệch kết quả đã công bố. Kiểm tra mô hình và thứ tự đặc trưng.")
    if key == "quantile":
        st.write(f"Khoảng dự đoán danh nghĩa 80% · {values.lower:.1f} – {values.upper:.1f} phút.")
    if not saved.at[key, "evaluation_eligible"]:
        st.warning("Đơn có dự đoán nhưng thiếu nhãn hợp lệ nên không tính sai số.")
    elif st.checkbox("Hiện thời lượng thực và sai số", key=f"actual_{identity}_{key}"):
        actual = float(saved.at[key, "actual_minutes"])
        st.write(f"Thực tế **{actual:.1f} phút** · Sai số tuyệt đối **{abs(point - actual):.2f} phút**.")
