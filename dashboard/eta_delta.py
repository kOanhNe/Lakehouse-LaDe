"""Streamlit views for the offline acceptance-time experiment."""
import os
import random
import time
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

import history

BLUE, TEAL, ORANGE = "#3658a0", "#007469", "#bc511f"
BASE, ML = "Trung vị nhóm", "LightGBM"
CASES = ["1213589", "1204578", "2627821", "2707255", "29441"]

# Name, unit and meaning. Order within each section is only for display.
FIELDS = {
    "Giờ nhận": {
        "accept_hour": ("Giờ nhận", "giờ", "Giờ địa phương cộng số phút chia 60"),
    },
    "Không gian": {
        "candidate_region_id": ("Vùng giao", "mã", "Vùng của đơn, không phải vùng chính của nhân viên"),
        "candidate_aoi_type": ("Loại điểm", "mã", "Loại khu vực nhỏ của địa chỉ đích"),
        "candidate_lat": ("Vĩ độ", "độ", "Vĩ độ của đích trên đơn"),
        "candidate_lng": ("Kinh độ", "độ", "Kinh độ của đích trên đơn"),
        "accept_to_stop_km": ("Cách đích", "km", "Đường chim bay từ GPS hợp lệ lúc nhận đến đích"),
    },
    "Khối lượng việc": {
        "pending_order_count": ("Đơn chờ", "đơn", "Nhận trước mốc trừ giao trước mốc, kể cả giao 0 phút"),
        "courier_accepted_today": ("Đã nhận", "đơn", "Lượt nhận từ đầu ngày đến trước mốc"),
        "courier_delivered_today": ("Đã giao", "đơn", "Giao có thời lượng dương từ đầu ngày đến trước mốc"),
    },
    "Lịch sử nhân viên": {
        "completed_order_count": ("Số lần giao", "đơn", "Tổng số giao dương trước mốc của người này"),
        "courier_avg_min": ("Thời lượng thường gặp", "phút", "Trung bình thời lượng các đơn đã giao"),
        "courier_recent_avg_min": ("Thời lượng gần đây", "phút", "Trung bình theo các giao trong 7 ngày trước"),
    },
    "Khu vực": {
        "aoi_past_count": ("Số giao tại AOI", "đơn", "Số giao trước mốc trong cùng khu vực nhỏ"),
        "aoi_past_avg_min": ("Thời lượng tại AOI", "phút", "Trung bình các đơn đã giao trong AOI"),
        "aoi_recent_count": ("Số giao gần đây", "đơn", "Số giao cùng AOI trong 28 ngày trước"),
        "aoi_recent_avg_min": ("Thời lượng gần đây", "phút", "Trung bình giao cùng AOI trong 28 ngày trước"),
        "region_hour_recent_count": ("Số giao theo giờ", "đơn", "Cùng vùng, cùng giờ nhận nguyên, 28 ngày trước"),
        "region_hour_recent_avg_min": ("Thời lượng theo giờ", "phút", "Trung bình nhóm cùng vùng và giờ nhận trong 28 ngày"),
    },
    "Trạng thái hoạt động": {
        "courier_idle_min": ("Từ lần giao cuối", "phút", "Thời gian từ lần giao gần nhất, không đo thời gian nghỉ"),
        "distance_to_last_delivery_km": ("Cách điểm trước", "km", "Khoảng cách giữa đích hiện tại và đích vừa giao"),
        "courier_recent_gap_avg_min": ("Nhịp giao", "phút", "Trung bình thời gian giữa hai giao cùng ngày trong 7 ngày trước"),
    },
}


def fmt(n, decimals=0):
    return f"{n:,.{decimals}f}".translate(str.maketrans(",.", ".,"))


@st.cache_resource(show_spinner=False,max_entries=2)
def load_boosters(data,features,digest):
    from tempfile import TemporaryDirectory
    with TemporaryDirectory() as tmp:
        path=Path(tmp)/"eta_model.json"
        path.write_bytes(data)
        return history.read_model(path,list(features))


def answers(info, state):
    saved = info["results"]()
    if not saved.index.equals(state.index):
        raise history.InvalidData("Mã đơn không khớp giữa đầu vào và kết quả.")
    return saved


def explain(row, info):
    with st.expander("Mô hình sử dụng thông tin gì?"):
        st.write("21 biến tại lúc nhận. Địa chỉ và loại điểm được giả định đã biết. "
                 "Lịch sử chỉ tính trước mốc nhận, trung bình chỉ dùng thời lượng dương.")
        st.caption("AOI là khu vực nhỏ của điểm giao. Giá trị thiếu dùng trung vị tập học. "
                   "Các đầu vào này không chứng minh nguyên nhân của dự đoán.")
        for group, fields in FIELDS.items():
            st.markdown(f"**{group}**")
            rows = []
            for key, (label, unit, meaning) in fields.items():
                x = row[key]
                value = ("Thiếu → " + fmt(info["medians"][key], 4) if pd.isna(x)
                         else fmt(x, 0 if unit in ("đơn","mã") else 5))
                rows.append([label, value, unit, meaning, key])
            st.dataframe(pd.DataFrame(rows, columns=["Thông tin","Giá trị","Đơn vị","Cách tính","Tên kỹ thuật"]),
                         hide_index=True, width="stretch")


def timeline(start, baseline, prediction, actual=None):
    items = [("Nhận đơn", 0, "#546579"), (BASE, baseline, BLUE), (ML, prediction, TEAL)]
    if actual is not None:
        items.append(("Giao thực tế", actual, ORANGE))
    end = max(1, *(x for _,x,_ in items))
    rows = "".join(f'<div class="eta-lane"><b style="color:{color}">{name}</b>'
                   f'<div class="eta-track"><div style="width:{100*x/end:.7f}%;background:{color};color:{color}"></div></div>'
                   f'<strong>{history.clock(start,x)}</strong></div>' for name,x,color in items)
    st.markdown(f'<div class="eta-scale">{rows}</div>', unsafe_allow_html=True)
    note = " · Đã đổi thang để chứa giờ giao thực tế." if actual is not None and actual > max(baseline,prediction) else ""
    st.caption(f"Cùng thang từ lúc nhận đến {fmt(end,2)} phút · Giờ Yên Đài làm tròn đến phút{note}")


def select(code):
    s = st.session_state
    s.selected_id = code.strip()
    s.order_input = s.selected_id
    s.result = None
    s.revealed = False


def search():
    select(st.session_state.order_input)


def shuffle(ids):
    select(random.choice(ids))


def reveal():
    st.session_state.revealed = True


def predict_view(state, info):
    s = st.session_state
    if s.get("snapshot_id") != info["files"]:
        s.snapshot_id = info["files"]
        select(CASES[0])
    if "order_input" not in s:
        s.order_input = s.selected_id
    st.subheader("Lúc nhận đơn, dự kiến mấy giờ giao?")
    st.caption(f"Yên Đài · {fmt(len(state))} đơn lịch sử có nhãn · {state.query_ts.min():%d/%m}–{state.query_ts.max():%d/%m/%Y} · Chọn một đơn để so sánh hai dự đoán.")
    cols = st.columns([2,1,1.35,3.3])
    cols[0].text_input("Mã đơn", key="order_input", on_change=search, label_visibility="collapsed",
                       placeholder="Nhập mã đơn")
    cols[1].button("Tìm đơn", on_click=search, width="stretch")
    cols[2].button("Ngẫu nhiên", on_click=shuffle, args=(state.index.tolist(),), width="stretch")
    with cols[3].popover("Chọn tình huống minh họa", width="stretch"):
        for i, code in enumerate(CASES):
            label = "Ví dụ báo cáo" if not i else f"Tình huống {i}"
            st.button(f"{label} · {code}", key="case"+code, on_click=select, args=(code,),width="stretch")
    key = s.selected_id
    if key not in state.index:
        st.warning("Mã này không thuộc tập đơn được chấm. Hãy nhập lại hoặc chọn một tình huống.")
        return
    row = state.loc[key]
    start = row.query_ts
    with st.container(border=True):
        for col, (label,value) in zip(st.columns([1.2,1.65,1,1,1.2]), [
            ("Mã đơn",key),("Nhận lúc",start.strftime("%H:%M · %d/%m")),("Shipper",str(int(row.courier_id))),
            ("Vùng giao",str(int(row.candidate_region_id))),("Đơn cũ chờ",fmt(row.pending_order_count))]):
            col.metric(label,value)
        distance = "thiếu GPS hợp lệ" if pd.isna(row.accept_to_stop_km) else fmt(row.accept_to_stop_km,2)+" km đến đích"
        st.caption(f"Đường chim bay · {distance}  |  Lịch sử của nhân viên · {fmt(row.completed_order_count)} đơn đã giao có thời lượng dương")
    a,b = st.columns(2)
    lookup = a.button("Xem dự đoán đã lưu",width="stretch")
    run = b.button("Chạy lại mô hình",width="stretch")
    if lookup or run:
        s.result = None
        s.revealed = False
        if run:
            try:
                with st.spinner("Đang chuẩn bị mô hình và tính dự đoán…"):
                    model = load_boosters(info["model"](),tuple(info["features"]),info["files"])
                t1 = time.perf_counter()
                prediction = history.infer(model,state.loc[[key]])[0]
                elapsed = time.perf_counter()-t1
                s.result = (key, prediction, len(model.medians), len(model.boosters), elapsed)
            except Exception as exc:
                reason = ("Thiếu tệp eta_model.json." if isinstance(exc,FileNotFoundError) else
                          "Thiếu thư viện LightGBM hoặc mã ETA." if isinstance(exc,(ImportError,OSError)) else
                          str(exc) if isinstance(exc,history.InvalidData) else "Không thể nạp hoặc chạy bộ cây. Kiểm tra phiên bản mô hình.")
                st.error(reason+" Chưa suy luận. Có thể chọn tra cứu riêng.")
        else:
            s.result = (key,answers(info,state).at[key,"saved"])
    if s.result and s.result[0]==key:
        _, pred, *details = s.result
        if details:
            features, quantiles, elapsed = details
            st.success(f"**Suy luận LightGBM vừa thực hiện** · Đơn **{key}**  \n"
                       f"{features} đặc trưng · {quantiles} mô hình phân vị · {elapsed*1000:.1f} ms suy luận · "
                       "Trạng thái lịch sử tại lúc nhận đã chuẩn bị trước.")
        else:
            st.info(f"**Dự đoán ngoại tuyến đã lưu** · Đơn **{key}**")
        base = row.baseline
        slot = 4*(start.hour//4)
        group = f"Vùng {int(row.candidate_region_id)} · {slot:02d}:00–{slot+3:02d}:59 · {fmt(row.group_n)} đơn học"
        if row.fallback:
            group += " · Dưới 30 đơn, dùng trung vị chung."
        for col,(name,x,color,note) in zip(st.columns(2),[(BASE,base,BLUE,group),
                (ML,pred,TEAL,"21 biến lúc nhận · Giá trị giữa sau xử lý ba phân vị")]):
            with col.container(border=True):
                st.markdown(f'<b style="color:{color}">{name}</b> · {fmt(x,2)} phút',unsafe_allow_html=True)
                st.subheader(history.clock(start,x))
                st.caption(note)
        if not s.revealed:
            st.button("Đối chiếu kết quả thực tế",type="primary",width="stretch",on_click=reveal)
        actual = answers(info,state).at[key,"actual"] if s.revealed else None
        if actual is not None:
            errors = [base-actual,pred-actual]
            winner = ("Hai phương pháp lệch bằng nhau" if abs(errors[0])==abs(errors[1]) else
                      (ML if abs(errors[1])<abs(errors[0]) else BASE)+" sát hơn")
            st.markdown(f'<b style="color:{ORANGE}">Giao thực tế lúc {history.clock(start,actual)}</b> · {fmt(actual)} phút · {winner} trên đơn này', unsafe_allow_html=True)
            for col,label,err in zip(st.columns(2),[BASE,ML],errors):
                direction = "sớm" if err < 0 else "muộn" if err > 0 else "trùng mốc"
                col.write(f"{label} · {direction} **{fmt(abs(err),2)} phút**")
            st.caption("Sai số tính trước khi làm tròn. Một đơn chưa đủ để kết luận về cả mô hình.")
        timeline(start,base,pred,actual)
    explain(row,info)

def comparison(state, saved, group):
    labels = {
        "Vùng giao": state.candidate_region_id.astype(int),
        "Giờ nhận": state.query_ts.dt.hour,
        "Đơn chờ": pd.cut(state.pending_order_count, [-1,0,5,10,20,50,np.inf],
                          labels=["0","1–5","6–10","11–20","21–50",">50"]),
        "Thời lượng thật": pd.cut(saved.actual,[0,30,120,240,485,1440,np.inf],
                                  labels=["≤30","31–120","121–240","241–485","486–1440",">1440"]),
        "Ngày giao": ((state.query_ts + pd.to_timedelta(saved.actual,unit="m")).dt.date
                       != state.query_ts.dt.date).map({False:"Cùng ngày",True:"Qua ngày"}),
    }
    rows = []
    for name, data in saved.groupby(labels[group],observed=True):
        b,ba = history.metrics(state.loc[data.index,"baseline"],data.actual)
        m,ma = history.metrics(data.saved,data.actual)
        rows.append([str(name),len(data),b,m,ba,ma])
    return pd.DataFrame(rows,columns=["Nhóm","Đơn",BASE,ML,"Trung vị ±30 (%)","LightGBM ±30 (%)"])


def evaluate(state, info):
    saved = answers(info,state)
    dates = state.query_ts
    st.subheader("Hai cách dự đoán lệch bao nhiêu phút?")
    st.caption(f"Tập phát triển Yên Đài · Nhận {dates.min():%d/%m}–{dates.max():%d/%m/%Y} · "
               f"{fmt(len(state))} nhãn dương trong {fmt(info['candidates'])} lượt dự đoán · {fmt(info['zero'])} lượt 0 phút không chấm")
    results = [history.metrics(v,saved.actual) for v in (state.baseline,saved.saved)]
    for col,label,color,(mae,acc) in zip(st.columns(2),[BASE,ML],[BLUE,TEAL],results):
        with col.container(border=True):
            st.markdown(f'<b style="color:{color}">{label}</b>',unsafe_allow_html=True)
            st.metric("Sai số tuyệt đối trung bình",fmt(mae,2)+" phút")
            st.write(f"**{fmt(acc,2)}%** dự đoán lệch tối đa 30 phút")
    st.write(f"LightGBM giảm **{fmt(results[0][0]-results[1][0],2)} phút** sai số trung bình (MAE) trên cùng mã đơn. "
             "Tỷ lệ lệch tối đa 30 phút (ACC@30) không đo giao đúng hẹn.")
    lr = info["lr"]
    st.caption(f"Đối chứng Bảng 4.8 · Hồi quy tuyến tính NumPy 21 biến trên cùng mã · "
               f"MAE {fmt(lr['mae'],2)} phút · ACC@30 {fmt(lr['acc30_pct'],2)}% · Số liệu lưu từ lần đối chiếu")
    st.divider()
    st.subheader("Thêm đặc trưng có giúp giảm sai số?")
    ab = info["ablation"]
    table = pd.DataFrame([{"Bộ biến": f"{len(x['features'])} biến","Học":x["fit_mae"],
                          "Phát triển":x["dev_mae"],"ACC@30 (%)":x["acc30"]} for x in ab])
    chart = table.melt("Bộ biến",["Học","Phát triển"],var_name="Tập",value_name="MAE (phút)")
    fig = px.bar(chart,x="Bộ biến",y="MAE (phút)",color="Tập",barmode="group",
                 color_discrete_sequence=["#76869b",TEAL],text_auto=".2f")
    fig.update_layout(height=300,legend=dict(orientation="h",title=None,y=1.18),margin=dict(t=20,b=5,l=0,r=0))
    st.plotly_chart(fig,width="stretch",config={"displayModeBar":False})
    st.caption(f"{fmt(info['fit'])} đơn học · {fmt(len(state))} đơn phát triển · ACC@30 phát triển  "
               + "  /  ".join(f"{len(x['features'])} biến {fmt(x['acc30'],2)}%" for x in ab))
    st.write(f"Bộ 21 biến có MAE phát triển thấp nhất trong ba bộ. Chênh giữa phát triển và học là "
             f"{fmt(ab[-1]['dev_mae']-ab[-1]['fit_mae'],2)} phút. Phân bố đơn có thể thay đổi. Chưa loại trừ quá khớp.")
    st.subheader("Giao khác ngày có luôn kéo dài hơn 24 giờ?")
    delivered = dates + pd.to_timedelta(saved.actual, unit="m")
    crossed = delivered.dt.normalize() != dates.dt.normalize()
    long = saved.actual > 24 * 60
    error = (saved.saved - saved.actual).abs()
    groups = [
        ("Giao khác ngày nhận", crossed),
        ("Thời lượng trên 24 giờ", long),
        ("Khác ngày và tối đa 24 giờ", crossed & ~long),
    ]
    st.table(pd.DataFrame([
        [label, fmt(mask.sum()), fmt(error[mask].mean(), 2) if mask.any() else "—"]
        for label, mask in groups
    ], columns=["Nhóm hồi cứu", "Số đơn", "MAE LightGBM P50 (phút)"]), hide_index=True)
    st.caption("So ngày theo giờ Yên Đài. Hai dòng cuối chia nhỏ dòng đầu. "
               "Chỉ dùng thời điểm giao và thời lượng thật để phân tích sau khi giao.")
    st.subheader("Nhóm đơn nào khó dự đoán?")
    axis = st.selectbox("Phân tích hồi cứu",["Vùng giao","Giờ nhận","Đơn chờ","Thời lượng thật","Ngày giao"])
    groups = comparison(state,saved,axis)
    worst = groups.loc[groups[ML].idxmax()]
    if axis!="Vùng giao" or str(worst["Nhóm"])!="146":
        st.write(f"Nhóm **{worst['Nhóm']}** có MAE LightGBM cao nhất · {fmt(worst['Đơn'])} đơn · "
             f"{fmt(worst[ML],2)} phút so với {fmt(worst[BASE],2)} phút của trung vị.")
    if axis=="Vùng giao" and "146" in groups["Nhóm"].values:
        area = groups.loc[groups["Nhóm"]=="146"].iloc[0]
        st.warning(f"Vùng 146 · {fmt(area['Đơn'])} đơn · LightGBM {fmt(area[ML],2)} phút, "
                   f"trung vị {fmt(area[BASE],2)} phút. Không phải mọi vùng đều cải thiện.")
    st.dataframe(groups.rename(columns={BASE:"MAE trung vị (phút)",ML:"MAE LightGBM (phút)"}).round(2),
                 hide_index=True,width="stretch")
    st.caption("Nhóm thời lượng tính theo phút. Ngày giao và thời lượng thật chỉ dùng sau khi giao để phân tích lỗi.")
    st.info("Một thành phố, một giai đoạn đã dùng để chọn phương pháp. Chưa kiểm tra trên tập độc lập mới, "
            "chưa bảo đảm cho nhân viên hay vùng chưa gặp. Một số đơn có sai số rất lớn.")
    with st.expander("Điều kiện thí nghiệm và giới hạn số cây"):
        st.write(f"Seed {info['seed']} · Số cây P10 / P50 / P90 của bộ 21 biến · "
                 + " / ".join(fmt(n) for n in ab[-1]["trees"])
                 + f". P10 và P50 chạm trần {fmt(info['max_trees'])} cây. Chưa xác định được cấu hình tối ưu.")
        st.write("4 biến thời gian và địa điểm. Thêm tải và trung bình người giao thành 6. "
                 "Thêm 15 biến lịch sử, trạng thái và không gian thành 21. Không tách được đóng góp từng biến.")


def offline(evaluation,manifest,digest,frame):
    try:
        from dashboard import delta_reader as dr
        def results():
            pred=frame("predictions").dropna(subset=["target_remaining_minutes"])
            return pred.set_index("order_id",verify_integrity=True).sort_index().rename(
                columns={"p50_minutes":"saved","target_remaining_minutes":"actual"})[["saved","actual"]]
        info=dict(manifest["eta"],files=digest,results=results,
                  model=lambda:dr.read(dr.client(),manifest["model_key"],dr.RELEASE["eta_model.json"])[0])
        state=frame("state").set_index("order_id",verify_integrity=True).sort_index()
        state["query_ts"]=pd.to_datetime(state.query_ts,errors="raise")
        dr.require(len(state)==info["n"] and state.query_ts.notna().all(),"state")
        if evaluation:
            evaluate(state,info)
        else:
            predict_view(state,info)
        with st.expander("Nguồn ngoại tuyến và phiên bản"):
            st.write(f"CSV có {fmt(info['source_n'])} lượt nhận, trong đó {fmt(info['source_zero'])} lượt có thời lượng 0. Số liệu này thuộc bản nguồn đã kiểm định.")
            st.write("Đặc trưng dựng từ Bronze theo lịch sử trước lúc nhận. Prefect điều phối suy luận ngoại tuyến bằng mô hình đã khóa. "
                     "Đơn cùng phút chưa được tính vào lịch sử. Cả lượt giao 0 phút cũng đóng đơn khi đã qua mốc.")
            st.json({"seed":info["seed"],"windows":info["windows"],"SHA-256":info["inputs"]})
    except FileNotFoundError as exc:
        st.warning(f"Thiếu {Path(exc.filename).name}. Hãy chuẩn bị và gắn bộ dữ liệu ETA ngoại tuyến.")
    except history.InvalidData as exc:
        st.error(str(exc))
    except Exception:
        st.error("Không đọc được bộ ETA. Kiểm tra phiên bản, khóa, dữ liệu thiếu và quyền đọc tệp.")

