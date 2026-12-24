"""Giao diện hỏi đáp: streamlit run serving/text2sql/app.py (container `text2sql`, cổng 8501)."""

from __future__ import annotations

from datetime import date

import altair as alt
import pandas as pd
import sqlglot
import streamlit as st

from t2s.config import Settings
from t2s.engine import Answer, Engine
from t2s.llm import LlmError
from t2s.present import Plan, is_code, label, plan

SAMPLES = [
    (":material/compare_arrows:", "So sánh mất gói và RTT giữa K-root và F-root theo IPv4, IPv6 trong ngày gần nhất"),
    (":material/cell_tower:", "RTT trung bình tới K-root của từng nhà mạng truy cập Việt Nam, kèm số probe"),
    (":material/show_chart:", "RTT trung bình theo ngày của VNPT, Viettel và FPT Telecom"),
    (":material/public:", "10 quốc gia có tỷ lệ mất gói IPv6 cao nhất, chỉ tính quốc gia có ít nhất 3 probe"),
    (":material/route:", "Probe của Viettel đi tới F-root qua những mạng nào, tỷ lệ tới đích bao nhiêu?"),
    (":material/speed:", "p95 RTT theo giờ của IPv4 tới K-root trong ngày gần nhất"),
]
# Bảng màu phân loại đã kiểm tra phân biệt được với người mù màu, theo đúng thứ tự này; nền sáng và nền tối dùng bậc màu riêng.
COLORS = {
    "light": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
    "dark": ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
}
CSS = """
<style>
.block-container {max-width: 1120px; padding-top: 3.2rem;}
/* Câu mẫu dài: xuống dòng thay vì bị cắt bằng dấu ba chấm */
.st-key-samples button {height: 100%; min-height: 4.4rem; justify-content: flex-start; text-align: left;}
.st-key-samples button p {white-space: normal; text-align: left;}
/* Ẩn dòng nhắc tiếng Anh "Press Enter to submit form" */
[data-testid="InputInstructions"] {display: none;}
.st-key-history button {justify-content: flex-start; text-align: left;}
</style>
"""

st.set_page_config(page_title="Hỏi đáp RIPE Atlas", page_icon=":material/network_check:", layout="wide")
st.html(CSS)
state = st.session_state
state.setdefault("history", [])  # [Answer], mới nhất trước


@st.cache_resource(show_spinner="Đang kết nối Trino và đọc danh sách bảng...")
def engine() -> Engine:
    return Engine(Settings.from_env())


@st.cache_data(ttl=600, show_spinner=False)
def data_range() -> tuple:
    sql = "SELECT min(ictrl_dt), max(ictrl_dt) FROM nessie.gold.quality_hourly_target"
    return engine().db.run(sql).rows[0]


# ------------------------------------------------------------------ xử lý câu hỏi (callback chạy trước khi trang vẽ lại)
def ask_sample(text: str) -> None:
    state["question"] = text
    state["pending"] = text


def ask_typed() -> None:
    state["pending"] = state.get("question", "").strip()


def reopen(answer: Answer) -> None:
    state["question"] = answer.question
    state["answer"] = answer


# ------------------------------------------------------------------ hiển thị kết quả
def chart(p: Plan, df: pd.DataFrame, measure: str) -> alt.LayerChart | alt.Chart:
    colors = COLORS["dark" if st.context.theme.type == "dark" else "light"]
    data = pd.DataFrame({"ten": p.names, "gia_tri": pd.to_numeric(df[measure])})
    title = label(measure)
    value_tip = alt.Tooltip("gia_tri:Q", title=title, format=",.2f")
    if p.kind == "line":
        data["luc"] = pd.to_datetime(df[p.time])
        hourly = (data["luc"].dt.hour != 0).any()
        when = "%H:%M %d/%m" if hourly else "%d/%m/%Y"
        x = alt.X(
            "luc:T", title=None, axis=alt.Axis(format="%H:%M" if hourly and data["luc"].dt.date.nunique() == 1 else "%d/%m", grid=False)
        )
        y = alt.Y("gia_tri:Q", title=title, scale=alt.Scale(zero=False), axis=alt.Axis(tickCount=5))
        tips = [alt.Tooltip("luc:T", title="Thời điểm", format=when), value_tip]
        color = alt.value(colors[0])
        if len(p.series) > 1:
            tips.insert(0, alt.Tooltip("ten:N", title="Nhóm"))
            scale = alt.Scale(domain=p.series, range=colors[: len(p.series)])
            color = alt.Color("ten:N", title=None, scale=scale, legend=alt.Legend(orient="top", labelLimit=260, columns=4))
        base = alt.Chart(data).encode(x=x, y=y, color=color, tooltip=tips)
        hover = alt.selection_point(on="pointerover", nearest=True, empty=False, encodings=["x"])
        dots = base.mark_circle(size=80).encode(opacity=alt.condition(hover, alt.value(1), alt.value(0))).add_params(hover)
        return (base.mark_line(strokeWidth=2, strokeJoin="round", strokeCap="round") + dots).properties(height=340)
    y = alt.Y("ten:N", title=None, sort=None, axis=alt.Axis(labelLimit=340, ticks=False, domain=False))
    base = alt.Chart(data).encode(y=y, tooltip=[alt.Tooltip("ten:N", title="Nhóm"), value_tip])
    x = alt.X("gia_tri:Q", title=title, axis=alt.Axis(tickCount=5))
    bars = base.mark_bar(size=18, cornerRadiusEnd=4, color=colors[0]).encode(x=x)
    digits = ",.0f" if pd.api.types.is_integer_dtype(df[measure]) else ",.2f"
    text = base.mark_text(align="left", dx=5, color="#efefef" if colors is COLORS["dark"] else "#191919").encode(
        x="gia_tri:Q", text=alt.Text("gia_tri:Q", format=digits)
    )
    return (bars + text).properties(height=max(120, 30 * len(data) + 40))


def table(df: pd.DataFrame) -> None:
    config = {}
    for c in df.columns:
        if is_code(c):
            config[c] = st.column_config.NumberColumn(label(c), help=c, format="%d") if pd.api.types.is_numeric_dtype(df[c]) else label(c)
        elif pd.api.types.is_float_dtype(df[c]):
            config[c] = st.column_config.NumberColumn(label(c), help=c, format="%.2f")
        elif pd.api.types.is_integer_dtype(df[c]):
            config[c] = st.column_config.NumberColumn(label(c), help=c, format="localized")
        elif pd.api.types.is_datetime64_any_dtype(df[c]):
            config[c] = st.column_config.DatetimeColumn(label(c), help=c, format="DD/MM/YYYY HH:mm")
        elif df[c].map(lambda v: isinstance(v, date)).all():
            config[c] = st.column_config.DateColumn(label(c), help=c, format="DD/MM/YYYY")
        else:
            config[c] = st.column_config.Column(label(c), help=c)
    st.dataframe(df, width="stretch", hide_index=True, column_config=config)


def pretty(sql: str) -> str:
    try:
        return sqlglot.transpile(sql, read="trino", write="trino", pretty=True)[0]
    except sqlglot.errors.SqlglotError:
        return sql


def attempts(ans: Answer) -> None:
    with st.expander(f"Các lần sinh SQL ({len(ans.attempts)})", icon=":material/history:"):
        for i, a in enumerate(ans.attempts, 1):
            st.markdown(f"**Lần {i}**" + (f": {a.error}" if a.error else ": chạy thành công"))
            if a.sql:
                st.code(a.sql, language="sql", wrap_lines=True)


def show(ans: Answer) -> None:
    st.subheader(ans.question, anchor=False, divider="gray")
    if not ans.sql:
        if ans.attempts and not ans.attempts[-1].sql:  # mô hình từ chối vì câu hỏi ngoài phạm vi, không phải lỗi hệ thống
            st.warning(f"**Không trả lời được bằng dữ liệu hiện có.** {ans.explanation}", icon=":material/info:")
        else:
            st.error(f"**Chưa chạy được câu này** sau {len(ans.attempts)} lần thử. {ans.error}", icon=":material/error:")
            attempts(ans)
        return

    result = ans.result
    df = pd.DataFrame(result.rows, columns=result.columns)
    st.write(ans.explanation)
    if df.empty:
        st.info("Truy vấn chạy được nhưng không có dòng nào khớp điều kiện.", icon=":material/search_off:")
    else:
        p = plan(result.columns, result.rows)
        if p.kind == "metrics":
            for col, m in zip(st.columns(max(3, len(p.measures))), p.measures, strict=False):
                v = result.rows[0][result.columns.index(m)]
                col.metric(label(m), "–" if v is None else f"{v:,}" if isinstance(v, int) else f"{v:,.2f}", border=True)
        elif p.kind in ("line", "bar"):
            measure = p.measures[0]
            if len(p.measures) > 1:
                key = f"measure-{id(ans)}"
                measure = st.segmented_control("Chỉ số trên biểu đồ", p.measures, default=measure, format_func=label, key=key) or measure
            st.altair_chart(chart(p, df, measure), width="stretch")
        if p.kind != "metrics" or len(p.measures) < len(df.columns):  # thẻ số đã hiện hết thì không lặp lại bằng bảng
            table(df)
    info, download = st.columns([4, 1], vertical_alignment="center")
    info.caption(f"{len(df)} dòng · Trino {result.elapsed_s:.1f} s · tổng {ans.elapsed_s:.1f} s · {len(ans.attempts)} lần sinh SQL")
    if not df.empty:
        csv = df.to_csv(index=False).encode("utf-8-sig")  # có BOM để Excel đọc đúng tiếng Việt
        download.download_button("Tải CSV", csv, "ket-qua.csv", "text/csv", icon=":material/download:", width="stretch", on_click="ignore")
    st.markdown("**Câu SQL đã chạy**")
    st.code(pretty(ans.sql), language="sql", wrap_lines=True)
    if len(ans.attempts) > 1:
        attempts(ans)


# ------------------------------------------------------------------ trang
st.title("Hỏi đáp dữ liệu RIPE Atlas", anchor=False)
st.write("Đặt câu hỏi bằng tiếng Việt về độ trễ, mất gói và đường đi tới K-root, F-root. Kết quả luôn kèm câu SQL để kiểm tra lại.")

try:
    eng = engine()
    first, last = data_range()
except LlmError as exc:
    st.error(str(exc), icon=":material/key_off:")
    st.stop()
except Exception as exc:  # noqa: BLE001 - Trino chưa sẵn sàng, mất kết nối...
    st.error("Chưa kết nối được Trino. Chờ dịch vụ khởi động xong rồi tải lại trang.", icon=":material/cloud_off:")
    st.caption(str(exc)[:300])
    st.stop()

with st.form("ask", border=False):
    box, send = st.columns([6, 1], vertical_alignment="bottom")
    box.text_input("Câu hỏi", key="question", placeholder="Ví dụ: Tỷ lệ mất gói của Viettel ngày 10/12/2026", max_chars=500)
    send.form_submit_button("Hỏi", type="primary", icon=":material/send:", width="stretch", on_click=ask_typed)

pending = state.pop("pending", None)
if pending:
    state.pop("answer", None)
    try:
        with st.spinner("Đang viết SQL và truy vấn dữ liệu..."):
            state["answer"] = eng.ask(pending)
        state["history"] = [state["answer"], *[a for a in state["history"] if a.question != pending]][:10]
    except LlmError as exc:
        st.error(str(exc), icon=":material/error:")
    except Exception as exc:  # noqa: BLE001 - lỗi ngoài dự kiến: báo gọn thay vì in traceback
        st.error(f"Có lỗi khi xử lý câu hỏi: {str(exc)[:300]}", icon=":material/error:")
elif pending == "":
    st.warning("Bạn chưa nhập câu hỏi.", icon=":material/edit:")

answer = state.get("answer")
# Chưa hỏi gì thì bày sẵn câu gợi ý; có câu trả lời rồi thì thu gọn lại để kết quả nằm ngay dưới ô nhập.
if not answer:
    st.markdown("**Câu hỏi gợi ý**")
holder = st.expander("Câu hỏi gợi ý", icon=":material/lightbulb:") if answer else st.container()
with holder.container(key="samples"):
    for start in range(0, len(SAMPLES), 3):
        for col, (icon, text) in zip(st.columns(3), SAMPLES[start : start + 3], strict=False):
            col.button(text, key=f"sample-{text}", icon=icon, width="stretch", on_click=ask_sample, args=(text,))

if answer:
    show(answer)

with st.sidebar:
    st.markdown("#### Dữ liệu")
    st.write(f"Từ **{first:%d/%m/%Y}** đến **{last:%d/%m/%Y}**, giờ Việt Nam. Đo bằng ping và traceroute từ các probe RIPE Atlas.")
    st.caption("Không có dữ liệu về băng thông hay tốc độ tải. Mô hình có thể viết SQL sai, hãy đọc lại câu SQL trước khi dùng số liệu.")
    if state["history"]:
        st.markdown("#### Đã hỏi")
        with st.container(key="history"):
            for i, a in enumerate(state["history"]):
                st.button(a.question, key=f"history-{i}", type="tertiary", on_click=reopen, args=(a,))
    with st.expander(f"{len(eng.tables)} bảng Gold dùng được", icon=":material/table:"):
        for name, cols in eng.tables.items():
            st.markdown(f"`{name}`", help=", ".join(c for c, _ in cols))
    st.caption(f"Mô hình: {eng.settings.gemini_model}")
