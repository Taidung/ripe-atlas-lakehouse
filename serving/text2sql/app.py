"""Giao diện hỏi đáp: streamlit run serving/text2sql/app.py (container `text2sql`, cổng 8501)."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from t2s.config import Settings
from t2s.engine import Engine
from t2s.llm import LlmError

SAMPLES = [
    "Packet loss và RTT trung bình theo target và IPv4/IPv6 trong ngày gần nhất",
    "Nhà mạng Việt Nam nào có RTT tới K-root thấp nhất? Kèm số probe",
    "10 quốc gia có packet loss IPv6 cao nhất, chỉ tính quốc gia có ít nhất 3 probe",
    "Các bất thường RTT tăng của nhà mạng Việt Nam, mới nhất trước",
    "Probe ở Việt Nam đi tới F-root qua những AS nào? Tỷ lệ tới đích bao nhiêu?",
    "p95 RTT theo giờ của IPv4 tới K-root trong ngày gần nhất",
]

st.set_page_config(page_title="Hỏi đáp RIPE Atlas", layout="wide")
st.title("Hỏi đáp dữ liệu RIPE Atlas (text-to-SQL)")
st.caption(
    "Câu hỏi được Gemini chuyển thành SQL, kiểm tra (chỉ đọc bảng Gold) rồi chạy trên Trino. "
    "SQL do AI sinh ra có thể sai: luôn đọc lại SQL trước khi dùng số liệu."
)


@st.cache_resource(show_spinner="Đang đọc schema Gold...")
def engine() -> Engine:
    return Engine(Settings.from_env())


def chart(df: pd.DataFrame) -> None:
    """Biểu đồ đơn giản khi kết quả có dạng (thời gian | nhãn) + số."""
    if df.empty or len(df) < 2 or len(df.columns) < 2:
        return
    numeric = [c for c in df.columns if pd.api.types.is_numeric_dtype(df[c])]
    if not numeric:
        return
    time_cols = [c for c in df.columns if pd.api.types.is_datetime64_any_dtype(df[c]) or "hour" in c or c == "ictrl_dt"]
    if time_cols:
        st.line_chart(df, x=time_cols[0], y=[c for c in numeric if c != time_cols[0]][:3])
        return
    labels = [c for c in df.columns if c not in numeric]
    if labels and len(df) <= 50:
        st.bar_chart(df, x=labels[0], y=numeric[0])


def use_sample(text: str) -> None:
    st.session_state["question"] = text  # callback chạy trước khi ô nhập được dựng lại


question = st.text_area("Câu hỏi", key="question", height=80, placeholder="Ví dụ: " + SAMPLES[1])
cols = st.columns(3)
for i, sample in enumerate(SAMPLES):
    cols[i % 3].button(sample, key=f"sample{i}", use_container_width=True, on_click=use_sample, args=(sample,))

if st.button("Hỏi", type="primary", disabled=not question.strip()):
    try:
        with st.spinner("Đang sinh và chạy SQL..."):
            ans = engine().ask(question.strip())
    except LlmError as exc:
        st.error(str(exc))
        st.stop()
    st.write(ans.explanation)
    if ans.sql:
        st.code(ans.sql, language="sql")
        df = pd.DataFrame(ans.result.rows, columns=ans.result.columns)
        st.caption(f"{len(df)} dòng · Trino {ans.result.elapsed_s:.1f} s · tổng {ans.elapsed_s:.1f} s · {len(ans.attempts)} lần sinh SQL")
        st.dataframe(df, use_container_width=True, hide_index=True)
        chart(df)
    else:
        st.error(ans.error or "Không có kết quả")
    if len(ans.attempts) > 1 or not ans.sql:
        with st.expander("Các lần thử"):
            for i, a in enumerate(ans.attempts, 1):
                st.markdown(f"**Lần {i}**" + (f": {a.error}" if a.error else ": thành công"))
                if a.sql:
                    st.code(a.sql, language="sql")
