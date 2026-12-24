# Image text-to-SQL (Streamlit + Gemini + Trino client). Build context là thư mục gốc repo: dùng chung tài liệu của repo
# (guide, config/metrics.json, docs/sql-examples.md) làm ngữ cảnh cho LLM, giữ đúng bố cục thư mục dưới /app.
FROM python:3.11-slim@sha256:07d4824036af339fa1b6ef769cc99d9c10a141769538b52b3b597c84f7a7b535

RUN pip install --no-cache-dir uv==0.11.26

WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --only-group text2sql && rm -rf /root/.cache

COPY config/metrics.json ./config/metrics.json
COPY docs/sql-examples.md ./docs/sql-examples.md
COPY serving/text2sql ./serving/text2sql
COPY serving/text2sql/.streamlit ./.streamlit

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONPATH=/app/serving/text2sql \
    T2S_ROOT=/app \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false \
    STREAMLIT_BROWSER_SERVER_ADDRESS=localhost \
    STREAMLIT_CLIENT_TOOLBAR_MODE=viewer

RUN useradd --uid 10002 --create-home app && mkdir -p /app/serving/text2sql/eval/results && chown app /app/serving/text2sql/eval/results
USER app
EXPOSE 8501

CMD ["streamlit", "run", "/app/serving/text2sql/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
