FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    SWAP_FEATS_HOST=0.0.0.0 \
    SWAP_FEATS_PORT=8000 \
    SWAP_FEATS_DB_PATH=/tmp/swap_feature_state.sqlite3 \
    SWAP_FEATS_POLICY_PATH=/app/configs/swap_feature_policy.json \
    SWAP_FEATS_EXPORT_DIR=/tmp/swap_exports

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
  CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3)"

CMD ["python3", "-m", "charging_rec_feats.server", "--host", "0.0.0.0", "--port", "8000"]
