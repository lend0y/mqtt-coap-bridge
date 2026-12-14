FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bridge/ bridge/
COPY experiments/ experiments/
COPY analysis/ analysis/
COPY tests/ tests/

ENV PYTHONUNBUFFERED=1 \
    LOG_DIR=/app/data/raw
WORKDIR /app/bridge
CMD ["python", "converter.py"]
