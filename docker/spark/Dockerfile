FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src TZ=UTC
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[spark]"

# Resolve the Kafka + Iceberg connector jars at build time so containers start offline and fast.
RUN TABLE_FORMAT=iceberg LAKEHOUSE_PATH=/tmp/warm python -c "from pipeline.spark.session import build_session; build_session('warm').stop()"

COPY . .
CMD ["python", "-m", "pipeline.spark.streaming_app"]
