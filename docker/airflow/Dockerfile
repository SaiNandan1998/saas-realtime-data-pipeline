FROM python:3.11-slim-bookworm
ARG AIRFLOW_VERSION=2.10.3
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PYTHONPATH=/app/src AIRFLOW_HOME=/opt/airflow TZ=UTC
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*
RUN pip install "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install ".[spark]"
RUN TABLE_FORMAT=iceberg LAKEHOUSE_PATH=/tmp/warm python -c "from pipeline.spark.session import build_session; build_session('warm').stop()"
COPY . .
