ARG AIRFLOW_BASE_IMAGE
FROM ${AIRFLOW_BASE_IMAGE}

ARG AIRFLOW_SPARK_PROVIDER_VERSION
ARG AIRFLOW_AMAZON_PROVIDER_VERSION

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY pyproject.toml uv.lock README.md /tmp/smartpipe/
COPY smartpipe /tmp/smartpipe/smartpipe
RUN pip install --no-cache-dir \
    "apache-airflow-providers-apache-spark==${AIRFLOW_SPARK_PROVIDER_VERSION}" \
    "apache-airflow-providers-amazon==${AIRFLOW_AMAZON_PROVIDER_VERSION}" \
    /tmp/smartpipe
