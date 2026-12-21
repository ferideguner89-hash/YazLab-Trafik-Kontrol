FROM python:3.11-slim-bookworm

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV TZ=UTC

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        ca-certificates \
        procps \
    && rm -rf /var/lib/apt/lists/*

COPY services/spark/requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/spark/kafka_test.py /app/kafka_test.py
COPY services/spark/schemas.py /app/schemas.py
COPY services/spark/parsing_test.py /app/parsing_test.py
COPY services/spark/spark_config.py /app/spark_config.py
COPY services/spark/checkpoint_guard.py /app/checkpoint_guard.py
COPY services/spark/spark_config_test.py /app/spark_config_test.py
COPY services/spark/metrics.py /app/metrics.py
COPY services/spark/metrics_test.py /app/metrics_test.py
COPY services/spark/window_metrics.py /app/window_metrics.py
COPY services/spark/window_metrics_test.py /app/window_metrics_test.py
COPY services/spark/configurable_metrics_test.py /app/configurable_metrics_test.py
COPY services/spark/ivysettings.xml /app/ivysettings.xml
COPY services/spark/streaming.py /app/streaming.py
COPY services/spark/window_state.py /app/window_state.py
COPY services/spark/streaming_test.py /app/streaming_test.py
COPY services/spark/density_analysis.py /app/density_analysis.py
COPY services/spark/calibration_batch.py /app/calibration_batch.py
COPY config/streaming_config.json /app/config/streaming_config.json
COPY config/ortak_olcum_tanimi.json /app/config/ortak_olcum_tanimi.json
COPY config/sinyal_plan_katalogu_v2.json /app/config/sinyal_plan_katalogu_v2.json

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092
ENV SPARK_LOCAL_IP=127.0.0.1

CMD ["spark-submit", "--version"]