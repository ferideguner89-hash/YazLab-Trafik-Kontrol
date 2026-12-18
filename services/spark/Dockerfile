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
COPY services/spark/metrics.py /app/metrics.py
COPY services/spark/metrics_test.py /app/metrics_test.py
COPY services/spark/window_metrics.py /app/window_metrics.py
COPY services/spark/window_metrics_test.py /app/window_metrics_test.py
COPY services/spark/ivysettings.xml /app/ivysettings.xml

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092
ENV SPARK_LOCAL_IP=127.0.0.1

CMD ["spark-submit", "--version"]