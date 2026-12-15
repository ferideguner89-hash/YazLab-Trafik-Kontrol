FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

COPY services/replay/requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/replay/producer.py /app/producer.py

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:29092
ENV REPLAY_DATA_DIR=/app/data/samples

ENTRYPOINT ["python", "/app/producer.py"]

CMD ["--scenario", "S1", "--speed", "1"]