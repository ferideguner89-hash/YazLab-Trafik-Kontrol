FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY storage_consumer.py .

USER 10001:10001

ENTRYPOINT ["python", "-u", "/app/storage_consumer.py"]
