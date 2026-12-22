FROM python:3.11-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

COPY services/decision/requirements.txt /app/requirements.txt

RUN pip install --no-cache-dir -r /app/requirements.txt

COPY services/decision/density.py /app/services/decision/density.py
COPY services/decision/density_message.py /app/services/decision/density_message.py
COPY services/decision/decision_engine.py /app/services/decision/decision_engine.py
COPY services/decision/decision_service.py /app/services/decision/decision_service.py
COPY services/decision/run_guard.py /app/services/decision/run_guard.py

COPY config/decision_config.json /app/config/decision_config.json

CMD ["python", "-m", "services.decision.decision_service"]
