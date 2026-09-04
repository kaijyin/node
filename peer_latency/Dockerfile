FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY peer_guard.py /app/peer_guard.py

ENTRYPOINT ["python3", "-B", "/app/peer_guard.py", "record"]
