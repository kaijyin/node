FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY peer_recorder.py /app/peer_recorder.py

ENTRYPOINT ["python3", "-B", "/app/peer_recorder.py"]
