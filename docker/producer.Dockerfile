# Small image for the Python producers (Elexon, Carbon Intensity, chaos).
FROM python:3.12-slim

WORKDIR /app
# Install dependencies first: this layer is cached until requirements.txt changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producers/ producers/
# Print logs immediately instead of buffering them (so `docker compose logs` is live)
ENV PYTHONUNBUFFERED=1
