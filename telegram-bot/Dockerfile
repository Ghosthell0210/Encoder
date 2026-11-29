FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# FFmpeg completo + p7zip-full / unrar (.zip, .rar, .7z) + gcc mínimo para tgcrypto
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    p7zip-full \
    xz-utils \
    gcc \
    libc6-dev \
    ca-certificates \
    && (apt-get install -y --no-install-recommends unrar || apt-get install -y --no-install-recommends unrar-free || true) \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt \
    && (PLAYWRIGHT_BROWSERS_PATH=/app/ms-playwright python -m playwright install chromium --with-deps || PLAYWRIGHT_BROWSERS_PATH=/app/ms-playwright python -m playwright install chromium || true)

COPY . .

CMD ["python", "supervisor.py"]
