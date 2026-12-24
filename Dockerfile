FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Europe/Moscow

WORKDIR /app

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

RUN mkdir -p /data && python -m py_compile app.py

EXPOSE 8080

CMD ["sh","-c","gunicorn app:app --workers 1 --threads 8 --worker-class gthread --timeout 180 --graceful-timeout 30 --log-level info --access-logfile - --error-logfile - --bind 0.0.0.0:${PORT:-8080}"]
