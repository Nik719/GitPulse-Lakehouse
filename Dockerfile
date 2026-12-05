# GitPulse Lakehouse: one image with Python 3.11, Java 17 (for Spark), PySpark, dbt and DuckDB.
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    GITPULSE_RAW_DIR=/app/data/raw \
    GITPULSE_LAKE_PATH=/app/lake

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps make \
 && rm -rf /var/lib/apt/lists/*
# PySpark finds `java` on PATH, so this works on amd64 and arm64 (Apple Silicon) alike.

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENTRYPOINT ["python", "-m", "gitpulse"]
CMD ["--help"]
