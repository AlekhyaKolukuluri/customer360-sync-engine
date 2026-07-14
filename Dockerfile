FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV IN_DOCKER=1
ENV DB_HOST=postgres
ENV DB_PORT=5432
CMD ["bash", "scripts/run_pipeline.sh"]
