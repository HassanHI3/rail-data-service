# Built for arm64 (Graviton): Fargate is ~20% cheaper on ARM.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src

WORKDIR /app
COPY ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/rail_data ./src/rail_data

RUN useradd --system --uid 10001 app
USER app

CMD ["python", "-m", "rail_data.ingestor"]
