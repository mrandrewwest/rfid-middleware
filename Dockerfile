FROM python:3.11-slim AS base

WORKDIR /app

# Install system dependencies
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libpq-dev && \
    rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY pyproject.toml .
RUN pip install --no-cache-dir .

# Copy application source
COPY src/ src/
COPY config/ config/
COPY alembic/ alembic/
COPY alembic.ini .

# Install the package itself
RUN pip install --no-cache-dir -e .

EXPOSE 8000

CMD ["python", "-m", "rfid_middleware.main"]
