# ==========================================================================
# Dockerfile — AI Calling Platform Python Backend
# ==========================================================================
# Multi-stage build for a lean production image.
#
# Stage 1 (builder): installs Python dependencies into a virtualenv
# Stage 2 (runtime): copies only the virtualenv + source code
#
# The backend service exposes:
#   • HTTP API on port 8000      (FastAPI / Uvicorn)
#   • AudioSocket on TCP 9092    (raw audio stream from Asterisk)
#
# Build:  docker build -t astrike-backend .
# Run:    (managed by docker-compose.yml)
# ==========================================================================

# ------------------------------------------------------------------
# Stage 1: Builder — install dependencies
# ------------------------------------------------------------------
FROM python:3.12-slim AS builder

# Prevent Python from writing .pyc files and enable unbuffered output
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Install build dependencies that some Python packages may need
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
        openssl \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Create a virtualenv so we can cleanly copy it to the runtime stage
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Install Python dependencies
# Copy requirements first for better Docker layer caching — code changes
# won't invalidate the dependency layer.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /tmp/requirements.txt

# Copy the prisma schema file for client generation
COPY prisma/ /tmp/prisma/
RUN prisma generate --schema=/tmp/prisma/schema.prisma

# ------------------------------------------------------------------
# Stage 2: Runtime — lean production image
# ------------------------------------------------------------------
FROM python:3.12-slim AS runtime

# Labels for container metadata
LABEL maintainer="astrike-team" \
      description="AI Calling Platform — Python Backend" \
      version="0.1.0"

# Runtime-only OS dependencies (libpq for psycopg2, openssl for prisma client, etc.)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        libpq5 \
        curl \
        openssl \
        ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Prevent Python from writing .pyc files and enable unbuffered output
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Copy the virtualenv from the builder stage
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Create a non-root user for security
RUN groupadd --gid 1000 appuser && \
    useradd --uid 1000 --gid appuser --shell /bin/bash --create-home appuser

# Application directory
WORKDIR /app

# Copy application source code and prisma schema
COPY src/ ./src/
COPY prisma/ ./prisma/

# Create directories for runtime data (recordings, logs, etc.)
RUN mkdir -p /app/recordings /app/logs && \
    chown -R appuser:appuser /app

# Switch to non-root user
USER appuser

# ------------------------------------------------------------------
# Expose ports
# ------------------------------------------------------------------
# 8000 — FastAPI / Uvicorn HTTP API
# 9092 — AudioSocket TCP server (raw audio from Asterisk)
EXPOSE 8000 9092

# ------------------------------------------------------------------
# Health check
# ------------------------------------------------------------------
# Uvicorn should respond on /health (implement this endpoint in your app)
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# ------------------------------------------------------------------
# Entrypoint
# ------------------------------------------------------------------
# Run Uvicorn with:
#   --host 0.0.0.0     listen on all interfaces (required in Docker)
#   --port 8000         HTTP API port
#   --workers 1         single worker for MVP (increase in production)
#   --log-level info    balanced verbosity
#
# The application module path assumes: src/main.py with `app = FastAPI()`
CMD ["uvicorn", "src.main:app", \
     "--host", "0.0.0.0", \
     "--port", "8000", \
     "--workers", "1", \
     "--log-level", "info"]
