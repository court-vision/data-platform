# The React dashboard (dashboard/) compiles to static files, which the public
# app serves (core/spa.py). bun exists only in this stage: nothing of it, and no
# node_modules, reaches the runtime image.
FROM oven/bun:1.3 AS dashboard
WORKDIR /dashboard
COPY dashboard/package.json dashboard/bun.lock ./
RUN bun install --frozen-lockfile
COPY dashboard/ ./
RUN bun run build


FROM python:3.12-slim-bookworm

# 1. Set environment variables
# PYTHONDONTWRITEBYTECODE: Prevents Python from writing pyc files to disc
# PYTHONUNBUFFERED: Ensures logs are flushed immediately to the stream
# MALLOC_ARENA_MAX: glibc gives each thread that allocates its own memory arena,
#   up to 8 per core of the host (not of the container), and seldom hands freed
#   arena memory back. Pipelines run their blocking work through asyncio.to_thread,
#   so the process grew from ~0.15 GB after a deploy to 0.6-1.2 GB a day later,
#   and Railway bills memory by the minute. Two arenas keep the heap compact.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MALLOC_ARENA_MAX=2

WORKDIR /app

# 2. Install system dependencies required for building Python packages
# - gcc & build-essential: Required to compile psycopg2 and other C-extensions
# - libpq-dev: Required header files for PostgreSQL (psycopg2)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    build-essential \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

# 3. Copy project files and install Python dependencies
COPY pyproject.toml .
COPY requirements.txt .
COPY db/ ./db/
COPY static/ ./static/
COPY utils/ ./utils/
COPY core/ ./core/
COPY schemas/ ./schemas/
COPY api/ ./api/
COPY pipelines/ ./pipelines/
COPY services/ ./services/

# Install Python dependencies from requirements.txt and the local package
RUN pip install --no-cache-dir -r requirements.txt && \
    pip install --no-cache-dir -e .

# 4. Copy remaining application code
COPY main.py .
COPY main_public.py .
COPY entrypoint.sh .
RUN chmod +x entrypoint.sh

# One-off restore of past nights' score snapshots, run by hand in this container
# (scripts/restore_score_snapshots.py). The other scripts are dev tools and stay out.
COPY scripts/restore_score_snapshots.py ./scripts/
COPY scripts/data/ ./scripts/data/

# The built dashboard. Last of the app's layers: a UI-only change leaves the pip
# install above cached.
COPY --from=dashboard /dashboard/dist ./dashboard/dist

# 5. Create a non-root user for security
# Running as root is a security risk. We create a user 'appuser' and switch to it.
RUN useradd -m -u 1000 appuser
USER appuser

# Private port: full app, Railway internal IPv6 only (cron-runner, backend)
# Public port:  dashboard only, routed from data.courtvision.dev via Railway's PORT env var
EXPOSE 8001
EXPOSE 8080

CMD ["./entrypoint.sh"]
