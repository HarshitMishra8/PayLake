# One image for every PayLake service (relay, ingestor, transformer, monitor, generator).

# ---- build stage: resolve dependencies into a self-contained virtualenv with uv
FROM python:3.12-slim AS build
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
WORKDIR /app
# Dependencies first, so code changes do not invalidate the dependency layer.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY paylake ./paylake
RUN uv sync --frozen --no-dev --no-editable

# ---- runtime stage: just Python, the virtualenv and the SQL migrations (no uv, no build cache)
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PATH="/opt/venv/bin:$PATH"
COPY --from=build /opt/venv /opt/venv
WORKDIR /app
COPY sql ./sql
# Migrations are located relative to the package; point the installed package at /app/sql.
ENV PAYLAKE_SQL_ROOT=/app/sql
RUN useradd --system --uid 10001 paylake
USER paylake
ENTRYPOINT ["paylake"]
