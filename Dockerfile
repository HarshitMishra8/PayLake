# One image for every PayLake service (relay, ingestor, transformer, monitor, generator).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv

WORKDIR /app
# Dependencies first, so code changes do not invalidate the dependency layer.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY paylake ./paylake
COPY sql ./sql
RUN uv sync --frozen --no-dev

RUN useradd --system --uid 10001 paylake
USER paylake
ENV PATH="/opt/venv/bin:$PATH"
ENTRYPOINT ["paylake"]
