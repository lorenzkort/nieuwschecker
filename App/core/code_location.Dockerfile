FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim
WORKDIR /opt/dagster/app

COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-install-project --no-install-package defs

COPY . .
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen

ENV PYTHONPATH=/opt/dagster/app
EXPOSE 4000
CMD ["uv", "run", "dagster", "code-server", "start", "-h", "0.0.0.0", "-p", "4000", \
     "-f", "/opt/dagster/app/codelocation/definitions.py", \
     "--working-directory", "/opt/dagster/app/codelocation"]