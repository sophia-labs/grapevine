FROM python:3.12.11-slim@sha256:47ae396f09c1303b8653019811a8498470603d7ffefc29cb07c88f1f8cb3d19f AS build

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

RUN pip install --no-cache-dir uv==0.8.8
WORKDIR /build
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
RUN uv sync --frozen --no-dev

FROM python:3.12.11-slim@sha256:47ae396f09c1303b8653019811a8498470603d7ffefc29cb07c88f1f8cb3d19f

ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    GRAPEVINE_STATE_PATH=/durable/grapevine/grapevine.sqlite \
    GRAPEVINE_HEALTH_HOST=0.0.0.0 \
    GRAPEVINE_HEALTH_PORT=8080

WORKDIR /app
COPY --from=build --chown=65532:65532 /build/.venv ./.venv
COPY --from=build --chown=65532:65532 /build/src ./src

USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["grapevine", "serve"]
