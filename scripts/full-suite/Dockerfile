ARG PYTHON_VERSION=3.13
ARG UV_VERSION=0.8.22
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

FROM python:${PYTHON_VERSION}-slim-bookworm

ARG SOURCE_SHA=unknown
COPY --from=uv /uv /uvx /usr/local/bin/

ENV DEBIAN_FRONTEND=noninteractive \
    HERMES_TEST_SOURCE_SHA=${SOURCE_SHA} \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        cmake \
        curl \
        ffmpeg \
        git \
        libffi-dev \
        libolm-dev \
        libopus0 \
        libsndfile1 \
        openssh-client \
        procps \
        ripgrep \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace
COPY . /workspace

# Dependency acquisition is intentionally confined to image setup. The test
# container is later run with --network none.
RUN uv sync --all-extras --dev --locked \
    && uv pip install --python .venv/bin/python \
        pytest-xdist==3.8.0 \
        pytest-timeout==2.4.0

ENTRYPOINT ["/workspace/scripts/full-suite/run.sh"]
