# Slim Debian with Python 3.14: no gcloud SDK, R or bioinformatics tools
FROM python:3.14-slim-trixie

# security updates for the few OS packages present
RUN apt-get update && apt-get upgrade --yes && rm -rf /var/lib/apt/lists/*

# uv, pinned to the version used for development
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /usr/local/bin/uv

# Install kanta package into /opt/kanta-venv, using the image's Python (no download)
ENV UV_PROJECT_ENVIRONMENT="/opt/kanta-venv" \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1
ADD pyproject.toml pyproject.toml
ADD README.md README.md
ADD uv.lock uv.lock
ADD src src
RUN uv sync --python 3.14 --locked --no-cache
ENV PATH="/opt/kanta-venv/bin:$PATH"

# Everything engine.wdl and intake.wdl run is in the kanta package (python -m kanta.<...>): no scripts/ in the image

# python:*-slim defaults to a python prompt; a shell, as with the old bioinformatics base (the WDL tasks give their own command)
CMD ["bash"]
