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
WORKDIR /opt/kanta
# dependencies first (their layer is reused while only the code changes), then the package itself
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --python 3.14 --locked --no-dev --no-install-project --no-cache
COPY src src
RUN uv sync --python 3.14 --locked --no-dev --no-editable --no-cache
# PYTHONUNBUFFERED: print() reaches the task's stdout at once, so a running task's log can be followed
ENV PATH="/opt/kanta-venv/bin:$PATH" \
    PYTHONUNBUFFERED=1
# The reference tables in the image must match the refs lock (kanta/refs/refs.lock.tsv), checked offline on the image's
# own files: a mismatch stops the build, so no image with unverified references is ever pushed.
RUN python -m kanta.refs verify

# The commit the image was built from (docker/build_docker.py passes it): a label, and KANTA_GIT_REV for the run logs.
# Last, so the layers above stay cached from one commit to the next.
ARG GIT_REV=unknown
LABEL org.opencontainers.image.revision="${GIT_REV}"
ENV KANTA_GIT_REV="${GIT_REV}"

# Everything engine.wdl and intake.wdl run is in the kanta package (python -m kanta.<...>), with its data: the engine's
# tables (kanta/engine/data), the external references pinned in kanta/refs/refs.lock.tsv (checked by the engine at
# start), the QC portal's maps. No scripts/, tests/ or published/ in the image. Every task runs from its own working
# directory, so nothing may depend on the current folder.
WORKDIR /

# python:*-slim defaults to a python prompt; a shell, as with the old bioinformatics base (the WDL tasks give their own command)
CMD ["bash"]
