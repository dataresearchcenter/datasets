# pinned by digest so a rebuild doesn't pick up a moved tag, dependabot bumps it
FROM ghcr.io/dataresearchcenter/investigraph:main@sha256:921ab790797cbcde2279b9be123ebd7c4444418c472bceb3bea7f72672d72783 AS upstream

# plyvel and lzip have no wheels for python 3.14: build them here, so the
# compiler stays out of the image
FROM upstream AS wheels

USER root

COPY requirements.txt /tmp/
RUN apt-get -qq update && \
    apt-get install -qq -y --no-install-recommends g++ libleveldb-dev && \
    pip wheel -q --no-cache-dir --no-deps -w /wheels \
        $(grep -E '^(plyvel|lzip)==' /tmp/requirements.txt | cut -d' ' -f1)

# Stage 1: Install Python dependencies (rarely changes)
FROM upstream AS base

USER root

# Copy only files needed for pip install
COPY pyproject.toml setup.py README.md Makefile requirements.txt /datasets/
COPY common /datasets/common

# Create required structure and install
RUN --mount=type=bind,from=wheels,source=/wheels,target=/tmp/wheels \
    apt-get -qq update && \
    apt-get install -qq -y --no-install-recommends libleveldb1d && \
    rm -rf /var/lib/apt/lists/* && \
    mkdir -p /datasets/datasets && \
    pip uninstall -y -q investigraph ftmq memorious4 && \
    pip install -q --no-cache-dir --no-deps /tmp/wheels/*.whl && \
    pip install -q --no-cache-dir --no-deps -r /datasets/requirements.txt && \
    pip install -q --no-cache-dir psycopg-binary==3.3.2 && \
    pip install -q --no-cache-dir --no-deps /datasets && \
    chown -R 1000 /datasets

# Stage 2: Add build tools (changes occasionally)
FROM base AS build-tools

COPY Makefile build_catalog.py /datasets/
COPY catalogs /datasets/catalogs
COPY contrib /datasets/contrib

RUN chown -R 1000 /datasets

# Stage 3: Add datasets (changes frequently)
FROM build-tools AS final

# Copy all datasets preserving directory structure, then flatten
COPY --chown=1000:1000 ./datasets /datasets/_src

# Flatten dataset directories: /datasets/_src/XX/dataset_name -> /datasets/dataset_name
RUN for d in /datasets/_src/*/*; do \
        if [ -d "$d" ]; then \
            name=$(basename "$d"); \
            mv "$d" "/datasets/$name"; \
        fi; \
    done && \
    rm -rf /datasets/_src

RUN mkdir -p /home/1000/.duckdb && chown -R 1000 /home/1000

USER 1000
WORKDIR /datasets
ENTRYPOINT [ "/bin/bash", "-c" ]

ENV HOME=/home/1000

ENV MEMORIOUS_HTTP_TIMEOUT=3600
ENV MEMORIOUS_MAX_RUNTIME=18000
ENV LAKEHOUSE_URI=https://data.openaleph.org
ENV LAKEHOUSE_PUBLIC_URL_PREFIX="https://data.openaleph.org/{{ dataset }}"
