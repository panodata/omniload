# syntax=docker/dockerfile:1

# Development container for omniload. The official Python image provides the
# non-root `vscode` user and the editor integration supporting tools expect.
FROM mcr.microsoft.com/devcontainers/python:3.14

ARG TARGETARCH
ARG TARGETVARIANT
# Keep in sync with the tursodb version in .github/workflows/tests.yml.
ARG TURSODB_VERSION=v0.8.3

ENV DEBIAN_FRONTEND=noninteractive

# Provide the uv package manager from its published image, pinned by digest.
COPY --from=ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f /uv /uvx /usr/local/bin/

# Install the native libraries and ODBC drivers the test suite uses, matching
# the released OCI image. Microsoft publishes the Debian 12 repository also
# for Debian 13.
RUN --mount=type=cache,id=apt-cache-${TARGETARCH}${TARGETVARIANT},target=/var/cache/apt \
    --mount=type=cache,id=apt-lists-${TARGETARCH}${TARGETVARIANT},target=/var/lib/apt \
    set -eu \
    && apt-get update \
    && apt-get install --no-install-recommends --no-install-suggests --yes \
        apt-transport-https ca-certificates curl g++ gcc gnupg libpq-dev unixodbc-dev \
    && curl -fsSL --retry 5 --retry-delay 2 --retry-all-errors --connect-timeout 20 \
        https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor > /usr/share/keyrings/microsoft-prod.gpg \
    && curl -fsSL --retry 5 --retry-delay 2 --retry-all-errors --connect-timeout 20 \
        https://packages.microsoft.com/config/debian/12/prod.list \
        -o /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install --no-install-recommends --no-install-suggests --yes \
        msodbcsql18 odbc-postgresql \
    && sed -i 's/CommLog=1/CommLog=0/' /etc/odbcinst.ini \
    && odbcinst -q -d | grep -qxF '[PostgreSQL Unicode]' \
    && odbcinst -q -d | grep -qxF '[ODBC Driver 18 for SQL Server]'

# Install the pinned tursodb binary used by the remote Turso tests.
RUN set -eu \
    && arch="${TARGETARCH:-$(dpkg --print-architecture)}" \
    && case "${arch}" in \
        amd64) asset=turso_cli-x86_64-unknown-linux-gnu ;; \
        arm64) asset=turso_cli-aarch64-unknown-linux-gnu ;; \
        *) echo "Unsupported architecture for tursodb: ${arch}" >&2; exit 1 ;; \
    esac \
    && base="https://github.com/tursodatabase/turso/releases/download/${TURSODB_VERSION}" \
    && mkdir -p /tmp/tursodb \
    && cd /tmp/tursodb \
    && curl -fsSLO --retry 5 --retry-delay 5 "${base}/${asset}.tar.xz" \
    && curl -fsSLO --retry 5 --retry-delay 5 "${base}/${asset}.tar.xz.sha256" \
    && sha256sum --check "${asset}.tar.xz.sha256" \
    && tar -xJf "${asset}.tar.xz" \
    && install -m 0755 "${asset}/tursodb" /usr/local/bin/tursodb \
    && rm -rf /tmp/tursodb
