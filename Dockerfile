FROM rclone/rclone:1.68.1 AS rclone

FROM python:3.12.8-slim-bookworm AS build

WORKDIR /app

# Build deps for any packages needing native compilation (glibc avoids Alpine musl mmap penalties)
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

# Install python deps (including PyTgCrypto & uvloop)
COPY requirements.txt /app/
RUN pip install --no-cache-dir --no-compile -r requirements.txt \
    && SITE="$(python -c 'import site; print(site.getsitepackages()[0])')" \
    && rm -rf "$SITE"/pip "$SITE"/pip-*.dist-info \
              "$SITE"/tzdata "$SITE"/tzdata-*.dist-info \
    && find "$SITE" -type d \( -name test -o -name tests \) -prune -exec rm -rf {} + \
    && find "$SITE" -type f \( -name '*.pyc' -o -name '*.pyo' \) -delete


FROM python:3.12.8-slim-bookworm AS runtime

ARG APP_UID=1000
ARG APP_GID=1000
ARG INSTALL_RCLONE=1

LABEL org.opencontainers.image.source="https://github.com/Beiyu114514/telegram_media_downloader"

WORKDIR /app

# The base image already ships ca-certificates and system tzdata; only create
# the rclone directory here to avoid an extra apt layer.
RUN mkdir -p /app/rclone

# rclone is optional at build time: INSTALL_RCLONE=0 removes ~61 MB for users
# who only download media. The official binary stays pinned to 1.68.1.
RUN --mount=type=bind,from=rclone,source=/usr/local/bin/rclone,target=/tmp/rclone-bin \
    if [ "${INSTALL_RCLONE}" = "1" ]; then \
        install -m 0755 /tmp/rclone-bin /usr/local/bin/rclone \
        && ln -sf /usr/local/bin/rclone /app/rclone/rclone; \
    fi

# Copy installed python deps from build stage
COPY --from=build /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages

# Copy app source code and run as non-root user. Build args allow matching the
# host UID/GID so bind-mounted downloads/config files stay writable.
RUN groupadd -g "${APP_GID}" tdl \
    && useradd -m -u "${APP_UID}" -g "${APP_GID}" tdl \
    && mkdir -p /app/downloads /app/log /app/sessions \
    && chown tdl:tdl /app \
    && chown -R tdl:tdl /app/downloads /app/log /app/sessions /app/rclone
COPY --chown=tdl:tdl . /app

EXPOSE 5000

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER tdl

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:5000/api/v1/meta', timeout=3).status == 200 else 1)"

CMD ["python", "media_downloader.py"]
