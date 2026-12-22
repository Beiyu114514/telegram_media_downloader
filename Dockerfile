FROM python:3.12-slim AS build

WORKDIR /app

# Build deps for any packages needing native compilation (glibc avoids Alpine musl mmap penalties)
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

# Install python deps (including PyTgCrypto & uvloop)
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt


FROM python:3.12-slim AS runtime

LABEL org.opencontainers.image.source="https://github.com/Beiyu114514/telegram_media_downloader"

WORKDIR /app

# Install runtime deps: rclone + timezone database for IANA cron scheduling
RUN apt-get update && apt-get install -y --no-install-recommends rclone tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /app/rclone \
    && ln -sf /usr/bin/rclone /app/rclone/rclone

# Copy installed python deps from build stage
COPY --from=build /usr/local/lib/python3.12/site-packages /usr/local/lib/python3.12/site-packages

# Copy app source code and run as non-root user
RUN useradd -m -u 1000 tdl \
    && mkdir -p /app/downloads /app/log /app/sessions \
    && chown -R tdl:tdl /app/downloads /app/log /app/sessions /app/rclone
COPY --chown=tdl:tdl . /app

USER tdl

CMD ["python", "media_downloader.py"]
