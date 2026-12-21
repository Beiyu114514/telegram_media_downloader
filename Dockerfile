FROM python:3.11.9-alpine AS build

WORKDIR /app

# Build deps for pip packages that need compilation
RUN apk add --no-cache --virtual .build-deps gcc musl-dev

# Install python deps
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

# Install rclone (runtime binary)
RUN apk add --no-cache rclone


FROM python:3.11.9-alpine AS runtime

LABEL org.opencontainers.image.source="https://github.com/Beiyu114514/telegram_media_downloader"

WORKDIR /app

# Copy installed deps from build stage
COPY --from=build /usr/local/lib/python3.11/site-packages /usr/local/lib/python3.11/site-packages

# Copy rclone to the path expected by the app (matches code default: ./rclone/rclone)
COPY --from=build /usr/bin/rclone /app/rclone/rclone

# Install timezone database for IANA cron scheduling (e.g. Asia/Shanghai)
RUN apk add --no-cache tzdata

# Copy app source code and run as non-root user
RUN adduser -D -u 1000 tdl \
    && mkdir -p /app/downloads /app/log /app/sessions \
    && chown -R tdl:tdl /app/downloads /app/log /app/sessions
COPY --chown=tdl:tdl . /app
RUN chown -R tdl:tdl /app/rclone

USER tdl

CMD ["python", "media_downloader.py"]
