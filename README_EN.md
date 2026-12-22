<h1 align="center">Telegram Media Downloader</h1>

<p align="center">
  <a href="./README.md">简体中文</a>
  <span> · </span>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/issues">Issues</a>
  <span> · </span>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/releases">Releases</a>
</p>

<p align="center">
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/actions/workflows/unittest.yml">
    <img alt="Unittest" src="https://github.com/Beiyu114514/telegram_media_downloader/actions/workflows/unittest.yml/badge.svg">
  </a>
  <a href="https://codecov.io/gh/Beiyu114514/telegram_media_downloader">
    <img alt="Coverage" src="https://codecov.io/gh/Beiyu114514/telegram_media_downloader/branch/master/graph/badge.svg">
  </a>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/blob/master/LICENSE">
    <img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-blue.svg">
  </a>
  <a href="https://github.com/python/black">
    <img alt="Code style: black" src="https://img.shields.io/badge/code%20style-black-000000.svg">
  </a>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/releases">
    <img alt="Release" src="https://img.shields.io/github/v/release/Beiyu114514/telegram_media_downloader?display_name=tag">
  </a>
</p>

Telegram Media Downloader is a cross-platform tool for downloading and managing Telegram media. Use the Web UI to monitor live progress, or control downloads through Telegram bot commands. It is suitable for long-running personal deployments and Docker self-hosting.

## Features

- **Web UI**: Built with Vue 3 + Vite, with light/dark themes and Chinese/English UI, responsive for desktop and mobile screens. Open `http://localhost:5000` after startup.
- **Live updates**: SSE pushes summary stats, live speed, per-task progress, ETA and task lists.
- **Task management**: Active / queued / paused / failed / completed views with search, source filtering, sorting, pagination and batch pause/resume/retry/cancel/delete.
- **Bot commands**: Download or forward media through a Telegram bot, with status available in the Web Bot Console.
- **Reliable downloads**: Persistent task state, crash recovery, resumable downloads, retry handling, FloodWait cooldown and graceful shutdown.
- **Flexible storage**: Custom directory and file name rules, media type/format filters, hidden file names, download filters and TXT records.
- **Cloud upload**: Upload finished files through `rclone` or `aligo`, or forward them to a target Telegram chat.
- **Proxy support**: SOCKS4, SOCKS5 and HTTP proxies.
- **Docker deployment**: GHCR image and `docker-compose.yaml` included.

## Screenshots

![Web UI light theme](./screenshot/web_ui.png)

![Web UI dark theme](./screenshot/web_ui_dark.png)

### Mobile

The Web UI includes a mobile layout with bottom navigation and task cards for narrow screens.

<table>
  <tr>
    <td width="50%"><img src="./screenshot/web_ui_mobile.png" alt="Mobile overview"></td>
    <td width="50%"><img src="./screenshot/web_ui_mobile_tasks.png" alt="Mobile task list"></td>
  </tr>
</table>

## Installation

Requires **Python 3.11+**.

### Linux / macOS

```sh
git clone https://github.com/Beiyu114514/telegram_media_downloader.git
cd telegram_media_downloader
make install
```

### Windows

```sh
git clone https://github.com/Beiyu114514/telegram_media_downloader.git
cd telegram_media_downloader
pip3 install -r requirements.txt
```

Edit `config.yaml`, then run:

```sh
python3 media_downloader.py
```

## Docker

Images are built and published to GHCR by GitHub Actions:

```sh
docker pull ghcr.io/beiyu114514/telegram_media_downloader:latest
mkdir -p ~/app && mkdir -p ~/app/log/ && cd ~/app
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/docker-compose.yaml -O docker-compose.yaml
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/config.yaml -O config.yaml
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/data.yaml -O data.yaml

# Edit configuration and mounted paths
vi config.yaml
vi docker-compose.yaml

# First run: log in to Telegram in the foreground, then press Ctrl+C
docker compose run --rm telegram_media_downloader

# Run in the background
docker compose up -d
```

Or build locally from the repository:

```sh
docker compose up -d --build
```

Upgrade:

```sh
docker pull ghcr.io/beiyu114514/telegram_media_downloader:latest
cd ~/app
docker compose down
docker compose up -d
```

> Set `INSTALL_RCLONE=0` in `docker-compose.yaml` if you do not need cloud uploads. This removes the ~61 MB rclone binary from the image.

## Configuration

All configuration is passed through `config.yaml`. The Web UI settings panel can edit a whitelisted subset of options; restart after changing `max_download_task` or `max_concurrent_chats`.

### API credentials

1. Visit [https://my.telegram.org/apps](https://my.telegram.org/apps) and sign in with your Telegram account.
2. Create an application to obtain `api_id` and `api_hash`.
3. Add them to `config.yaml`.

### Chat IDs

- **Telegram Web**: Open a chat URL and extract the ID from the `?p=...` parameter. Channels and groups usually need a `-100` prefix.
- **Bot lookup**: Use a helper bot such as `@username_to_id_bot` to look up user, group or channel IDs.
- Use `me` for Saved Messages.

### Example configuration

```yaml
api_hash: your_api_hash
api_id: your_api_id
bot_token: your_bot_token
chat:
  - chat_id: telegram_chat_id
    last_read_message_id: 0
    download_filter: message_date >= 2022-12-01 00:00:00 and message_date <= 2023-01-17 00:00:00
  - chat_id: telegram_chat_id_2
    last_read_message_id: 0
ids_to_retry: []
media_types:
  - audio
  - document
  - photo
  - video
  - voice
  - animation
file_formats:
  audio:
    - all
  document:
    - pdf
    - epub
  video:
    - mp4
save_path: /downloads
temp_save_path: /downloads/temp
file_path_prefix:
  - chat_title
  - media_datetime
upload_drive:
  enable_upload_file: false
  remote_dir: drive:/telegram
  upload_adapter: rclone
  rclone_path: /usr/bin/rclone
  before_upload_file_zip: false
  after_upload_file_delete: false
after_upload_telegram_delete: true
hide_file_name: false
file_name_prefix:
  - message_id
  - file_name
file_name_prefix_split: ' - '
max_download_task: 5
max_concurrent_chats: 5
max_concurrent_transmissions: 25
web_host: 127.0.0.1
web_port: 5000
web_login_secret: ''
debug_web: false
log_level: INFO
start_timeout: 60
language: ZH
allowed_user_ids:
  - 'me'
date_format: '%Y_%m'
forward_limit: 33
enable_download_txt: false
filter_advertisement_list: []
replace_advertisement_list: []
group_add_advertisement: {}
```

### Key options

- **`api_hash` / `api_id`**: Telegram API credentials.
- **`bot_token`**: Telegram Bot Token, required for bot features.
- **`chat`**: Chats to scan.
  - `chat_id`: Chat ID or `me`.
  - `download_filter`: Filter expression, e.g. `message_date >= 2022-12-01 00:00:00 and message_date <= 2023-01-17 00:00:00`.
  - `last_read_message_id`: Start scanning after this message ID; use `0` on first run. Updated automatically.
  - `topic_title`: Optional forum topic folder; files are saved under `chat_title/topic_title/...`.
- **`media_types`**: Media types to download (`audio`, `document`, `photo`, `video`, `voice`, `animation`, `video_note`).
- **`file_formats`**: Restrict extensions per media type; `all` means no restriction.
- **`save_path`**: Download root directory.
- **`temp_save_path`**: Temporary directory, defaults to `<save_path>/temp`, allowing atomic moves after completion.
- **`file_path_prefix`**: Path segments such as `chat_title`, `media_datetime`, `media_type`.
- **`file_name_prefix` / `file_name_prefix_split`**: Name segments and separator, supporting `message_id`, `file_name`, `caption`.
- **`upload_drive`**: Cloud upload settings.
  - `enable_upload_file`: Enable uploads, default `false`.
  - `remote_dir`: Target remote directory.
  - `upload_adapter`: `rclone` or `aligo`.
  - `rclone_path`: Path to the `rclone` executable.
  - `before_upload_file_zip` / `after_upload_file_delete`: Zip before upload and delete local file after upload.
- **`after_upload_telegram_delete`**: Delete the local file after forwarding to a Telegram chat, default `true`.
- **`hide_file_name`**: Mask real file names in the Web UI and progress output, keeping only the extension.
- **`max_download_task`**: Maximum concurrent downloads, default `5`.
- **`max_concurrent_chats`**: Concurrent chats limit; `0` means unlimited.
- **`max_concurrent_transmissions`**: Max concurrent transfers per client, default `max_download_task * 5`.
- **`web_host` / `web_port`**: Web server bind address and port, default `127.0.0.1:5000`.
- **`web_login_secret`**: Web login password. Without it only local requests may change settings or control downloads; configure a strong password before exposing the UI remotely.
- **`language`**: Application language, default `ZH`; supports `EN`, `ZH`, `RU`, `UA`.
- **`log_level`**: Log level, default `INFO`.
- **`start_timeout`**: Telegram client startup timeout in seconds.
- **`allowed_user_ids`**: Telegram users allowed to control the bot; `me` means the logged-in account.
- **`date_format`**: Python date format for `media_datetime`.
- **`forward_limit`**: Per-minute forward rate limit.
- **`enable_download_txt`**: Download TXT files attached to messages.
- **`filter_advertisement_list`**: Skip messages whose captions match any listed substring.
- **`replace_advertisement_list`**: Substrings removed from captions before upload.
- **`group_add_advertisement`**: Map of destination chat ID to appended caption text, e.g. `{-1001234567890: "@channel"}`.

## Running and output paths

```sh
python3 media_downloader.py
```

The output path is controlled by `file_path_prefix`, for example:

```yaml
file_path_prefix:
  - chat_title
  - media_datetime
  - media_type
```

Files are saved under `save_path/chat_title/media_datetime/media_type`. If `file_path_prefix` is empty, all files are stored directly under `save_path`.

## Reliability and recovery

- Task state is persisted (SQLite / task storage), so unfinished tasks recover after crashes or container restarts.
- Graceful shutdown on `SIGTERM` saves download progress, `config.yaml` and `data.yaml`.
- FloodWait uses a global interruptible cooldown without blocking the whole queue; tasks exceeding the cumulative FloodWait threshold are skipped.
- Failed downloads clean temporary files; mismatched existing files are backed up and restored if a retry still fails.
- Web batch actions support exclusions, cancellation and asynchronous retry/resume to avoid blocking HTTP requests.

## Proxy

Add the following to `config.yaml`:

```yaml
proxy:
  scheme: socks5
  hostname: 127.0.0.1
  port: 1234
  username: your_username
  password: your_password
```

Omit `username` and `password` when the proxy does not require authentication.

## Development and testing

```sh
make dev_install   # install Python dependencies and test tools
make test          # pytest + coverage for media_downloader, utils and module
make ui_install    # install Web UI dependencies
make ui_test       # run Web UI unit tests (Vitest)
make ui_build      # build Web UI assets into module/static/ui
make style_check   # mypy + pylint
```

The Web UI source lives in `web-ui/` (Vue 3 + Vite + TypeScript), and built assets are served by Flask from `module/static/ui/`. See [web-ui/README.md](./web-ui/README.md).

## Contributing

Issues and pull requests are welcome. Please read [CONTRIBUTING.md](./CONTRIBUTING.md), run tests and checks before submitting, and follow [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md).

## License

Licensed under the [MIT License](./LICENSE).
