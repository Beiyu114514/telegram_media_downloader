<h1 align="center">Telegram Media Downloader</h1>

<p align="center">
  <a href="./README_EN.md">English</a>
  <span> · </span>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/issues">问题反馈</a>
  <span> · </span>
  <a href="https://github.com/Beiyu114514/telegram_media_downloader/releases">发布版本</a>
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

Telegram Media Downloader 是一个跨平台的 Telegram 媒体下载与管理工具：既可以通过 Web 界面实时查看任务，也可以通过 Bot 指令下载、转发媒体，适合个人长期运行或 Docker 自部署。

## 功能特性

- **Web 管理界面**：Vue 3 + Vite 构建，支持浅色 / 深色主题与中英文切换，适配桌面与移动端窄屏，启动后访问 `http://localhost:5000`。
- **实时进度**：通过 SSE 推送下载汇总、实时速度、进度、剩余时间与任务列表。
- **任务管理**：活动 / 排队 / 已暂停 / 失败 / 已完成分类，支持搜索、来源筛选、排序、分页，以及批量暂停、恢复、重试、取消和删除。
- **Bot 指令**：支持通过 Telegram Bot 下发下载 / 转发指令，并在 Web 的 Bot 控制台查看状态。
- **可靠下载**：任务持久化与崩溃恢复、断点续传、失败重试、FloodWait 冷却、优雅退出时保存进度。
- **灵活存储**：自定义目录与文件名规则、媒体类型 / 格式过滤、隐藏文件名、下载过滤器、TXT 记录等。
- **云端上传**：下载后可通过 `rclone` 或 `aligo` 上传到网盘，也可转发到指定 Telegram 会话。
- **网络代理**：支持 SOCKS4 / SOCKS5 / HTTP 代理。
- **Docker 部署**：提供 GHCR 镜像与 `docker-compose.yaml`，开箱即用。

## 界面截图

![Web UI 浅色主题](./screenshot/web_ui.png)

![Web UI 深色主题](./screenshot/web_ui_dark.png)

### 移动端

Web 界面针对手机窄屏提供底部导航与移动端任务卡片布局。

<table>
  <tr>
    <td width="50%"><img src="./screenshot/web_ui_mobile.png" alt="移动端总览"></td>
    <td width="50%"><img src="./screenshot/web_ui_mobile_tasks.png" alt="移动端任务列表"></td>
  </tr>
</table>

## 安装

要求 **Python 3.11 及以上**。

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

安装完成后编辑 `config.yaml` 并运行：

```sh
python3 media_downloader.py
```

## Docker 部署

镜像由 GitHub Actions 自动构建并发布到 GHCR：

```sh
docker pull ghcr.io/beiyu114514/telegram_media_downloader:latest
mkdir -p ~/app && mkdir -p ~/app/log/ && cd ~/app
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/docker-compose.yaml -O docker-compose.yaml
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/config.yaml -O config.yaml
wget https://raw.githubusercontent.com/Beiyu114514/telegram_media_downloader/master/data.yaml -O data.yaml

# 编辑配置与挂载路径
vi config.yaml
vi docker-compose.yaml

# 首次运行需要在前台登录 Telegram 账号，完成后按 Ctrl+C 退出
docker compose run --rm telegram_media_downloader

# 后续后台运行
docker compose up -d
```

也可以直接在仓库目录使用本地构建：

```sh
docker compose up -d --build
```

升级时执行：

```sh
docker pull ghcr.io/beiyu114514/telegram_media_downloader:latest
cd ~/app
docker compose down
docker compose up -d
```

> 不需要云端上传功能时，可在 `docker-compose.yaml` 中将 `INSTALL_RCLONE` 设为 `0`，镜像会省略约 61 MB 的 rclone 二进制。

## 配置说明

所有配置都通过 `config.yaml` 传入。Web 界面设置面板可修改白名单内的常用配置；修改 `max_download_task` 或 `max_concurrent_chats` 后需要重启。

### 获取 API 密钥

1. 访问 [https://my.telegram.org/apps](https://my.telegram.org/apps) 并登录 Telegram 账号。
2. 创建应用，获取 `api_id` 与 `api_hash`。
3. 填入 `config.yaml`。

### 获取聊天 ID

- **网页版 Telegram**：打开会话链接，从类似 `https://web.telegram.org/...?p=...` 的参数中提取 ID；频道/群组通常需要在提取值前加 `-100`。
- **Bot 查询**：可以通过 `@username_to_id_bot` 等工具获取用户、群组或频道 ID。
- 下载收藏夹（Saved Messages）时填写 `me`。

### 示例配置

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

### 主要配置项

- **`api_hash` / `api_id`**：Telegram API 凭证。
- **`bot_token`**：Telegram Bot Token，使用 Bot 功能时必填。
- **`chat`**：要扫描的会话列表。
  - `chat_id`：会话 ID 或 `me`。
  - `download_filter`：下载过滤表达式，例如 `message_date >= 2022-12-01 00:00:00 and message_date <= 2023-01-17 00:00:00`。
  - `last_read_message_id`：从该消息 ID 之后开始扫描；首次使用填 `0`，脚本运行后会自动更新。
  - `topic_title`：可选的论坛话题子目录名；配置该项或过滤器包含 `topic_id == N` 时，文件会保存到 `chat_title/topic_title/...`。
- **`media_types`**：需要下载的媒体类型，例如 `audio`、`document`、`photo`、`video`、`voice`、`animation`、`video_note`。
- **`file_formats`**：按媒体类型限制文件后缀，`all` 表示不过滤。
- **`save_path`**：下载根目录。
- **`temp_save_path`**：临时目录，默认 `<save_path>/temp`，保证下载完成后可原子移动。
- **`file_path_prefix`**：保存路径子目录规则，可组合 `chat_title`、`media_datetime`、`media_type`。
- **`file_name_prefix` / `file_name_prefix_split`**：文件名规则及分隔符，可使用 `message_id`、`file_name`、`caption`。
- **`upload_drive`**：云端上传配置。
  - `enable_upload_file`：是否启用上传，默认 `false`。
  - `remote_dir`：上传目标目录。
  - `upload_adapter`：`rclone` 或 `aligo`。
  - `rclone_path`：`rclone` 可执行文件路径。
  - `before_upload_file_zip` / `after_upload_file_delete`：上传前压缩与上传后删除本地文件。
- **`after_upload_telegram_delete`**：转发到目标 Telegram 会话后删除本地文件，默认 `true`。
- **`hide_file_name`**：在 Web 界面和进度中隐藏真实文件名，仅保留扩展名。
- **`max_download_task`**：最大同时下载任务数，默认 `5`。
- **`max_concurrent_chats`**：同时下载的会话数，`0` 表示不限制。
- **`max_concurrent_transmissions`**：每个客户端的最大并发传输数，默认 `max_download_task * 5`。
- **`web_host` / `web_port`**：Web 服务监听地址与端口，默认 `127.0.0.1:5000`。
- **`web_login_secret`**：网页登录密码。未配置时仅允许本机无登录访问和修改配置；远程访问前请务必配置强密码。
- **`language`**：应用语言，默认 `ZH`，可选 `EN`、`ZH`、`RU`、`UA`。
- **`log_level`**：日志等级，默认 `INFO`。
- **`start_timeout`**：Telegram 客户端启动超时时间（秒）。
- **`allowed_user_ids`**：允许使用 Bot 的用户，`me` 表示登录账号自身。
- **`date_format`**：`media_datetime` 的日期格式，遵循 Python 时间格式。
- **`forward_limit`**：每分钟转发次数限制。
- **`enable_download_txt`**：是否同时下载消息中的 TXT 文件。
- **`filter_advertisement_list`**：消息标题命中任一子串时跳过下载。
- **`replace_advertisement_list`**：上传前从标题中移除的推广子串。
- **`group_add_advertisement`**：目标会话 ID 到附加文案的映射，例如 `{-1001234567890: "@channel"}`。

## 运行与目录结构

```sh
python3 media_downloader.py
```

默认保存路径由 `file_path_prefix` 决定，例如：

```yaml
file_path_prefix:
  - chat_title
  - media_datetime
  - media_type
```

最终路径形如 `save_path/chat_title/media_datetime/media_type`。`file_path_prefix` 为空时所有文件直接保存在 `save_path` 下。

## 可靠性与恢复

- 下载任务持久化到 SQLite / 任务存储，程序崩溃或容器重启后未完成任务会自动恢复。
- 收到 `SIGTERM` 时优雅退出，退出前保存下载进度、`config.yaml` 与 `data.yaml`。
- FloodWait 使用可中断的全局冷却，不会阻塞整个队列；单个文件累计 FloodWait 超过阈值会跳过。
- 下载失败会清理临时文件；目标文件已存在但大小不符时先备份，重试失败后恢复原文件。
- Web 端批量操作支持取消选择、排除任务与异步重试/恢复，避免大任务阻塞请求。

## 代理

在 `config.yaml` 中添加：

```yaml
proxy:
  scheme: socks5
  hostname: 127.0.0.1
  port: 1234
  username: your_username
  password: your_password
```

如果代理不需要认证，省略 `username` 与 `password` 即可。

## 开发与测试

```sh
make dev_install   # 安装 Python 依赖与测试工具
make test          # pytest + coverage：media_downloader、utils、module
make ui_install    # 安装 Web UI 依赖
make ui_test       # 运行 Web UI 单元测试（Vitest）
make ui_build      # 构建 Web UI 到 module/static/ui
make style_check   # mypy + pylint
```

Web UI 源码位于 `web-ui/`（Vue 3 + Vite + TypeScript），构建产物由 Flask 从 `module/static/ui/` 提供。详情见 [web-ui/README.md](./web-ui/README.md)。

## 贡献

欢迎提交 Issue 和 Pull Request。提交前请阅读 [CONTRIBUTING.md](./CONTRIBUTING.md) 并确保测试与代码检查通过；参与贡献即表示同意遵守 [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md)。

## 许可证

本项目采用 [MIT License](./LICENSE)。
