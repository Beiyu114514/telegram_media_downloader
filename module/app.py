"""Application module"""

# pylint: disable=too-many-lines

import asyncio
import copy
import errno
import functools
import io
import os
import tempfile
import threading
import time
from asyncio import Lock
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Optional, Tuple, Union, cast

from loguru import logger
from ruamel import yaml

from module import fast_download, fast_transport
from module.ad_filter import AdFilterPolicy, AlbumDecisionCache, evaluate_message_ad
from module.cloud_drive import CloudDrive, CloudDriveConfig
from module.filter import Filter
from module.language import Language, set_language
from module.media_filter import MediaFilterPolicy
from module.speed_limiter import set_global_speed_limit_kbps
from utils.format import replace_date_time, validate_title
from utils.meta_data import MetaData


def _atomic_dump_yaml(path: str, data) -> None:
    """Atomically write YAML to path via sibling temp file, fsync, and replace.

    Falls back to in-place overwrite when Docker single-file bind mounts return
    EBUSY/EXDEV on ``os.replace`` or when the parent directory is read-only.
    """
    target_dir = os.path.dirname(os.path.abspath(path)) or "."
    os.makedirs(target_dir, exist_ok=True)
    yaml_dumper = yaml.YAML()
    buf = io.StringIO()
    yaml_dumper.dump(data, buf)
    rendered = buf.getvalue()
    tmp_path: Optional[str] = None
    try:
        fd, tmp_path = tempfile.mkstemp(
            prefix=".tmd_yaml_", suffix=".tmp", dir=target_dir
        )
        with os.fdopen(fd, "w", encoding="utf-8") as yaml_file:
            yaml_file.write(rendered)
            yaml_file.flush()
            os.fsync(yaml_file.fileno())
        os.replace(tmp_path, path)
        return
    except OSError as exc:
        if tmp_path:
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        if exc.errno not in (errno.EBUSY, errno.EXDEV, errno.EACCES, errno.EROFS):
            raise
    except Exception:
        if tmp_path:
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise
    with open(path, "w", encoding="utf-8") as yaml_file:
        yaml_file.write(rendered)
        yaml_file.flush()
        os.fsync(yaml_file.fileno())


_yaml = yaml.YAML()
_MAX_CAPTION_CACHE_PER_CHAT = 500
_MAX_CAPTION_CHATS = 256
# pylint: disable = R0902


_MAX_COUNTED_MESSAGE_IDS = 4096
_MAX_TERMINAL_DOWNLOAD_STATUS = 2048


class _BoundedIdSet:
    """FIFO-bounded set of message IDs preventing unbounded TaskNode growth."""

    __slots__ = ("_max_size", "_items")

    def __init__(self, max_size: int = _MAX_COUNTED_MESSAGE_IDS):
        self._max_size = max(1, int(max_size))
        self._items: OrderedDict = OrderedDict()

    def add(self, item: Any) -> None:
        """Insert ``item`` and evict the oldest ID when exceeding capacity."""
        if item in self._items:
            self._items.move_to_end(item)
            return
        self._items[item] = None
        while len(self._items) > self._max_size:
            self._items.popitem(last=False)

    def discard(self, item: Any) -> None:
        """Remove ``item`` if present."""
        self._items.pop(item, None)

    def clear(self) -> None:
        """Remove all tracked IDs."""
        self._items.clear()

    def __contains__(self, item: Any) -> bool:
        return item in self._items

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self):
        return iter(self._items)

    def __bool__(self) -> bool:
        return bool(self._items)


class DownloadStatus(Enum):
    """Download status"""

    SkipDownload = 1
    SuccessDownload = 2
    FailedDownload = 3
    Downloading = 4
    Paused = 5


class ForwardStatus(Enum):
    """Forward status"""

    SkipForward = 1
    SuccessForward = 2
    FailedForward = 3
    Forwarding = 4
    StopForward = 5
    CacheForward = 6


class UploadStatus(Enum):
    """Upload status"""

    SkipUpload = 1
    SuccessUpload = 2
    FailedUpload = 3
    Uploading = 4


class TaskType(Enum):
    """Task Type"""

    Download = 1
    Forward = 2
    ListenForward = 3


class QueryHandler(Enum):
    """Query handler"""

    StopDownload = 1
    StopForward = 2
    StopListenForward = 3


@dataclass
class UploadProgressStat:
    """Upload task"""

    file_name: str
    total_size: int
    upload_size: int
    start_time: float
    last_stat_time: float
    upload_speed: float


@dataclass
class CloudDriveUploadStat:
    """Cloud drive upload task"""

    file_name: str
    transferred: str
    total: str
    percentage: str
    speed: str
    eta: str


class QueryHandlerStr:
    """Query handler"""

    _strMap = {
        QueryHandler.StopDownload.value: "stop_download",
        QueryHandler.StopForward.value: "stop_forward",
        QueryHandler.StopListenForward.value: "stop_listen_forward",
    }

    @staticmethod
    def get_str(value):
        """
        Get the string value associated with the given value.

        Parameters:
            value (any): The value for which to retrieve the string value.

        Returns:
            str: The string value associated with the given value.
        """
        return QueryHandlerStr._strMap[value]


class TaskNode:
    """Task node"""

    # pylint: disable = R0913,too-many-statements
    def __init__(
        self,
        chat_id: Union[int, str],
        from_user_id: Optional[Union[int, str]] = None,
        reply_message_id: int = 0,
        replay_message: Optional[str] = None,
        upload_telegram_chat_id: Optional[Union[int, str]] = None,
        has_protected_content: bool = False,
        download_filter: Optional[str] = None,
        limit: int = 0,
        start_offset_id: int = 0,
        end_offset_id: int = 0,
        bot=None,
        task_type: TaskType = TaskType.Download,
        task_id: int = 0,
        topic_id: int = 0,
        topic_title: Optional[str] = None,
        config_key=None,
    ):
        self.chat_id = chat_id
        self.from_user_id = from_user_id
        self.upload_telegram_chat_id = upload_telegram_chat_id
        self.reply_message_id = reply_message_id
        self.reply_message = replay_message
        self.has_protected_content = has_protected_content
        self.download_filter = download_filter
        self.limit = limit
        self.start_offset_id = start_offset_id
        self.end_offset_id = end_offset_id
        self.bot = bot
        self.task_id = task_id
        self.task_type = task_type
        self.total_task = 0
        self.total_download_task = 0
        self.failed_download_task = 0
        self.success_download_task = 0
        self.skip_download_task = 0
        self.last_reply_time = time.time()
        self.last_edit_msg: str = ""
        self.total_download_byte = 0
        self.forward_msg_detail_str: str = ""
        self.upload_user: Any = None
        self.total_forward_task: int = 0
        self.success_forward_task: int = 0
        self.failed_forward_task: int = 0
        self.skip_forward_task: int = 0
        self.is_running: bool = False
        self.client: Any = None
        self.upload_success_count: int = 0
        self.is_stop_transmission = False
        self.media_group_ids: dict = {}
        self._media_group_ids_lock: Optional[Lock] = None
        self.download_status: dict = {}
        self.upload_status: dict = {}
        self.upload_stat_dict: dict = {}
        self.topic_id = topic_id
        self.topic_title = topic_title
        self.chat_title: str = ""
        self.config_key = config_key
        self.task_source: Optional[str] = None
        self.last_download_error: str = ""
        self.last_skip_reason: str = ""
        self.download_errors: dict = {}
        self.skip_reasons: dict = {}
        self._counted_message_ids: Any = _BoundedIdSet(_MAX_COUNTED_MESSAGE_IDS)
        self.reply_to_message = None
        self.cloud_drive_upload_stat_dict: dict = {}
        self.job_id: Optional[str] = None
        self.subscription_id: Optional[str] = None
        self.skip_cursor_update: bool = False
        self.dedup_scope: Optional[str] = None
        self.re_download_if_deleted: bool = False
        self.job_completion_callback: Optional[Callable[..., Any]] = None
        self.forward_completion_callback: Optional[Callable[..., Any]] = None
        self.ad_policy_override: Optional[dict] = None
        self.media_filter_override: Optional[dict] = None
        self.media_group_id: str = ""
        self.origin_chat_id: Optional[Union[int, str]] = None
        self.origin_message_id: Optional[int] = None
        self.force_download: bool = False
        self.ad_notice: Optional[dict] = None
        self.album_card_callback: Optional[Callable[..., Any]] = None
        self.keep_local_file: bool = False
        self._config_deleted: bool = False

    @property
    def media_group_ids_lock(self) -> Lock:
        """Return the per-node lock, binding it lazily to the active loop."""
        if self._media_group_ids_lock is None:
            self._media_group_ids_lock = Lock()
        return self._media_group_ids_lock

    @media_group_ids_lock.setter
    def media_group_ids_lock(self, value: Lock) -> None:
        self._media_group_ids_lock = value

    def skip_msg_id(self, msg_id: int):
        """Skip if message id out of range"""
        if self.start_offset_id and msg_id < self.start_offset_id:
            return True

        if self.end_offset_id and msg_id > self.end_offset_id:
            return True

        return False

    def is_finish(self):
        """If is finish"""
        return self.is_stop_transmission or (
            self.is_running
            and self.task_type != TaskType.ListenForward
            and self.total_task == self.total_download_task
        )

    def stop_transmission(self):
        """Stop task"""
        self.is_stop_transmission = True

    def prune_terminal_download_status(
        self,
        *,
        keep_ids: Optional[set] = None,
        max_terminal: int = _MAX_TERMINAL_DOWNLOAD_STATUS,
    ) -> int:
        """Evict terminal Success/Skip entries from ``download_status``.

        Preserves IDs referenced by active ``media_group_ids`` or ``keep_ids``.
        """
        statuses = getattr(self, "download_status", None)
        if not isinstance(statuses, dict) or not statuses:
            return 0
        limit = max(0, int(max_terminal))
        if limit > 0 and len(statuses) <= limit:
            return 0
        protected: set = set(keep_ids) if keep_ids else set()
        groups = getattr(self, "media_group_ids", None)
        if isinstance(groups, dict):
            for group_map in list(groups.values()):
                if isinstance(group_map, dict):
                    protected.update(group_map.keys())
        terminal_keys = [
            msg_id
            for msg_id, status in list(statuses.items())
            if status in (DownloadStatus.SuccessDownload, DownloadStatus.SkipDownload)
            and msg_id not in protected
        ]
        excess = len(terminal_keys) - limit
        if excess <= 0:
            return 0
        removed = 0
        for msg_id in terminal_keys[:excess]:
            if statuses.pop(msg_id, None) is not None:
                removed += 1
        return removed

    def stat(self, status: DownloadStatus):
        """
        Updates the download status of the task.

        Args:
            status (DownloadStatus): The status of the download task.

        Returns:
            None
        """
        if status is DownloadStatus.Paused:
            return
        self.total_download_task += 1
        if status is DownloadStatus.SuccessDownload:
            self.success_download_task += 1
        elif status is DownloadStatus.SkipDownload:
            self.skip_download_task += 1
        else:
            self.failed_download_task += 1

    def stat_forward(self, status: ForwardStatus, count: int = 1):
        """Stat upload"""
        self.total_forward_task += count
        if status is ForwardStatus.SuccessForward:
            self.success_forward_task += count
        elif status is ForwardStatus.SkipForward:
            self.skip_forward_task += count
        else:
            self.failed_forward_task += count

    def can_reply(self):
        """
        Checks if the bot can reply to a message
            based on the time elapsed since the last reply.

        Returns:
            True if the time elapsed since
                the last reply is greater than 1 second, False otherwise.
        """
        cur_time = time.time()
        if cur_time - self.last_reply_time > 1.0:
            self.last_reply_time = cur_time
            return True

        return False


class LimitCall:
    """Limit call"""

    def __init__(
        self,
        max_limit_call_times: int = 0,
        limit_call_times: int = 0,
        last_call_time: float = 0,
    ):
        """
        Initializes the object with the given parameters.

        Args:
            max_limit_call_times (int): The maximum limit of call times allowed.
            limit_call_times (int): The current limit of call times.
            last_call_time (int): The time of the last call.

        Returns:
            None
        """
        self.max_limit_call_times = max_limit_call_times
        self.limit_call_times = limit_call_times
        self.last_call_time = last_call_time

    async def wait(self, node: TaskNode):
        """
        Wait for a certain period of time before continuing execution.

        This function does not take any parameters.

        This function does not return anything.
        """
        while True:
            now = time.monotonic()
            time_span = now - self.last_call_time
            if node.is_stop_transmission:
                break

            if time_span > 60:
                self.limit_call_times = 0
                self.last_call_time = now

            if self.max_limit_call_times <= 0 or (
                self.limit_call_times + 1 <= self.max_limit_call_times
            ):
                self.limit_call_times += 1
                break

            # logger.debug("Waiting for 10 seconds...")
            await asyncio.sleep(1)


class ChatDownloadConfig:
    """Chat Message Download Status"""

    def __init__(self):
        self.ids_to_retry_dict: dict = {}

        # need storage
        self.download_filter: Optional[str] = None
        self.ids_to_retry: list = []
        self.last_read_message_id = 0
        self.total_task: int = 0
        self.finish_task: int = 0
        self.need_check: bool = False
        self.upload_telegram_chat_id: Optional[Union[int, str]] = None
        self.node: TaskNode = TaskNode(0)
        self.chat_id: Union[int, str, None] = None
        self.topic_title: Optional[str] = None
        self.scan_task: Any = None
        self.last_error: str = ""


def get_config(config, key, default=None, val_type=str, verbose=True):
    """
    Retrieves a configuration value from the given `config` dictionary
    based on the specified `key`.

    Args:
        config (dict): A dictionary containing the configuration values.
        key (str): The key of the configuration value to retrieve.
        default (Any, optional): The default value to be returned
            if the `key` is not found.
        val_type (type, optional): The data type of the configuration value.
        verbose (bool, optional): A flag indicating whether to print
            a warning message if the `key` is not found.

    Returns:
        The configuration value associated with the specified `key`,
         converted to the specified `type`. If the `key` is not found,
         the `default` value is returned.
    """
    val = config.get(key, default)
    if val_type is int and isinstance(val, bool):
        if verbose:
            logger.warning(f"{key} is not int")
        return default
    if val_type is yaml.comments.CommentedSeq and isinstance(val, list):
        return val
    if isinstance(val, val_type):
        return val

    if verbose:
        logger.warning(f"{key} is not {val_type.__name__}")

    return default


class Application:  # pylint: disable=too-many-public-methods
    """Application load config and update config."""

    def __init__(  # pylint: disable=too-many-statements
        self,
        config_file: str,
        app_data_file: str,
        application_name: str = "UndefineApp",
    ):
        """
        Init and update telegram media downloader config

        Parameters
        ----------
        config_file: str
            Config file name

        app_data_file: str
            App data file

        application_name: str
            Application Name

        """
        self.config_file: str = config_file
        self.app_data_file: str = app_data_file
        self.application_name: str = application_name
        self.download_filter = Filter()
        self.is_running = True

        self.total_download_task = 0

        self.chat_download_config: dict = {}
        self.chat_starter: Optional[Callable[[Any, Any], Any]] = None
        self.chat_stopper: Optional[Callable[[Any], Any]] = None
        self.chat_semaphore: Optional[asyncio.Semaphore] = None

        self.save_path = os.path.join(os.path.abspath("."), "downloads")
        # Keep temporary downloads on the same filesystem as save_path so
        # finalizing a download is an atomic rename instead of a cross-device copy.
        self.temp_save_path = os.path.join(os.path.abspath("."), "downloads", "temp")
        self.api_id: str = ""
        self.api_hash: str = ""
        self.bot_token: str = ""
        self._chat_id: str = ""
        self.media_types: List[str] = []
        self.file_formats: dict = {}
        self.proxy: dict = {}
        self.restart_program = False
        self.config: dict = {}
        self.app_data: dict = {}
        self.file_path_prefix: List[str] = ["chat_title", "media_datetime"]
        self.file_name_prefix: List[str] = ["message_id", "file_name"]
        self.file_name_prefix_split: str = " - "
        self.log_file_path = os.path.join(os.path.abspath("."), "log")
        self.session_file_path = os.path.join(os.path.abspath("."), "sessions")
        self.cloud_drive_config = CloudDriveConfig()
        self.hide_file_name = False
        self.caption_name_dict: OrderedDict = OrderedDict()
        self.caption_entities_dict: OrderedDict = OrderedDict()
        self.max_concurrent_transmissions: int = 1
        self.download_speed_limit: int = 0
        self.dc_pool_size_cap: int = fast_download.MAX_DC_POOL_SIZE
        self.pipeline_depth: int = fast_download.DEFAULT_PIPELINE_DEPTH
        self.transport_flood_base_delay: int = int(
            fast_download.TRANSPORT_FLOOD_BASE_DELAY
        )
        self.transport_flood_max_delay: int = int(
            fast_download.TRANSPORT_FLOOD_MAX_DELAY
        )
        self.download_byte_budget_mb: int = 0
        self.download_small_bucket: bool = True
        self.download_pacing_ms: int = 0
        self.web_host: str = "127.0.0.1"
        self.web_port: int = 5000
        self.max_download_task: int = 5
        self.max_concurrent_chats: int = 0
        self.language = Language.EN
        self.after_upload_telegram_delete: bool = True
        self.web_login_secret: str = ""
        self.web_cookie_secure: bool = False
        self.debug_web: bool = False
        self.log_level: str = "INFO"
        self.start_timeout: int = 60
        self.allowed_user_ids: yaml.comments.CommentedSeq = yaml.comments.CommentedSeq(
            []
        )
        self.date_format: str = "%Y_%m"
        self.drop_no_audio_video: bool = False
        self.enable_download_txt: bool = False
        self.filter_advertisement_list: yaml.comments.CommentedSeq = (
            yaml.comments.CommentedSeq([])
        )
        self.replace_advertisement_list: yaml.comments.CommentedSeq = (
            yaml.comments.CommentedSeq([])
        )
        self.group_add_advertisement: dict = {}
        self.ad_filter: dict = AdFilterPolicy().to_dict()
        self.default_media_filter: dict = MediaFilterPolicy().to_dict()
        self.dedup_enabled: bool = True
        self.re_download_if_deleted: bool = False
        self.state_db_path: str = ""
        self.album_ad_cache = AlbumDecisionCache()
        self.has_enabled_subscriptions: Optional[Callable[[], bool]] = None
        self.forward_limit_call = LimitCall(max_limit_call_times=33)

        self.loop = fast_transport.create_event_loop()
        asyncio.set_event_loop(self.loop)
        self.config_lock = threading.RLock()
        self._yaml_write_lock = threading.RLock()
        self._persist_gen_lock = threading.Lock()
        self._persist_generation = 0
        self.progress_save_interval = 30
        self.progress_save_every = 50
        self._progress_last_save_time = time.time()
        self._progress_last_finish_count = 0
        self._progress_persist_inflight = False
        self._progress_persist_dirty = False

        self.executor = ThreadPoolExecutor(
            min(32, (os.cpu_count() or 0) + 4), thread_name_prefix="multi_task"
        )

    # pylint: disable = R0915,too-many-locals
    def assign_config(self, _config: dict) -> bool:
        """assign config from str.

        Parameters
        ----------
        _config: dict
            application config dict

        Returns
        -------
        bool
        """
        # pylint: disable = R0912
        # TODO: judge the storage if enough,and provide more path
        if _config.get("save_path") is not None:
            self.save_path = _config["save_path"]
            self.temp_save_path = os.path.join(self.save_path, "temp")
        if _config.get("temp_save_path"):
            self.temp_save_path = _config["temp_save_path"]

        self.api_id = _config["api_id"]
        self.api_hash = _config["api_hash"]
        self.bot_token = _config.get("bot_token", "")

        self.media_types = _config["media_types"]
        self.file_formats = _config["file_formats"]

        self.hide_file_name = _config.get("hide_file_name", False)

        # option
        if _config.get("proxy"):
            self.proxy = _config["proxy"]
        if _config.get("restart_program"):
            self.restart_program = _config["restart_program"]
        if _config.get("file_path_prefix"):
            self.file_path_prefix = _config["file_path_prefix"]
        if _config.get("file_name_prefix"):
            self.file_name_prefix = _config["file_name_prefix"]

        if _config.get("upload_drive"):
            upload_drive_config = _config["upload_drive"]
            if upload_drive_config.get("enable_upload_file"):
                self.cloud_drive_config.enable_upload_file = upload_drive_config[
                    "enable_upload_file"
                ]

            if upload_drive_config.get("rclone_path"):
                self.cloud_drive_config.rclone_path = upload_drive_config["rclone_path"]

            if upload_drive_config.get("remote_dir"):
                self.cloud_drive_config.remote_dir = upload_drive_config["remote_dir"]

            if upload_drive_config.get("before_upload_file_zip"):
                self.cloud_drive_config.before_upload_file_zip = upload_drive_config[
                    "before_upload_file_zip"
                ]

            if upload_drive_config.get("after_upload_file_delete"):
                self.cloud_drive_config.after_upload_file_delete = upload_drive_config[
                    "after_upload_file_delete"
                ]

            if upload_drive_config.get("upload_adapter"):
                self.cloud_drive_config.upload_adapter = upload_drive_config[
                    "upload_adapter"
                ]

        self.file_name_prefix_split = _config.get(
            "file_name_prefix_split", self.file_name_prefix_split
        )
        self.web_host = _config.get("web_host", self.web_host)
        self.web_port = _config.get("web_port", self.web_port)

        # TODO: add check if expression exist syntax error

        max_download_task = _config.get("max_download_task", self.max_download_task)
        if isinstance(max_download_task, int) and not isinstance(
            max_download_task, bool
        ):
            self.max_download_task = max(1, max_download_task)
        else:
            logger.warning("max_download_task is not int")

        max_concurrent_chats = _config.get(
            "max_concurrent_chats", self.max_concurrent_chats
        )
        if isinstance(max_concurrent_chats, int) and not isinstance(
            max_concurrent_chats, bool
        ):
            self.max_concurrent_chats = max(0, max_concurrent_chats)
        else:
            logger.warning("max_concurrent_chats is not int")

        self.max_concurrent_transmissions = max(
            self.max_download_task * 5, fast_download.MAX_DC_POOL_SIZE * 2
        )

        if "max_concurrent_transmissions" in _config:
            raw_transmissions = _config.get("max_concurrent_transmissions")
            if (
                isinstance(raw_transmissions, int)
                and not isinstance(raw_transmissions, bool)
                and raw_transmissions >= 1
            ):
                if raw_transmissions < self.max_download_task:
                    logger.warning(
                        f"max_concurrent_transmissions ({raw_transmissions}) is lower "
                        f"than max_download_task ({self.max_download_task}); raising "
                        f"to {self.max_download_task} to avoid starving workers"
                    )
                    self.max_concurrent_transmissions = self.max_download_task
                else:
                    self.max_concurrent_transmissions = raw_transmissions
            else:
                logger.warning("max_concurrent_transmissions is not a positive int")

        if "download_speed_limit" in _config:
            raw_speed_limit = _config.get("download_speed_limit")
            if (
                isinstance(raw_speed_limit, int)
                and not isinstance(raw_speed_limit, bool)
                and raw_speed_limit >= 0
            ):
                self.download_speed_limit = min(raw_speed_limit, 1048576)
            else:
                logger.warning("download_speed_limit is not a non-negative int")
        set_global_speed_limit_kbps(self.download_speed_limit)

        for key, lo, hi in (
            ("dc_pool_size_cap", 1, fast_download.MAX_DC_POOL_SIZE),
            ("pipeline_depth", 1, fast_download.MAX_PIPELINE_DEPTH),
            ("transport_flood_base_delay", 1, 60),
            ("transport_flood_max_delay", 5, 600),
            ("download_byte_budget_mb", 0, fast_download.MAX_DOWNLOAD_BYTE_BUDGET_MB),
            ("download_pacing_ms", 0, 500),
        ):
            if key in _config:
                raw_val = _config.get(key)
                if (
                    isinstance(raw_val, int)
                    and not isinstance(raw_val, bool)
                    and lo <= raw_val <= hi
                ):
                    setattr(self, key, raw_val)
                else:
                    logger.warning(f"{key} must be an int between {lo} and {hi}")
        self.transport_flood_max_delay = max(
            self.transport_flood_max_delay, self.transport_flood_base_delay
        )
        if "download_small_bucket" in _config:
            raw_small_bucket = _config.get("download_small_bucket")
            if isinstance(raw_small_bucket, bool):
                self.download_small_bucket = raw_small_bucket
            else:
                logger.warning("download_small_bucket must be a bool")
        fast_download.set_transport_config(
            dc_pool_size_cap=self.dc_pool_size_cap,
            pipeline_depth=self.pipeline_depth,
            transport_flood_base_delay=self.transport_flood_base_delay,
            transport_flood_max_delay=self.transport_flood_max_delay,
            download_byte_budget_mb=self.download_byte_budget_mb,
            download_small_bucket=self.download_small_bucket,
            download_pacing_ms=self.download_pacing_ms,
        )

        language = _config.get("language", "EN")
        if isinstance(language, str):
            try:
                self.language = Language[language.upper()]
            except KeyError:
                pass

        self.after_upload_telegram_delete = _config.get(
            "after_upload_telegram_delete", self.after_upload_telegram_delete
        )

        raw_web_secret = _config.get("web_login_secret", self.web_login_secret)
        if raw_web_secret is None:
            self.web_login_secret = ""
        else:
            secret_text = str(raw_web_secret)
            self.web_login_secret = secret_text if secret_text.strip() else ""
        raw_cookie_secure = _config.get("web_cookie_secure", self.web_cookie_secure)
        if isinstance(raw_cookie_secure, str):
            self.web_cookie_secure = raw_cookie_secure.strip().lower() in (
                "1",
                "true",
                "yes",
                "on",
            )
        else:
            self.web_cookie_secure = bool(raw_cookie_secure)
        self.debug_web = _config.get("debug_web", self.debug_web)
        self.log_level = _config.get("log_level", self.log_level)

        self.start_timeout = get_config(
            _config, "start_timeout", self.start_timeout, int
        )

        self.allowed_user_ids = get_config(
            _config,
            "allowed_user_ids",
            self.allowed_user_ids,
            yaml.comments.CommentedSeq,
        )

        self.date_format = get_config(
            _config,
            "date_format",
            self.date_format,
            str,
        )

        self.drop_no_audio_video = get_config(
            _config, "drop_no_audio_video", self.drop_no_audio_video, bool
        )

        self.enable_download_txt = get_config(
            _config, "enable_download_txt", self.enable_download_txt, bool
        )

        self.filter_advertisement_list = get_config(
            _config,
            "filter_advertisement_list",
            self.filter_advertisement_list,
            yaml.comments.CommentedSeq,
        )

        self.replace_advertisement_list = get_config(
            _config,
            "replace_advertisement_list",
            self.replace_advertisement_list,
            yaml.comments.CommentedSeq,
        )

        if _config.get("group_add_advertisement"):
            self.group_add_advertisement = _config["group_add_advertisement"]
        if isinstance(_config.get("ad_filter"), dict):
            self.ad_filter = AdFilterPolicy.from_dict(_config["ad_filter"]).to_dict()
        if isinstance(_config.get("default_media_filter"), dict):
            self.default_media_filter = MediaFilterPolicy.from_dict(
                _config["default_media_filter"]
            ).to_dict()
        if isinstance(_config.get("dedup_enabled"), bool):
            self.dedup_enabled = _config["dedup_enabled"]
        if isinstance(_config.get("re_download_if_deleted"), bool):
            self.re_download_if_deleted = _config["re_download_if_deleted"]
        if isinstance(_config.get("state_db_path"), str):
            self.state_db_path = _config["state_db_path"].strip()
        try:
            # pylint: disable=import-outside-toplevel
            from module import log_stream as _log_stream

            _log_stream.register_app_secrets(self)
        except Exception:
            pass
        try:
            date = datetime(2023, 10, 31)
            date.strftime(self.date_format)
        except Exception as e:
            logger.warning(f"config date format error: {e}")
            self.date_format = "%Y_%m"

        forward_limit = _config.get("forward_limit", None)
        if forward_limit is not None and not isinstance(forward_limit, bool):
            try:
                parsed_limit = int(forward_limit)
                if parsed_limit >= 1:
                    self.forward_limit_call.max_limit_call_times = parsed_limit
            except (TypeError, ValueError):
                pass

        if _config.get("chat"):
            chat = _config["chat"]
            key_counter: dict = {}
            for item in chat:
                if "chat_id" in item:
                    base_id = item["chat_id"]
                    count = key_counter.get(base_id, 0)
                    key_counter[base_id] = count + 1
                    config_key = base_id if count == 0 else f"{base_id}#{count}"
                    cfg = ChatDownloadConfig()
                    cfg.chat_id = base_id
                    cfg.last_read_message_id = item.get("last_read_message_id", 0)
                    cfg.download_filter = item.get("download_filter", "")
                    cfg.upload_telegram_chat_id = item.get(
                        "upload_telegram_chat_id", None
                    )
                    cfg.topic_title = item.get("topic_title", None)
                    self.chat_download_config[config_key] = cfg
        elif _config.get("chat_id"):
            # Compatible with lower versions
            self._chat_id = _config["chat_id"]

            self.chat_download_config[self._chat_id] = ChatDownloadConfig()
            self.chat_download_config[self._chat_id].chat_id = self._chat_id
            self.chat_download_config[self._chat_id].topic_title = _config.get(
                "topic_title", None
            )

            if _config.get("ids_to_retry"):
                self.chat_download_config[self._chat_id].ids_to_retry = _config[
                    "ids_to_retry"
                ]
                for it in self.chat_download_config[self._chat_id].ids_to_retry:
                    self.chat_download_config[self._chat_id].ids_to_retry_dict[
                        it
                    ] = True

            self.chat_download_config[self._chat_id].last_read_message_id = _config[
                "last_read_message_id"
            ]
            download_filter_dict = _config.get("download_filter", None)

            self.config["chat"] = [
                {
                    "chat_id": self._chat_id,
                    "last_read_message_id": self.chat_download_config[
                        self._chat_id
                    ].last_read_message_id,
                }
            ]

            if download_filter_dict and self._chat_id in download_filter_dict:
                self.chat_download_config[self._chat_id].download_filter = (
                    download_filter_dict[self._chat_id]
                )
                self.config["chat"][0]["download_filter"] = download_filter_dict[
                    self._chat_id
                ]

        # pylint: disable = R1733
        for key, value in self.chat_download_config.items():
            self.chat_download_config[key].download_filter = replace_date_time(
                value.download_filter
            )

        return True

    def assign_app_data(self, app_data: dict) -> bool:
        """Assign config from str.

        Parameters
        ----------
        app_data: dict
            application data dict

        Returns
        -------
        bool
        """
        if app_data.get("ids_to_retry"):
            if self._chat_id:
                self.chat_download_config[self._chat_id].ids_to_retry = app_data[
                    "ids_to_retry"
                ]
                for it in self.chat_download_config[self._chat_id].ids_to_retry:
                    self.chat_download_config[self._chat_id].ids_to_retry_dict[
                        it
                    ] = True
                self.app_data.pop("ids_to_retry")
        else:
            if app_data.get("chat"):
                chats = app_data["chat"]
                for chat in chats:
                    if (
                        "chat_id" in chat
                        and chat["chat_id"] in self.chat_download_config
                    ):
                        chat_id = chat["chat_id"]
                        self.chat_download_config[chat_id].ids_to_retry = chat.get(
                            "ids_to_retry", []
                        )
                        for it in self.chat_download_config[chat_id].ids_to_retry:
                            self.chat_download_config[chat_id].ids_to_retry_dict[
                                it
                            ] = True
        return True

    async def upload_file(
        self,
        local_file_path: str,
        progress_callback: Optional[Callable] = None,
        progress_args: tuple = (),
    ) -> bool:
        """Upload file"""

        if not self.cloud_drive_config.enable_upload_file:
            return False

        ret: bool = False
        if self.cloud_drive_config.upload_adapter == "rclone":
            ret = await CloudDrive.rclone_upload_file(
                self.cloud_drive_config,
                self.save_path,
                local_file_path,
                progress_callback,
                progress_args,
            )
        elif self.cloud_drive_config.upload_adapter == "aligo":
            ret = await self.loop.run_in_executor(
                self.executor,
                functools.partial(
                    CloudDrive.aligo_upload_file,
                    self.cloud_drive_config,
                    self.save_path,
                    local_file_path,
                ),
            )

        return ret

    def get_file_save_path(
        self,
        media_type: str,
        chat_title: str,
        media_datetime: str,
        topic_title: Optional[str] = None,
    ) -> str:
        """Get file save path prefix.

        Parameters
        ----------
        media_type: str
            see config.yaml media_types

        chat_title: str
            see channel or group title

        media_datetime: str
            media datetime

        Returns
        -------
        str
            file save path prefix
        """

        res: str = self.save_path
        for prefix in self.file_path_prefix:
            if prefix == "chat_title":
                safe_chat_title = validate_title(str(chat_title))
                res = os.path.join(res, safe_chat_title)
                if topic_title:
                    res = os.path.join(res, validate_title(str(topic_title)))
            elif prefix == "media_datetime":
                res = os.path.join(res, validate_title(str(media_datetime)))
            elif prefix == "media_type":
                res = os.path.join(res, validate_title(str(media_type)))
        base_abs = os.path.abspath(self.save_path)
        res_abs = os.path.abspath(res)
        try:
            if os.path.commonpath([base_abs, res_abs]) != base_abs:
                logger.warning(f"Prevented path traversal in get_file_save_path: {res}")
                return self.save_path
        except ValueError:
            return self.save_path
        return res

    def get_file_name(
        self, message_id: int, file_name: Optional[str], caption: Optional[str]
    ) -> str:
        """Get file save path prefix.

        Parameters
        ----------
        message_id: int
            Message id

        file_name: Optional[str]
            File name

        caption: Optional[str]
            Message caption

        Returns
        -------
        str
            File name
        """

        res: str = ""
        for prefix in self.file_name_prefix:
            if prefix == "message_id":
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{message_id}"
            elif prefix == "file_name" and file_name:
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{file_name}"
            elif prefix == "caption" and caption:
                if res != "":
                    res += self.file_name_prefix_split
                res += f"{caption}"
        if res == "":
            res = f"{message_id}"

        return validate_title(res)

    def need_skip_message(
        self, download_config: ChatDownloadConfig, message_id: int
    ) -> bool:
        """if need skip download message.

        Parameters
        ----------
        chat_id: str
            Config.yaml defined

        message_id: int
            Readily to download message id
        Returns
        -------
        bool
        """
        if message_id in download_config.ids_to_retry_dict:
            return True

        return False

    def exec_filter(self, download_config: ChatDownloadConfig, meta_data: MetaData):
        """
        Executes the filter on the given download configuration.

        Args:
            download_config (ChatDownloadConfig): The download configuration object.
            meta_data (MetaData): The meta data object.

        Returns:
            bool: The result of executing the filter.
        """
        if download_config.download_filter:
            return self.download_filter.eval_with_meta_data(
                meta_data, download_config.download_filter
            )

        return True

    def _chat_entry_keys(self, chat_entries: list) -> Tuple[dict, list]:
        """Map config_key -> list index using the chat_id#N convention."""
        index_by_key: dict = {}
        ordered_keys: list = []
        key_counter: dict = {}
        for pos, entry in enumerate(chat_entries):
            if isinstance(entry, dict) and "chat_id" in entry:
                base_id = entry["chat_id"]
                count = key_counter.get(base_id, 0)
                key_counter[base_id] = count + 1
                cfg_key = base_id if count == 0 else f"{base_id}#{count}"
                index_by_key[cfg_key] = pos
                ordered_keys.append(cfg_key)
        return index_by_key, ordered_keys

    def find_chat_config_key(self, raw_key: Any) -> Optional[Any]:
        """Find an existing chat_download_config key matching raw_key (int or str)."""
        with self.config_lock:
            if raw_key in self.chat_download_config:
                return raw_key
            target = str(raw_key)
            for key in self.chat_download_config:
                if str(key) == target:
                    return key
            return None

    @staticmethod
    def _apply_chat_entry_fields(
        entry: dict, cfg: ChatDownloadConfig, updates: dict
    ) -> None:
        """Apply normalized chat fields to both the YAML entry and runtime config."""
        if "chat_id" in updates:
            entry["chat_id"] = updates["chat_id"]
            cfg.chat_id = updates["chat_id"]
        if "last_read_message_id" in updates:
            entry["last_read_message_id"] = updates["last_read_message_id"]
            cfg.last_read_message_id = updates["last_read_message_id"]
        if "download_filter" in updates:
            filter_val = updates["download_filter"] or ""
            if filter_val:
                entry["download_filter"] = filter_val
            else:
                entry.pop("download_filter", None)
            cfg.download_filter = filter_val
        if "topic_title" in updates:
            topic_val = updates["topic_title"]
            if topic_val:
                entry["topic_title"] = topic_val
            else:
                entry.pop("topic_title", None)
            cfg.topic_title = topic_val or None
        if "upload_telegram_chat_id" in updates:
            upload_val = updates["upload_telegram_chat_id"]
            if upload_val is not None:
                entry["upload_telegram_chat_id"] = upload_val
            else:
                entry.pop("upload_telegram_chat_id", None)
            cfg.upload_telegram_chat_id = upload_val

    def _reindex_chat_configs_locked(
        self, chat_entries: list, survivors: List[ChatDownloadConfig]
    ) -> List[Any]:
        """Rebuild chat_download_config keys and app_data['chat'] after mutations."""
        _, ordered_keys = self._chat_entry_keys(chat_entries)
        rebuilt: dict = {}
        app_chat_entries: list = []
        for new_key, cfg in zip(ordered_keys, survivors):
            rebuilt[new_key] = cfg
            node = getattr(cfg, "node", None)
            if node is not None and getattr(node, "config_key", None) is not None:
                node.config_key = new_key
            app_chat_entries.append(
                {"chat_id": new_key, "ids_to_retry": list(cfg.ids_to_retry)}
            )
        self.chat_download_config = rebuilt
        self.app_data["chat"] = app_chat_entries
        return ordered_keys

    def _snapshot_chat_state_locked(self) -> dict:
        """Capture chat config/data state for rollback if persisting fails."""
        missing = object()
        raw_chat = self.config.get("chat", missing)
        raw_app_chat = self.app_data.get("chat", missing)
        node_keys = []
        for cfg in self.chat_download_config.values():
            node = getattr(cfg, "node", None)
            if node is not None:
                node_keys.append((node, getattr(node, "config_key", None)))
        return {
            "missing": missing,
            "has_chat": raw_chat is not missing,
            "chat_items": (
                copy.deepcopy(list(raw_chat)) if isinstance(raw_chat, list) else missing
            ),
            "has_app_chat": raw_app_chat is not missing,
            "app_chat": (
                copy.deepcopy(raw_app_chat) if raw_app_chat is not missing else missing
            ),
            "chat_download_config": dict(self.chat_download_config),
            "node_keys": node_keys,
        }

    def _restore_chat_state_locked(self, snap: dict) -> None:
        """Restore chat config/data state from a snapshot taken before mutation."""
        if (
            snap["has_chat"]
            and isinstance(self.config.get("chat"), list)
            and snap["chat_items"] is not snap["missing"]
        ):
            self.config["chat"][:] = snap["chat_items"]
        elif not snap["has_chat"]:
            self.config.pop("chat", None)
        if snap["has_app_chat"]:
            self.app_data["chat"] = snap["app_chat"]
        else:
            self.app_data.pop("chat", None)
        self.chat_download_config = snap["chat_download_config"]
        for node, old_key in snap["node_keys"]:
            node.config_key = old_key

    def add_chat_config(self, entry: dict) -> Tuple[Any, ChatDownloadConfig]:
        """Append a new chat entry, sync runtime maps, and persist atomically."""
        with self.config_lock:
            snap = self._snapshot_chat_state_locked()
            chat_entries = self.config.setdefault("chat", [])
            _, existing_keys = self._chat_entry_keys(chat_entries)
            survivors = [self.chat_download_config[k] for k in existing_keys]
            new_entry: dict = {}
            cfg = ChatDownloadConfig()
            self._apply_chat_entry_fields(new_entry, cfg, entry)
            try:
                chat_entries.append(new_entry)
                survivors.append(cfg)
                ordered_keys = self._reindex_chat_configs_locked(
                    chat_entries, survivors
                )
                self._persist_chat_config_locked()
            except Exception:
                self._restore_chat_state_locked(snap)
                raise
            return ordered_keys[-1], cfg

    def update_chat_config_with_reindex(
        self, raw_key: Any, updates: dict
    ) -> Tuple[Any, ChatDownloadConfig, Optional[Any], str, Dict[str, str], bool]:
        """Update a chat entry and return re-index metadata alongside runtime state."""
        with self.config_lock:
            old_key = self.find_chat_config_key(raw_key)
            if old_key is None:
                raise KeyError(raw_key)
            chat_entries = self.config.setdefault("chat", [])
            index_by_key, existing_keys = self._chat_entry_keys(chat_entries)
            entry_idx = index_by_key.get(old_key)
            if entry_idx is None:
                raise KeyError(raw_key)

            snap = self._snapshot_chat_state_locked()
            cfg = self.chat_download_config[old_key]
            old_chat_id = cfg.chat_id
            old_cfg_state = (
                cfg.chat_id,
                cfg.last_read_message_id,
                cfg.download_filter,
                cfg.topic_title,
                cfg.upload_telegram_chat_id,
                list(cfg.ids_to_retry),
                dict(cfg.ids_to_retry_dict),
                cfg.total_task,
                cfg.finish_task,
                cfg.need_check,
                cfg.node,
                cfg.scan_task,
            )
            old_entry_copy = copy.deepcopy(chat_entries[entry_idx])
            chat_id_changed = "chat_id" in updates and updates["chat_id"] != cfg.chat_id
            last_id_changed = (
                "last_read_message_id" in updates
                and updates["last_read_message_id"] != cfg.last_read_message_id
            )
            previous_runtime: Optional[Any] = None
            try:
                survivors = [self.chat_download_config[k] for k in existing_keys]
                self._apply_chat_entry_fields(chat_entries[entry_idx], cfg, updates)
                if chat_id_changed:
                    previous_runtime = SimpleNamespace(
                        node=cfg.node,
                        scan_task=cfg.scan_task,
                        chat_id=old_chat_id,
                        config_key=old_key,
                    )
                    cfg.ids_to_retry = []
                    cfg.ids_to_retry_dict = {}
                    cfg.total_task = 0
                    cfg.finish_task = 0
                    cfg.need_check = False
                    cfg.node = TaskNode(0)
                    cfg.scan_task = None
                elif last_id_changed:
                    # Clear finish_task so _update_config_locked keeps the user's cursor.
                    cfg.total_task = 0
                    cfg.finish_task = 0
                    cfg.need_check = False
                ordered_keys = self._reindex_chat_configs_locked(
                    chat_entries, survivors
                )
                target_pos = existing_keys.index(old_key)
                new_key = ordered_keys[target_pos]
                key_remap = {
                    str(prev_k): str(next_k)
                    for prev_k, next_k in zip(existing_keys, ordered_keys)
                    if str(prev_k) != str(next_k) and prev_k != old_key
                }
                prev_chat_has_survivor = chat_id_changed and any(
                    str(getattr(surv, "chat_id", None)) == str(old_chat_id)
                    for surv in survivors
                )
                self._persist_chat_config_locked()
            except Exception:
                chat_entries[entry_idx] = old_entry_copy
                (
                    cfg.chat_id,
                    cfg.last_read_message_id,
                    cfg.download_filter,
                    cfg.topic_title,
                    cfg.upload_telegram_chat_id,
                    cfg.ids_to_retry,
                    cfg.ids_to_retry_dict,
                    cfg.total_task,
                    cfg.finish_task,
                    cfg.need_check,
                    cfg.node,
                    cfg.scan_task,
                ) = old_cfg_state
                self._restore_chat_state_locked(snap)
                raise
            return (
                new_key,
                cfg,
                previous_runtime,
                str(old_key),
                key_remap,
                chat_id_changed and not prev_chat_has_survivor,
            )

    def update_chat_config(
        self, raw_key: Any, updates: dict
    ) -> Tuple[Any, ChatDownloadConfig, Optional[Any]]:
        """Update an existing chat entry and return (new_key, cfg, previous_runtime)."""
        new_key, cfg, previous_runtime, _, _, _ = self.update_chat_config_with_reindex(
            raw_key, updates
        )
        return new_key, cfg, previous_runtime

    def remove_chat_config_with_reindex(
        self, raw_key: Any
    ) -> Tuple[ChatDownloadConfig, str, Dict[str, str], bool]:
        """Delete a chat entry and return re-index metadata and survivor flag."""
        with self.config_lock:
            old_key = self.find_chat_config_key(raw_key)
            if old_key is None:
                raise KeyError(raw_key)
            chat_entries = self.config.setdefault("chat", [])
            index_by_key, existing_keys = self._chat_entry_keys(chat_entries)
            entry_idx = index_by_key.get(old_key)
            if entry_idx is None:
                raise KeyError(raw_key)

            snap = self._snapshot_chat_state_locked()
            removed_cfg = self.chat_download_config[old_key]
            surviving_old_keys = [k for k in existing_keys if k != old_key]
            survivors = [self.chat_download_config[k] for k in surviving_old_keys]
            try:
                chat_entries.pop(entry_idx)
                ordered_keys = self._reindex_chat_configs_locked(
                    chat_entries, survivors
                )
                key_remap = {
                    str(prev_k): str(next_k)
                    for prev_k, next_k in zip(surviving_old_keys, ordered_keys)
                    if str(prev_k) != str(next_k)
                }
                has_same_chat_survivor = any(
                    str(getattr(surv, "chat_id", None))
                    == str(getattr(removed_cfg, "chat_id", None))
                    for surv in survivors
                )
                self._persist_chat_config_locked()
            except Exception:
                self._restore_chat_state_locked(snap)
                raise
            if not has_same_chat_survivor:
                self.clear_chat_caches(getattr(removed_cfg, "chat_id", None))
            return (
                cast(ChatDownloadConfig, removed_cfg),
                str(old_key),
                key_remap,
                has_same_chat_survivor,
            )

    def remove_chat_config(self, raw_key: Any) -> ChatDownloadConfig:
        """Delete a chat entry, re-index duplicate #N keys, and persist atomically."""
        removed_cfg, _, _, _ = self.remove_chat_config_with_reindex(raw_key)
        return removed_cfg

    # pylint: disable = R0912
    def update_config(self, immediate: bool = True):
        """update config

        Parameters
        ----------
        immediate: bool
            If update config immediate,default True
        """
        with self.config_lock:
            self._update_config_locked(immediate=False)
        if not immediate:
            return
        # Serialize with background snapshot writers, then take a *fresh*
        # snapshot so an immediate save can never be skipped as "stale".
        with self._yaml_write_lock:
            with self.config_lock:
                snapshot = self._prepare_config_snapshot_locked()
            self._write_yaml_snapshots(*snapshot, force=True)

    def persist_config(self, *, force: bool = False) -> None:
        """Persist YAML without blocking the application event loop when active."""
        self._maybe_persist_progress(force=force)

    def _persist_chat_config_locked(self) -> None:
        """Update chat config and persist it off the main loop when possible."""
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is not None and running_loop is self.loop:
            self.update_config(immediate=False)
            self.persist_config(force=True)
        else:
            self.update_config(immediate=True)

    def _prepare_config_snapshot_locked(self) -> tuple[int, str, Any, str, Any]:
        """Build deep-copied YAML snapshots and bump generation under ``config_lock``."""
        gen_lock = getattr(self, "_persist_gen_lock", None)
        if gen_lock is None:
            gen_lock = threading.Lock()
            self._persist_gen_lock = gen_lock
        with gen_lock:
            self._persist_generation = int(getattr(self, "_persist_generation", 0)) + 1
            gen = self._persist_generation
        config_snap = copy.deepcopy(self.config)
        app_data_snap = copy.deepcopy(self.app_data)
        self._progress_last_save_time = time.time()
        self._progress_last_finish_count = sum(
            value.finish_task for value in self.chat_download_config.values()
        )
        return (
            gen,
            self.config_file,
            config_snap,
            self.app_data_file,
            app_data_snap,
        )

    def _write_yaml_snapshots(
        self,
        generation: int,
        config_file: str,
        config_snap: Any,
        app_data_file: str,
        app_data_snap: Any,
        *,
        force: bool = False,
    ) -> None:
        """Write YAML snapshots serially and skip any stale background generation."""
        write_lock = getattr(self, "_yaml_write_lock", None)
        if write_lock is None:
            write_lock = threading.RLock()
            self._yaml_write_lock = write_lock
        gen_lock = getattr(self, "_persist_gen_lock", None)
        with write_lock:
            if gen_lock is not None:
                with gen_lock:
                    current_gen = int(getattr(self, "_persist_generation", 0))
            else:
                current_gen = int(getattr(self, "_persist_generation", 0))
            if not force and generation < current_gen:
                return
            _atomic_dump_yaml(config_file, config_snap)
            _atomic_dump_yaml(app_data_file, app_data_snap)

    # pylint: disable = R0912,too-many-locals
    def _update_config_locked(self, immediate: bool = True):
        """Update config while holding ``config_lock``."""
        chat_entries = self.config.setdefault("chat", [])

        # Build key -> index maps matching assign_config's chat_id#N scheme.
        config_index_by_key, ordered_keys = self._chat_entry_keys(chat_entries)

        app_chat_entries = self.app_data.get("chat")
        if not app_chat_entries and chat_entries:
            app_chat_entries = [{"chat_id": cfg_key} for cfg_key in ordered_keys]
            self.app_data["chat"] = app_chat_entries
        elif app_chat_entries is None:
            app_chat_entries = []
            self.app_data["chat"] = app_chat_entries

        data_index_by_key: dict = {}
        for pos, entry in enumerate(app_chat_entries):
            if isinstance(entry, dict) and "chat_id" in entry:
                data_index_by_key[entry["chat_id"]] = pos

        # pylint: disable = R1733
        for key, value in list(self.chat_download_config.items()):
            # pylint: disable = W0201
            node = value.node
            download_status = dict(getattr(node, "download_status", {}) or {})
            retry_ids = list(value.ids_to_retry)
            unfinished_ids = set(retry_ids)

            for it in retry_ids:
                if download_status.get(it, DownloadStatus.FailedDownload) in [
                    DownloadStatus.SuccessDownload,
                    DownloadStatus.SkipDownload,
                ]:
                    unfinished_ids.discard(it)

            for _idx, _value in list(download_status.items()):
                if _value not in (
                    DownloadStatus.SuccessDownload,
                    DownloadStatus.SkipDownload,
                ):
                    unfinished_ids.add(_idx)

            self.chat_download_config[key].ids_to_retry = list(unfinished_ids)
            prune_fn = getattr(node, "prune_terminal_download_status", None)
            if callable(prune_fn):
                prune_fn(keep_ids=unfinished_ids, max_terminal=0)

            cfg_idx = config_index_by_key.get(key)
            if value.finish_task and cfg_idx is not None:
                chat_entries[cfg_idx]["last_read_message_id"] = (
                    value.last_read_message_id + 1
                )

            data_idx = data_index_by_key.get(key)
            if data_idx is None:
                app_chat_entries.append(
                    {"chat_id": key, "ids_to_retry": value.ids_to_retry}
                )
                data_index_by_key[key] = len(app_chat_entries) - 1
            else:
                app_chat_entries[data_idx]["chat_id"] = key
                app_chat_entries[data_idx]["ids_to_retry"] = value.ids_to_retry

        self.config["save_path"] = self.save_path
        self.config["file_path_prefix"] = self.file_path_prefix

        if self.config.get("ids_to_retry"):
            self.config.pop("ids_to_retry")

        if self.config.get("chat_id"):
            self.config.pop("chat_id")

        if self.config.get("download_filter"):
            self.config.pop("download_filter")

        if self.config.get("last_read_message_id"):
            self.config.pop("last_read_message_id")

        self.config["language"] = self.language.name
        self.config["filter_advertisement_list"] = self.filter_advertisement_list
        self.config["replace_advertisement_list"] = self.replace_advertisement_list
        self.config["group_add_advertisement"] = self.group_add_advertisement
        self.config["ad_filter"] = copy.deepcopy(self.ad_filter)
        self.config["default_media_filter"] = copy.deepcopy(self.default_media_filter)
        self.config["dedup_enabled"] = bool(self.dedup_enabled)
        self.config["re_download_if_deleted"] = bool(self.re_download_if_deleted)
        if self.state_db_path:
            self.config["state_db_path"] = self.state_db_path

        if immediate:
            snapshot = self._prepare_config_snapshot_locked()
            self._write_yaml_snapshots(*snapshot)

    def set_language(self, language: Language):
        """Set Language"""
        self.language = language
        set_language(language)

    def load_config(self):
        """Load user config"""
        with open(
            os.path.join(os.path.abspath("."), self.config_file), encoding="utf-8"
        ) as f:
            config = _yaml.load(f.read())
            if config:
                self.config = config
                self.assign_config(self.config)

        if os.path.exists(os.path.join(os.path.abspath("."), self.app_data_file)):
            with open(
                os.path.join(os.path.abspath("."), self.app_data_file),
                encoding="utf-8",
            ) as f:
                app_data = _yaml.load(f.read())
                if app_data:
                    self.app_data = app_data
                    self.assign_app_data(self.app_data)

    def pre_run(self):
        """before run application do"""
        self.cloud_drive_config.pre_run()
        if not os.path.exists(self.session_file_path):
            os.makedirs(self.session_file_path)
        set_language(self.language)

    def is_match_advertisement(self, caption) -> bool:
        """is match advertisement (legacy substring compatibility check).

        Parameters
        ----------
        caption: str
        """
        for ad in self.filter_advertisement_list:
            if ad in caption:
                return True

        return False

    def get_ad_policy(self, override: Optional[dict] = None) -> AdFilterPolicy:
        """Return effective AdFilterPolicy merged with legacy blacklist keywords."""
        raw = override if isinstance(override, dict) else self.ad_filter
        policy = AdFilterPolicy.from_dict(raw)
        return policy.merge_legacy_keywords(self.filter_advertisement_list)

    def get_media_policy(self, override: Optional[dict] = None) -> MediaFilterPolicy:
        """Return effective structured MediaFilterPolicy."""
        raw = override if isinstance(override, dict) else self.default_media_filter
        return MediaFilterPolicy.from_dict(raw)

    def evaluate_ad_message(
        self,
        message: Any,
        *,
        caption_override: Optional[str] = None,
        policy_override: Optional[dict] = None,
    ):
        """Evaluate a message using layered ad rules with album decision caching."""
        policy = self.get_ad_policy(policy_override)
        chat_obj = getattr(message, "chat", None)
        chat_id = getattr(chat_obj, "id", "")
        group_id = getattr(message, "media_group_id", None)
        raw_caption = (
            caption_override
            if caption_override is not None
            else getattr(message, "caption", None)
        )
        decision = evaluate_message_ad(message, policy, caption_override=raw_caption)
        cache = getattr(self, "album_ad_cache", None)
        if cache is not None and group_id:
            if decision.matched:
                cache.set(chat_id, group_id, decision)
            elif not raw_caption and not getattr(message, "text", None):
                cached = cache.get(chat_id, group_id)
                if cached is not None and cached.matched:
                    return cached
        return decision

    def clear_chat_caches(self, chat_id: Any) -> None:
        """Remove cached album captions, entities, and ad decisions for ``chat_id``."""
        if chat_id is None:
            return
        candidates = (chat_id, str(chat_id))
        for cache_map in (self.caption_name_dict, self.caption_entities_dict):
            if isinstance(cache_map, dict):
                for candidate in candidates:
                    cache_map.pop(candidate, None)
        ad_cache = getattr(self, "album_ad_cache", None)
        clear_fn = getattr(ad_cache, "clear_chat", None)
        if callable(clear_fn):
            clear_fn(chat_id)

    def set_caption_name(
        self,
        chat_id: Union[int, str],
        media_group_id: Optional[Union[int, str]],
        caption: str,
    ):
        """set caption name map

        Parameters
        ----------
        chat_id: str
            Unique identifier for this chat.

        media_group_id: Optional[str]
            The unique identifier of a media message group this message belongs to.

        caption: str
            Caption for the audio, document, photo, video or voice, 0-1024 characters.
        """
        if not media_group_id:
            return

        chat_cache = self.caption_name_dict.get(chat_id)
        if not isinstance(chat_cache, OrderedDict):
            chat_cache = OrderedDict(chat_cache or {})
            self.caption_name_dict[chat_id] = chat_cache
        elif isinstance(self.caption_name_dict, OrderedDict):
            self.caption_name_dict.move_to_end(chat_id)
        while len(self.caption_name_dict) > _MAX_CAPTION_CHATS:
            if isinstance(self.caption_name_dict, OrderedDict):
                self.caption_name_dict.popitem(last=False)
            else:
                self.caption_name_dict.pop(next(iter(self.caption_name_dict)), None)
        chat_cache[media_group_id] = caption
        chat_cache.move_to_end(media_group_id)
        while len(chat_cache) > _MAX_CAPTION_CACHE_PER_CHAT:
            chat_cache.popitem(last=False)

    def get_caption_name(
        self,
        chat_id: Union[int, str],
        media_group_id: Optional[Union[int, str]],
    ) -> Optional[str]:
        """set caption name map
                media_group_id: Optional[str]
            The unique identifier of a media message group this message belongs to.

        caption: str
            Caption for the audio, document, photo, video or voice, 0-1024 characters.
        """

        if (
            not media_group_id
            or chat_id not in self.caption_name_dict
            or media_group_id not in self.caption_name_dict[chat_id]
        ):
            return None

        if isinstance(self.caption_name_dict, OrderedDict):
            self.caption_name_dict.move_to_end(chat_id)
        return str(self.caption_name_dict[chat_id][media_group_id])

    def set_caption_entities(
        self,
        chat_id: Union[int, str],
        media_group_id: Optional[Union[int, str]],
        caption_entities,
    ):
        """
        set caption entities map
        """
        if not media_group_id:
            return

        chat_cache = self.caption_entities_dict.get(chat_id)
        if not isinstance(chat_cache, OrderedDict):
            chat_cache = OrderedDict(chat_cache or {})
            self.caption_entities_dict[chat_id] = chat_cache
        elif isinstance(self.caption_entities_dict, OrderedDict):
            self.caption_entities_dict.move_to_end(chat_id)
        while len(self.caption_entities_dict) > _MAX_CAPTION_CHATS:
            if isinstance(self.caption_entities_dict, OrderedDict):
                self.caption_entities_dict.popitem(last=False)
            else:
                self.caption_entities_dict.pop(
                    next(iter(self.caption_entities_dict)), None
                )
        chat_cache[media_group_id] = caption_entities
        chat_cache.move_to_end(media_group_id)
        while len(chat_cache) > _MAX_CAPTION_CACHE_PER_CHAT:
            chat_cache.popitem(last=False)

    def get_caption_entities(
        self,
        chat_id: Union[int, str],
        media_group_id: Optional[Union[int, str]],
    ):
        """
        get caption entities map
        """
        if (
            not media_group_id
            or chat_id not in self.caption_entities_dict
            or media_group_id not in self.caption_entities_dict[chat_id]
        ):
            return None

        if isinstance(self.caption_entities_dict, OrderedDict):
            self.caption_entities_dict.move_to_end(chat_id)
        return self.caption_entities_dict[chat_id][media_group_id]

    def set_download_id(
        self, node: TaskNode, message_id: int, download_status: DownloadStatus
    ):
        """Set Download status"""
        if download_status is DownloadStatus.SuccessDownload:
            self.total_download_task += 1

        if getattr(node, "task_source", None) == "bot":
            return
        if getattr(node, "skip_cursor_update", False):
            return
        with self.config_lock:
            raw_config_key = getattr(node, "config_key", None)
            config_key = node.chat_id if raw_config_key is None else raw_config_key
            if config_key not in self.chat_download_config:
                if raw_config_key is None and node.chat_id in self.chat_download_config:
                    config_key = node.chat_id
                else:
                    return

            self.chat_download_config[config_key].finish_task += 1

            counted = getattr(node, "_counted_message_ids", None)
            if counted is None:
                counted = _BoundedIdSet(_MAX_COUNTED_MESSAGE_IDS)
                node._counted_message_ids = counted  # pylint: disable=protected-access
            counted.add(message_id)
            if isinstance(counted, set) and len(counted) > _MAX_COUNTED_MESSAGE_IDS:
                overflow = len(counted) - _MAX_COUNTED_MESSAGE_IDS
                for old_id in list(counted)[:overflow]:
                    counted.discard(old_id)

            self.chat_download_config[config_key].last_read_message_id = max(
                self.chat_download_config[config_key].last_read_message_id, message_id
            )
        self._maybe_persist_progress()

    def _finish_bg_persist(
        self, running_loop: Optional[asyncio.AbstractEventLoop]
    ) -> None:
        """Clear in-flight flag and reschedule one save if newer progress arrived."""
        with self.config_lock:
            self._progress_persist_inflight = False
            dirty = bool(getattr(self, "_progress_persist_dirty", False))
            self._progress_persist_dirty = False
        if (
            dirty
            and running_loop is not None
            and not running_loop.is_closed()
            and running_loop.is_running()
        ):
            try:
                running_loop.call_soon_threadsafe(self._flush_dirty_progress)
            except RuntimeError:
                pass

    def _dump_yaml_snapshots_bg(
        self,
        snapshot: tuple[int, str, Any, str, Any],
        running_loop: Optional[asyncio.AbstractEventLoop],
    ) -> None:
        """Write pre-snapshotted YAML files off the event loop."""
        try:
            self._write_yaml_snapshots(*snapshot)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(f"failed to persist download progress: {exc}")
        finally:
            self._finish_bg_persist(running_loop)

    def _persist_progress_bg(
        self, running_loop: Optional[asyncio.AbstractEventLoop] = None
    ) -> None:
        """Run overridden ``update_config`` off-loop with single-flight coalescing."""
        try:
            self.update_config()
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(f"failed to persist download progress: {exc}")
        finally:
            self._finish_bg_persist(running_loop)

    def _flush_dirty_progress(self) -> None:
        """Persist coalesced progress that arrived while an earlier save was in flight."""
        self._maybe_persist_progress(force=True)

    def _maybe_persist_progress(self, *, force: bool = False):
        """Persist progress periodically without blocking an active event loop."""
        if not self.config_file:
            return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        use_snapshot_fast_path = (
            "update_config" not in self.__dict__
            and type(self).update_config is Application.update_config
        )
        snapshot: Optional[tuple[int, str, Any, str, Any]] = None
        with self.config_lock:
            finished = sum(
                value.finish_task for value in self.chat_download_config.values()
            )
            now = time.time()
            if (
                not force
                and now - self._progress_last_save_time < self.progress_save_interval
                and finished - self._progress_last_finish_count
                < self.progress_save_every
            ):
                return
            if running_loop is not None:
                if getattr(self, "_progress_persist_inflight", False):
                    self._progress_persist_dirty = True
                    return
                self._progress_persist_inflight = True
                self._progress_persist_dirty = False
                self._progress_last_save_time = now
                self._progress_last_finish_count = finished
                if use_snapshot_fast_path:
                    self._update_config_locked(immediate=False)
                    snapshot = self._prepare_config_snapshot_locked()
            else:
                self._progress_last_save_time = now
                self._progress_last_finish_count = finished

        if running_loop is not None:
            try:
                if snapshot is not None:
                    running_loop.run_in_executor(
                        self.executor,
                        self._dump_yaml_snapshots_bg,
                        snapshot,
                        running_loop,
                    )
                else:
                    running_loop.run_in_executor(
                        self.executor, self._persist_progress_bg, running_loop
                    )
                return
            except RuntimeError:
                with self.config_lock:
                    self._progress_persist_inflight = False
                    self._progress_persist_dirty = False
                if snapshot is not None:
                    try:
                        self._write_yaml_snapshots(*snapshot)
                    except Exception as exc:  # pragma: no cover - defensive
                        logger.warning(f"failed to persist download progress: {exc}")
                    return

        try:
            self.update_config()
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning(f"failed to persist download progress: {exc}")
