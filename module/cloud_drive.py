"""provide upload cloud drive"""

import asyncio
import functools
import importlib
import inspect
import os
import posixpath
import re
import tempfile
import threading
from asyncio import subprocess
from collections import OrderedDict
from typing import Any, Callable, Optional
from zipfile import ZIP_DEFLATED, ZipFile

from loguru import logger

from utils import platform


def _safe_remove(path: str):
    """Best-effort file removal ignoring missing files."""
    if not path:
        return
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def _build_remote_dir(
    base_remote_dir: str, save_path: str, local_file_path: str
) -> str:
    """Compute a normalized POSIX remote directory path without traversal."""
    local_dir = os.path.dirname(os.path.abspath(local_file_path))
    rel_dir = ""
    if save_path:
        abs_save = os.path.abspath(save_path)
        try:
            if os.path.commonpath([abs_save, local_dir]) != abs_save:
                raise ValueError(
                    f"local file path {local_file_path!r} "
                    f"is outside save_path {save_path!r}"
                )
            rel_dir = os.path.relpath(local_dir, abs_save)
        except ValueError as exc:
            raise ValueError(
                f"cannot resolve relative remote directory for {local_file_path!r}"
            ) from exc
    if rel_dir in ("", "."):
        rel_posix = ""
    else:
        rel_posix = rel_dir.replace("\\", "/")

    base_posix = (base_remote_dir or "").replace("\\", "/")
    # Preserve rclone remote prefix (e.g. "gdrive:path") if present.
    prefix = ""
    rest = base_posix
    if ":" in base_posix:
        colon_idx = base_posix.index(":")
        if "/" not in base_posix[:colon_idx]:
            prefix = base_posix[: colon_idx + 1]
            rest = base_posix[colon_idx + 1 :]

    parts = [p for p in (rest.split("/") + rel_posix.split("/")) if p and p != "."]
    if any(p == ".." for p in parts):
        raise ValueError(f"remote path contains traversal segment: {parts}")

    leading_slash = rest.startswith("/") and not prefix
    joined = posixpath.join(*parts) if parts else ""
    if prefix:
        result = f"{prefix}{joined}"
    elif leading_slash:
        result = f"/{joined}" if joined else "/"
    else:
        result = joined

    if not result.endswith("/"):
        result += "/"
    return result


def _strip_aligo_path(remote_dir: str) -> str:
    """Return a clean absolute POSIX folder path for aligo."""
    parts = [
        p for p in (remote_dir or "").replace("\\", "/").split("/") if p and p != "."
    ]
    if any(p == ".." for p in parts):
        raise ValueError(f"remote path contains traversal segment: {parts}")
    return "/" + "/".join(parts) if parts else "/"


MAX_DIR_CACHE_SIZE = 2048


def _cache_dir_entry(
    drive_config: "CloudDriveConfig", remote_dir: str, value: Any
) -> None:
    """Insert a remote directory cache entry while enforcing LRU size cap."""
    cache = drive_config.dir_cache
    cache[remote_dir] = value
    if isinstance(cache, OrderedDict):
        cache.move_to_end(remote_dir)
    while len(cache) > MAX_DIR_CACHE_SIZE:
        if isinstance(cache, OrderedDict):
            cache.popitem(last=False)
        else:
            cache.pop(next(iter(cache)), None)


# pylint: disable = R0902
class CloudDriveConfig:
    """Rclone Config"""

    def __init__(
        self,
        enable_upload_file: bool = False,
        before_upload_file_zip: bool = False,
        after_upload_file_delete: bool = True,
        rclone_path: Optional[str] = None,
        remote_dir: str = "",
        upload_adapter: str = "rclone",
    ):
        self.enable_upload_file = enable_upload_file
        self.before_upload_file_zip = before_upload_file_zip
        self.after_upload_file_delete = after_upload_file_delete
        self.rclone_path = (
            rclone_path
            if rclone_path is not None
            else os.path.join(
                os.path.abspath("."), "rclone", f"rclone{platform.get_exe_ext()}"
            )
        )
        self.remote_dir = remote_dir
        self.upload_adapter = upload_adapter
        self.dir_cache: OrderedDict = OrderedDict()  # for remote mkdir
        self.total_upload_success_file_count = 0
        self.aligo = None
        self._state_lock = threading.Lock()

    def pre_run(self):
        """pre run init aligo"""
        if self.enable_upload_file and self.upload_adapter == "aligo":
            CloudDrive.init_upload_adapter(self)


class CloudDrive:
    """rclone support"""

    @staticmethod
    def init_upload_adapter(drive_config: CloudDriveConfig):
        """Initialize the upload adapter."""
        if drive_config.upload_adapter == "aligo":
            Aligo = importlib.import_module("aligo").Aligo
            drive_config.aligo = Aligo()

    @staticmethod
    async def _terminate_process(proc: Optional[Any]) -> None:
        """Terminate and reap a still-running rclone child process safely."""
        if proc is None or proc.returncode is not None:
            return
        try:
            proc.terminate()
        except ProcessLookupError:
            return
        except Exception:
            try:
                proc.kill()
            except Exception:
                return
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            try:
                proc.kill()
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except Exception:
                pass
        except BaseException:
            try:
                proc.kill()
            except Exception:
                pass
            raise

    @staticmethod
    async def rclone_mkdir(drive_config: CloudDriveConfig, remote_dir: str) -> bool:
        """Create remote directory with rclone without shell interpolation."""
        target = remote_dir if remote_dir.endswith("/") else f"{remote_dir}/"
        proc: Optional[Any] = None
        try:
            proc = await asyncio.create_subprocess_exec(
                drive_config.rclone_path,
                "mkdir",
                "--",
                target,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            stdout, _ = await proc.communicate()
            if proc.returncode != 0:
                detail = (stdout or b"").decode(errors="replace").strip()
                logger.error(
                    f"rclone mkdir {target} failed (rc={proc.returncode}): {detail}"
                )
                return False
            return True
        finally:
            await CloudDrive._terminate_process(proc)

    @staticmethod
    def aligo_mkdir(drive_config: CloudDriveConfig, remote_dir: str) -> Optional[str]:
        """Create remote directory segments in aligo and return the folder ID."""
        if not drive_config.aligo:
            return None
        clean_path = _strip_aligo_path(remote_dir)
        existing = drive_config.aligo.get_folder_by_path(clean_path)
        if existing:
            return getattr(existing, "file_id", None) or (
                existing.get("file_id") if isinstance(existing, dict) else None
            )

        segments = [seg for seg in clean_path.split("/") if seg]
        if not segments:
            return "root"

        parent_id = None
        current_path = ""
        folder_id = None
        for seg in segments:
            current_path = f"{current_path}/{seg}"
            folder = drive_config.aligo.get_folder_by_path(current_path)
            if folder:
                folder_id = getattr(folder, "file_id", None) or (
                    folder.get("file_id") if isinstance(folder, dict) else None
                )
            else:
                kwargs = {"name": seg, "check_name_mode": "refuse"}
                if parent_id:
                    kwargs["parent_file_id"] = parent_id
                created = drive_config.aligo.create_folder(**kwargs)
                folder_id = getattr(created, "file_id", None) or (
                    created.get("file_id") if isinstance(created, dict) else None
                )
            if not folder_id:
                return None
            parent_id = folder_id
        return folder_id

    @staticmethod
    def zip_file(local_file_path: str) -> str:
        """Zip local file into a separate temporary archive without overwriting input."""
        base_name = os.path.basename(local_file_path)
        stem = os.path.splitext(base_name)[0]
        target_dir = os.path.dirname(os.path.abspath(local_file_path))
        if not os.path.isdir(target_dir):
            target_dir = tempfile.gettempdir()
        fd, zip_file_name = tempfile.mkstemp(
            prefix=f"{stem}_", suffix=".zip", dir=target_dir
        )
        os.close(fd)
        try:
            with ZipFile(zip_file_name, "w", compression=ZIP_DEFLATED) as zip_writer:
                zip_writer.write(local_file_path, arcname=base_name)
        except Exception:
            _safe_remove(zip_file_name)
            raise
        return zip_file_name

    # pylint: disable = R0914,too-many-nested-blocks
    @staticmethod
    async def rclone_upload_file(
        drive_config: CloudDriveConfig,
        save_path: str,
        local_file_path: str,
        progress_callback: Optional[Callable] = None,
        progress_args: tuple = (),
    ) -> bool:
        """Use Rclone to upload a file without invoking a shell."""
        zip_file_path: str = ""
        proc: Optional[Any] = None
        try:
            remote_dir = _build_remote_dir(
                drive_config.remote_dir, save_path, local_file_path
            )
            lock = getattr(drive_config, "_state_lock", None)
            cached = (
                drive_config.dir_cache.get(remote_dir)
                if lock is None
                else _locked_get(lock, drive_config.dir_cache, remote_dir)
            )
            if not cached:
                ok = await CloudDrive.rclone_mkdir(drive_config, remote_dir)
                if not ok:
                    return False
                if lock is None:
                    _cache_dir_entry(drive_config, remote_dir, True)
                else:
                    with lock:
                        _cache_dir_entry(drive_config, remote_dir, True)

            file_path = local_file_path
            if drive_config.before_upload_file_zip:
                zip_file_path = await asyncio.to_thread(
                    CloudDrive.zip_file, local_file_path
                )
                file_path = zip_file_path

            proc = await asyncio.create_subprocess_exec(
                drive_config.rclone_path,
                "copy",
                "--create-empty-src-dirs",
                "--ignore-existing",
                "--progress",
                "--",
                os.path.abspath(file_path),
                remote_dir,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            pattern = r"Transferred:\s*(.*?) / (.*?), (.*?)%, (.*?/s)?, ETA (.*?)$"
            if proc.stdout:
                async for output in proc.stdout:
                    raw = output.decode(errors="replace")
                    for line in re.split(r"[\r\n]+", raw):
                        s = line.strip()
                        if not s:
                            continue
                        logger.debug(f"rclone: {s}")
                        transferred_match = re.search(pattern, s)
                        if transferred_match and progress_callback is not None:
                            func = functools.partial(
                                progress_callback,
                                transferred_match.group(1),
                                transferred_match.group(2),
                                transferred_match.group(3),
                                transferred_match.group(4),
                                transferred_match.group(5),
                                *progress_args,
                            )
                            if inspect.iscoroutinefunction(progress_callback):
                                await func()
                            else:
                                func()

            rc = await proc.wait()
            if rc != 0:
                logger.error(f"upload file {local_file_path} failed (rc={rc})")
                return False

            logger.info(f"upload file {local_file_path} success")
            if lock is None:
                drive_config.total_upload_success_file_count += 1
            else:
                with lock:
                    drive_config.total_upload_success_file_count += 1
            if drive_config.after_upload_file_delete:
                _safe_remove(local_file_path)
            return True
        except Exception as e:
            logger.error(f"{e.__class__} {e}")
            return False
        finally:
            try:
                await CloudDrive._terminate_process(proc)
            finally:
                if zip_file_path:
                    _safe_remove(zip_file_path)

    @staticmethod
    def aligo_upload_file(
        drive_config: CloudDriveConfig, save_path: str, local_file_path: str
    ) -> bool:
        """aliyun upload file"""
        if not drive_config.aligo:
            logger.warning("please config aligo! see README.md")
            return False

        zip_file_path: str = ""
        try:
            remote_dir = _build_remote_dir(
                drive_config.remote_dir, save_path, local_file_path
            )
            lock = getattr(drive_config, "_state_lock", None)
            folder_id = (
                drive_config.dir_cache.get(remote_dir)
                if lock is None
                else _locked_get(lock, drive_config.dir_cache, remote_dir)
            )
            if not folder_id:
                folder_id = CloudDrive.aligo_mkdir(drive_config, remote_dir)
                if not folder_id:
                    logger.error(f"failed to create or locate aligo dir: {remote_dir}")
                    return False
                if lock is None:
                    _cache_dir_entry(drive_config, remote_dir, folder_id)
                else:
                    with lock:
                        _cache_dir_entry(drive_config, remote_dir, folder_id)

            file_paths = []
            if drive_config.before_upload_file_zip:
                zip_file_path = CloudDrive.zip_file(local_file_path)
                file_paths.append(zip_file_path)
            else:
                file_paths.append(local_file_path)

            res = drive_config.aligo.upload_files(
                file_paths=file_paths,
                parent_file_id=folder_id,
                check_name_mode="refuse",
            )
            if not res:
                return False

            succeeded = 0
            for item in res:
                if item is None:
                    continue
                if isinstance(item, dict):
                    if item.get("file_id") and not item.get("error"):
                        succeeded += 1
                elif getattr(item, "file_id", None):
                    succeeded += 1

            if succeeded != len(file_paths):
                return False

            if lock is None:
                drive_config.total_upload_success_file_count += succeeded
            else:
                with lock:
                    drive_config.total_upload_success_file_count += succeeded
            if drive_config.after_upload_file_delete:
                _safe_remove(local_file_path)
            return True
        except Exception as e:
            logger.error(f"{e.__class__} {e}")
            return False
        finally:
            if zip_file_path:
                _safe_remove(zip_file_path)

    @staticmethod
    async def upload_file(
        drive_config: CloudDriveConfig, save_path: str, local_file_path: str
    ) -> bool:
        """Upload file
        Parameters
        ----------
        drive_config: CloudDriveConfig
            see @CloudDriveConfig

        save_path: str
            Local file save path config

        local_file_path: str
            Local file path

        Returns
        -------
        bool
            True or False
        """
        if not drive_config.enable_upload_file:
            return False

        if drive_config.upload_adapter == "rclone":
            return await CloudDrive.rclone_upload_file(
                drive_config, save_path, local_file_path
            )
        if drive_config.upload_adapter == "aligo":
            return await asyncio.to_thread(
                CloudDrive.aligo_upload_file, drive_config, save_path, local_file_path
            )

        logger.warning(f"unsupported upload_adapter: {drive_config.upload_adapter}")
        return False


def _locked_get(lock: threading.Lock, mapping: dict, key: str):
    """Read a mapping key while holding the provided lock."""
    with lock:
        return mapping.get(key)
