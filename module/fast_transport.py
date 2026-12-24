"""High-throughput zero-copy TCP transport and lean MTProto unpacker.

Eliminates two severe Pyrogram data-plane bottlenecks without altering the
control plane:
1. Pyrogram's stock ``TCP.recv()`` uses a 64 KiB ``StreamReader`` limit and
   accumulates incoming bytes via ``data += chunk`` inside a per-segment
   ``asyncio.wait_for(..., 10)`` loop.  Under realistic 1.4-4 KiB WAN/proxy
   segments this performs O(N^2) allocations (~380 MiB copied and ~92k minor
   page faults per 1 MiB chunk) and stalls below 8 MiB/s on a single core.
   ``FastTCP`` uses a 4 MiB ``StreamReader`` buffer with a single
   ``readexactly()`` wait per packet and read timeout >= chunk timeout.
2. Pyrogram's stock ``mtproto.unpack()`` allocates 6 separate 1 MiB buffers
   per downloaded chunk.  ``unpack_fast()`` decrypts from a zero-copy
   ``memoryview``, validates ``msg_key`` via streaming ``sha256.update()``,
   checks padding in O(1), and slices ``upload.File`` / ``upload.CdnFile``
   payloads directly without intermediate ``BytesIO`` copies.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import os
import socket
import sqlite3
import struct
import sys
import threading
import time
import weakref
from binascii import crc32
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from io import BytesIO
from typing import Any, Callable, Dict, List, Optional, Tuple, Type, cast

import pyrogram
import socks
from pyrogram import raw
from pyrogram.connection import Connection
from pyrogram.connection.transport.tcp import (
    TCP,
    Proxy,
    TCPAbridged,
    TCPAbridgedO,
    TCPFull,
    TCPIntermediate,
    TCPIntermediateO,
)
from pyrogram.crypto import aes, mtproto
from pyrogram.errors import SecurityCheckMismatch
from pyrogram.raw.core import Message, TLObject
from pyrogram.session.internals import DataCenter

log = logging.getLogger(__name__)

FAST_TCP_CONNECT_TIMEOUT = 10.0
FAST_TCP_READ_TIMEOUT = 25.0  # Strictly >= CHUNK_TIMEOUT_SECONDS (20s)
FAST_TCP_STREAM_LIMIT = 4 * 1024 * 1024  # 4 MiB prevents StreamReader pause_reading
FAST_SOCKET_RCVBUF = 4 * 1024 * 1024
FAST_SOCKET_SNDBUF = 1024 * 1024

_RPC_RESULT_ID = raw.types.RpcResult.ID
_UPLOAD_FILE_ID = raw.types.upload.File.ID
_UPLOAD_CDN_FILE_ID = raw.types.upload.cdn_file.CdnFile.ID

# All storage.File* constructors carry zero fields (4-byte ID only).
_STORAGE_FILE_TYPES: Dict[int, Type[Any]] = {}
for _name in dir(raw.types.storage):
    _cls = getattr(raw.types.storage, _name)
    if (
        isinstance(_cls, type)
        and hasattr(_cls, "ID")
        and getattr(_cls, "__slots__", None) == []
    ):
        _STORAGE_FILE_TYPES[int(_cls.ID)] = _cls

_uvloop_checked = False
_uvloop_installed = False
_proxy_exec_lock = threading.Lock()
_proxy_connect_executor: Optional[ThreadPoolExecutor] = None
_linux_buf_policy_lock = threading.Lock()
_linux_buf_policy: Optional[Tuple[bool, bool]] = None


def _read_proc_ints(path: str) -> List[int]:
    """Read whitespace-separated integers from a Linux ``/proc/sys`` file."""
    try:
        with open(path, "r", encoding="ascii") as fh:
            return [int(tok) for tok in fh.read().strip().split()]
    except (OSError, ValueError):
        return []


def _linux_tcp_buf_policy() -> Tuple[bool, bool]:
    """Return ``(set_rcvbuf, set_sndbuf)`` without breaking Linux TCP DRS autotuning.

    On default Linux/Docker hosts ``net.core.rmem_max`` is only 208 KiB while
    ``net.ipv4.tcp_rmem`` autotunes up to 6 MiB via Dynamic Right-Sizing
    (``tcp_moderate_rcvbuf=1``).  Calling ``setsockopt(SO_RCVBUF, 4 MiB)`` sets
    ``SOCK_RCVBUF_LOCK``, disables DRS permanently, and clamps the TCP window
    to ``2 * rmem_max`` (~416 KiB) — shrinking high-RTT windows by ~10x.
    Only set explicit buffer sizes on non-Linux OSes or when kernel ``rmem_max``
    / ``wmem_max`` is configured at least as large as the autotuning ceiling.
    """
    global _linux_buf_policy  # pylint: disable=global-statement
    with _linux_buf_policy_lock:
        if _linux_buf_policy is not None:
            return _linux_buf_policy
        if sys.platform != "linux":
            _linux_buf_policy = (True, True)
            return _linux_buf_policy
        drs_vals = _read_proc_ints("/proc/sys/net/ipv4/tcp_moderate_rcvbuf")
        rmem_max_vals = _read_proc_ints("/proc/sys/net/core/rmem_max")
        wmem_max_vals = _read_proc_ints("/proc/sys/net/core/wmem_max")
        tcp_rmem_vals = _read_proc_ints("/proc/sys/net/ipv4/tcp_rmem")
        tcp_wmem_vals = _read_proc_ints("/proc/sys/net/ipv4/tcp_wmem")

        drs_enabled = bool(drs_vals[0]) if drs_vals else True
        rmem_max = rmem_max_vals[0] if rmem_max_vals else 0
        wmem_max = wmem_max_vals[0] if wmem_max_vals else 0
        tcp_rmem_max = tcp_rmem_vals[2] if len(tcp_rmem_vals) >= 3 else 0
        tcp_wmem_max = tcp_wmem_vals[2] if len(tcp_wmem_vals) >= 3 else 0

        set_rcvbuf = bool(
            (not drs_enabled and rmem_max >= FAST_SOCKET_RCVBUF)
            or (
                rmem_max >= FAST_SOCKET_RCVBUF
                and (tcp_rmem_max == 0 or rmem_max >= tcp_rmem_max)
            )
        )
        set_sndbuf = bool(
            wmem_max >= FAST_SOCKET_SNDBUF
            and (tcp_wmem_max == 0 or wmem_max >= tcp_wmem_max)
        )
        _linux_buf_policy = (set_rcvbuf, set_sndbuf)
        return _linux_buf_policy


def _reset_linux_buf_policy_cache() -> None:
    """Clear cached Linux TCP buffer policy (used by unit tests)."""
    global _linux_buf_policy  # pylint: disable=global-statement
    with _linux_buf_policy_lock:
        _linux_buf_policy = None


def _get_proxy_connect_executor() -> ThreadPoolExecutor:
    """Return a dedicated thread pool for blocking SOCKS5 proxy handshakes."""
    global _proxy_connect_executor  # pylint: disable=global-statement
    with _proxy_exec_lock:
        if _proxy_connect_executor is None:
            _proxy_connect_executor = ThreadPoolExecutor(
                max_workers=16,
                thread_name_prefix="FastProxyConnect",
            )
        return _proxy_connect_executor


def shutdown_proxy_connect_executor(*, wait: bool = False) -> None:
    """Shut down and clear the SOCKS5 proxy connect thread pool cleanly."""
    global _proxy_connect_executor  # pylint: disable=global-statement
    with _proxy_exec_lock:
        executor = _proxy_connect_executor
        _proxy_connect_executor = None
    if executor is not None:
        try:
            executor.shutdown(wait=wait)
        except Exception:
            pass


def create_event_loop() -> asyncio.AbstractEventLoop:
    """Create a ``uvloop`` event loop on POSIX when available, else stdlib."""
    if sys.platform != "win32":
        try:
            uvloop = __import__("uvloop")
            new_loop = getattr(uvloop, "new_event_loop", None)
            if callable(new_loop):
                return cast(asyncio.AbstractEventLoop, new_loop())
        except Exception:
            pass
    return asyncio.new_event_loop()


def install_uvloop_if_available() -> bool:
    """Install ``uvloop`` as the default asyncio policy on POSIX when present."""
    global _uvloop_checked, _uvloop_installed  # pylint: disable=global-statement
    if _uvloop_checked:
        return _uvloop_installed
    _uvloop_checked = True
    if sys.platform == "win32":
        return False
    try:
        uvloop = __import__("uvloop")
    except ImportError:
        return False
    try:
        policy_cls = getattr(uvloop, "EventLoopPolicy", None)
        if policy_cls is not None:
            asyncio.set_event_loop_policy(policy_cls())
        else:
            uvloop.install()
        _uvloop_installed = True
    except Exception:
        _uvloop_installed = False
    return _uvloop_installed


def tune_socket(sock: Any) -> None:
    """Apply low-latency TCP options, keepalive probes, and buffer hints."""
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        pass
    for opt_name, val in (
        ("TCP_KEEPIDLE", 30),
        ("TCP_KEEPINTVL", 10),
        ("TCP_KEEPCNT", 3),
    ):
        opt = getattr(socket, opt_name, None)
        if opt is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, opt, val)
            except OSError:
                pass
    set_rcvbuf, set_sndbuf = _linux_tcp_buf_policy()
    if set_rcvbuf:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, FAST_SOCKET_RCVBUF)
        except OSError:
            pass
    if set_sndbuf:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, FAST_SOCKET_SNDBUF)
        except OSError:
            pass


def _consume_proxy_connect_future(
    done_fut: asyncio.Future[Any],
    aborted: threading.Event,
    close_fn: Callable[[], None],
) -> None:
    """Consume executor future exceptions and close aborted proxy sockets."""
    if not done_fut.cancelled():
        done_fut.exception()
    if aborted.is_set():
        close_fn()


class FastTCP(TCP):
    """Drop-in ``TCP`` base using 4 MiB ``StreamReader`` and single ``readexactly``."""

    TIMEOUT = int(FAST_TCP_CONNECT_TIMEOUT)
    READ_TIMEOUT = FAST_TCP_READ_TIMEOUT
    STREAM_LIMIT = FAST_TCP_STREAM_LIMIT

    reader: Optional[asyncio.StreamReader]
    writer: Optional[asyncio.StreamWriter]

    async def _connect_via_proxy(self, destination: Tuple[str, int]) -> None:
        scheme = self.proxy.get("scheme")
        if scheme is None:
            raise ValueError("No scheme specified")

        proxy_type = getattr(socks, scheme.upper(), None)
        if proxy_type is None:
            raise ValueError(f"Unknown proxy type {scheme}")

        hostname = self.proxy.get("hostname")
        port = self.proxy.get("port")
        username = self.proxy.get("username")
        password = self.proxy.get("password")

        try:
            ip_address = ipaddress.ip_address(hostname or "")
        except ValueError:
            is_proxy_ipv6 = False
        else:
            is_proxy_ipv6 = isinstance(ip_address, ipaddress.IPv6Address)

        proxy_family = socket.AF_INET6 if is_proxy_ipv6 else socket.AF_INET
        sock = socks.socksocket(proxy_family)
        sock.set_proxy(
            proxy_type=proxy_type,
            addr=hostname,
            port=port,
            username=username,
            password=password,
        )
        sock.settimeout(FAST_TCP_CONNECT_TIMEOUT)

        aborted = threading.Event()
        closed_lock = threading.Lock()
        sock_closed = False

        def _close_sock_once() -> None:
            nonlocal sock_closed
            with closed_lock:
                if sock_closed:
                    return
                sock_closed = True
            try:
                sock.close()
            except OSError:
                pass

        def _connect_blocking() -> None:
            if aborted.is_set():
                _close_sock_once()
                return
            try:
                sock.connect(destination)
            except BaseException:
                _close_sock_once()
                raise
            if aborted.is_set():
                _close_sock_once()

        loop = asyncio.get_running_loop()
        fut = loop.run_in_executor(_get_proxy_connect_executor(), _connect_blocking)
        fut.add_done_callback(
            lambda done_fut: _consume_proxy_connect_future(
                done_fut, aborted, _close_sock_once
            )
        )
        try:
            await fut
            if aborted.is_set():
                _close_sock_once()
                raise asyncio.CancelledError
            sock.setblocking(False)
            tune_socket(sock)

            self.reader, self.writer = await asyncio.open_connection(
                sock=sock,
                limit=self.STREAM_LIMIT,
            )
        except BaseException:
            aborted.set()
            if fut.cancel() or fut.done():
                _close_sock_once()
            raise

    async def _connect_via_direct(self, destination: Tuple[str, int]) -> None:
        host, port = destination
        family = socket.AF_INET6 if self.ipv6 else socket.AF_INET
        self.reader, self.writer = await asyncio.open_connection(
            host=host,
            port=port,
            family=family,
            limit=self.STREAM_LIMIT,
        )
        if self.writer is not None:
            try:
                tune_socket(self.writer.get_extra_info("socket"))
            except Exception:
                pass

    async def connect(self, address: Tuple[str, int]) -> None:
        try:
            await asyncio.wait_for(self._connect(address), FAST_TCP_CONNECT_TIMEOUT)
        except asyncio.TimeoutError as exc:
            raise TimeoutError("Connection timed out") from exc

    async def _write_locked(self, data: bytes) -> None:
        """Write and drain ``data`` while ``self.lock`` is already held."""
        if self.writer is None:
            return
        try:
            self.writer.write(data)
            await self.writer.drain()
        except Exception as exc:
            log.info("Send exception: %s %s", type(exc).__name__, exc)
            raise OSError(exc) from exc

    async def close(self) -> None:
        """Close the socket and release StreamReader/StreamWriter buffers."""
        try:
            await super().close()
        finally:
            self.reader = None
            self.writer = None

    async def recv(self, length: int = 0) -> Optional[bytes]:
        if self.reader is None or length <= 0:
            return None
        try:
            return await asyncio.wait_for(
                self.reader.readexactly(length),
                self.READ_TIMEOUT,
            )
        except (asyncio.IncompleteReadError, OSError, asyncio.TimeoutError):
            return None


class FastTCPAbridged(FastTCP):
    """Zero-copy ``TCPAbridged`` transport."""

    async def connect(self, address: Tuple[str, int]) -> None:
        await super().connect(address)
        await super().send(b"\xef")

    async def send(self, data: bytes, *_args: Any) -> None:
        length = len(data) // 4
        prefix = (
            bytes([length]) if length <= 126 else b"\x7f" + length.to_bytes(3, "little")
        )
        await super().send(prefix + data)

    async def recv(self, length: int = 0) -> Optional[bytes]:
        header = await super().recv(1)
        if header is None:
            return None
        if header == b"\x7f":
            header = await super().recv(3)
            if header is None:
                return None
        return await super().recv(int.from_bytes(header, "little") * 4)


class FastTCPAbridgedO(FastTCP):
    """Zero-copy obfuscated ``TCPAbridgedO`` transport."""

    RESERVED = (b"HEAD", b"POST", b"GET ", b"OPTI", b"\xee" * 4)

    def __init__(self, ipv6: bool, proxy: Proxy) -> None:
        super().__init__(ipv6, proxy)
        self.encrypt: Any = None
        self.decrypt: Any = None

    async def connect(self, address: Tuple[str, int]) -> None:
        await super().connect(address)
        while True:
            nonce = bytearray(os.urandom(64))
            if (
                nonce[0] != 0xEF
                and bytes(nonce[:4]) not in self.RESERVED
                and bytes(nonce[4:8]) != b"\x00" * 4
            ):
                nonce[56:60] = b"\xef\xef\xef\xef"
                break
        temp = bytearray(nonce[55:7:-1])
        self.encrypt = (nonce[8:40], nonce[40:56], bytearray(1))
        self.decrypt = (temp[0:32], temp[32:48], bytearray(1))
        nonce[56:64] = aes.ctr256_encrypt(bytes(nonce), *self.encrypt)[56:64]
        await super().send(bytes(nonce))

    async def send(self, data: bytes, *_args: Any) -> None:
        length = len(data) // 4
        prefix = (
            bytes([length]) if length <= 126 else b"\x7f" + length.to_bytes(3, "little")
        )
        # Encrypt and buffer into StreamWriter atomically under self.lock so
        # concurrent sends or cancellations cannot desynchronize the CTR state.
        async with self.lock:
            if self.writer is None:
                return
            payload = aes.ctr256_encrypt(prefix + data, *self.encrypt)
            await self._write_locked(payload)

    async def recv(self, length: int = 0) -> Optional[bytes]:
        header = await super().recv(1)
        if header is None:
            return None
        header = aes.ctr256_decrypt(header, *self.decrypt)
        if header == b"\x7f":
            header = await super().recv(3)
            if header is None:
                return None
            header = aes.ctr256_decrypt(header, *self.decrypt)
        data = await super().recv(int.from_bytes(header, "little") * 4)
        if data is None:
            return None
        if len(data) < 4096:
            return cast(Optional[bytes], aes.ctr256_decrypt(data, *self.decrypt))
        loop = asyncio.get_running_loop()
        return cast(
            Optional[bytes],
            await loop.run_in_executor(
                pyrogram.crypto_executor,
                aes.ctr256_decrypt,
                data,
                *self.decrypt,
            ),
        )


class FastTCPIntermediate(FastTCP):
    """Zero-copy ``TCPIntermediate`` transport."""

    async def connect(self, address: Tuple[str, int]) -> None:
        await super().connect(address)
        await super().send(b"\xee" * 4)

    async def send(self, data: bytes, *_args: Any) -> None:
        await super().send(struct.pack("<i", len(data)) + data)

    async def recv(self, length: int = 0) -> Optional[bytes]:
        header = await super().recv(4)
        if header is None:
            return None
        return await super().recv(struct.unpack("<i", header)[0])


class FastTCPIntermediateO(FastTCP):
    """Zero-copy obfuscated ``TCPIntermediateO`` transport."""

    RESERVED = (b"HEAD", b"POST", b"GET ", b"OPTI", b"\xee" * 4)

    def __init__(self, ipv6: bool, proxy: Proxy) -> None:
        super().__init__(ipv6, proxy)
        self.encrypt: Any = None
        self.decrypt: Any = None

    async def connect(self, address: Tuple[str, int]) -> None:
        await super().connect(address)
        while True:
            nonce = bytearray(os.urandom(64))
            if (
                nonce[0] != 0xEF
                and bytes(nonce[:4]) not in self.RESERVED
                and bytes(nonce[4:8]) != b"\x00" * 4
            ):
                nonce[56:60] = b"\xee\xee\xee\xee"
                break
        temp = bytearray(nonce[55:7:-1])
        self.encrypt = (nonce[8:40], nonce[40:56], bytearray(1))
        self.decrypt = (temp[0:32], temp[32:48], bytearray(1))
        nonce[56:64] = aes.ctr256_encrypt(bytes(nonce), *self.encrypt)[56:64]
        await super().send(bytes(nonce))

    async def send(self, data: bytes, *_args: Any) -> None:
        async with self.lock:
            if self.writer is None:
                return
            payload = aes.ctr256_encrypt(
                struct.pack("<i", len(data)) + data, *self.encrypt
            )
            await self._write_locked(payload)

    async def recv(self, length: int = 0) -> Optional[bytes]:
        header = await super().recv(4)
        if header is None:
            return None
        header = aes.ctr256_decrypt(header, *self.decrypt)
        data = await super().recv(struct.unpack("<i", header)[0])
        if data is None:
            return None
        if len(data) < 4096:
            return cast(Optional[bytes], aes.ctr256_decrypt(data, *self.decrypt))
        loop = asyncio.get_running_loop()
        return cast(
            Optional[bytes],
            await loop.run_in_executor(
                pyrogram.crypto_executor,
                aes.ctr256_decrypt,
                data,
                *self.decrypt,
            ),
        )


class FastTCPFull(FastTCP):
    """Zero-copy ``TCPFull`` transport."""

    def __init__(self, ipv6: bool, proxy: Proxy) -> None:
        super().__init__(ipv6, proxy)
        self.seq_no: Optional[int] = None

    async def connect(self, address: Tuple[str, int]) -> None:
        await super().connect(address)
        self.seq_no = 0

    async def send(self, data: bytes, *_args: Any) -> None:
        async with self.lock:
            if self.writer is None:
                return
            seq = int(self.seq_no or 0)
            frame = struct.pack("<II", len(data) + 12, seq) + data
            frame += struct.pack("<I", crc32(frame))
            self.seq_no = seq + 1
            await self._write_locked(frame)

    async def recv(self, length: int = 0) -> Optional[bytes]:
        header = await super().recv(4)
        if header is None:
            return None
        total_len = struct.unpack("<I", header)[0]
        if total_len < 12:
            return None
        rest = await super().recv(total_len - 4)
        if rest is None:
            return None
        packet = header + rest
        checksum = struct.unpack("<I", packet[-4:])[0]
        if crc32(packet[:-4]) != checksum:
            return None
        return packet[8:-4]


_FAST_PROTOCOL_MAP: Dict[Any, Type[FastTCP]] = {
    TCPAbridged: FastTCPAbridged,
    TCPAbridgedO: FastTCPAbridgedO,
    TCPIntermediate: FastTCPIntermediate,
    TCPIntermediateO: FastTCPIntermediateO,
    TCPFull: FastTCPFull,
}


def wrap_protocol_factory(protocol_factory: Any) -> Any:
    """Return the zero-copy equivalent for known stock Pyrogram TCP transports."""
    if protocol_factory is None:
        return FastTCPAbridged
    return _FAST_PROTOCOL_MAP.get(protocol_factory, protocol_factory)


# ---------------------------------------------------------------------------
# Dynamic Telegram DC option registry (fed from help.GetConfig)
# ---------------------------------------------------------------------------

_dc_options_lock = threading.RLock()
# Keyed by (dc_id, test_mode, ipv6, media_only, cdn) -> list[(ip, port)]
_dc_options_table: Dict[Tuple[int, bool, bool, bool, bool], List[Tuple[str, int]]] = {}
_dc_options_cursors: Dict[Tuple[int, bool, bool, bool, bool], int] = {}
_dc_options_populated: set[bool] = set()


def update_dc_options(config_obj: Any, *, test_mode: bool = False) -> int:
    """Ingest ``dc_options`` from a Telegram ``help.GetConfig`` response."""
    options = getattr(config_obj, "dc_options", None)
    if not options:
        return 0
    grouped: Dict[Tuple[int, bool, bool, bool, bool], List[Tuple[str, int]]] = {}
    count = 0
    for opt in options:
        dc_id = getattr(opt, "id", None)
        ip = getattr(opt, "ip_address", None)
        port = getattr(opt, "port", None)
        if not isinstance(dc_id, int) or not ip or not isinstance(port, int):
            continue
        # Skip tcpo-only endpoints for standard TCPAbridged connections.
        if getattr(opt, "tcpo_only", False):
            continue
        ipv6 = bool(getattr(opt, "ipv6", False))
        media_only = bool(getattr(opt, "media_only", False))
        cdn = bool(getattr(opt, "cdn", False))
        key = (dc_id, bool(test_mode), ipv6, media_only, cdn)
        addrs = grouped.setdefault(key, [])
        pair = (str(ip), int(port))
        if pair not in addrs:
            addrs.append(pair)
            count += 1
    if count <= 0:
        return 0
    with _dc_options_lock:
        for key, addrs in grouped.items():
            # Prefer standard HTTPS port 443 first (less likely to be filtered
            # by firewalls/proxies than 80 or 5222) while preserving multi-IP RR.
            addrs.sort(key=lambda pair: (0 if pair[1] == 443 else 1, pair[1]))
            _dc_options_table[key] = addrs
        _dc_options_populated.add(bool(test_mode))
    return count


def has_dc_options(*, test_mode: bool = False) -> bool:
    """Return True once live ``dc_options`` have been learned for ``test_mode``."""
    with _dc_options_lock:
        return bool(test_mode) in _dc_options_populated


def clear_dc_options() -> None:
    """Clear learned DC endpoints (used in tests and teardown)."""
    with _dc_options_lock:
        _dc_options_table.clear()
        _dc_options_cursors.clear()
        _dc_options_populated.clear()


def resolve_dc_address(
    dc_id: int,
    test_mode: bool,
    ipv6: bool,
    media: bool,
    *,
    is_cdn: bool = False,
) -> Tuple[str, int]:
    """Resolve the best DC ``(ip, port)`` using ``dc_options`` with static fallback."""
    t_mode = bool(test_mode)
    use_v6 = bool(ipv6)
    search_keys: List[Tuple[int, bool, bool, bool, bool]]
    if is_cdn:
        search_keys = [
            (dc_id, t_mode, use_v6, False, True),
            (dc_id, t_mode, use_v6, True, True),
        ]
    elif media:
        search_keys = [
            (dc_id, t_mode, use_v6, True, False),
            (dc_id, t_mode, use_v6, False, False),
        ]
    else:
        search_keys = [
            (dc_id, t_mode, use_v6, False, False),
        ]

    with _dc_options_lock:
        for key in search_keys:
            addrs = _dc_options_table.get(key)
            if addrs:
                idx = _dc_options_cursors.get(key, 0) % len(addrs)
                _dc_options_cursors[key] = idx + 1
                return cast(Tuple[str, int], addrs[idx])

    return cast(Tuple[str, int], DataCenter(dc_id, t_mode, use_v6, bool(media)))


class FastConnection(Connection):  # pylint: disable=too-many-instance-attributes
    """Pyrogram ``Connection`` backed by live ``dc_options`` and zero-copy ``FastTCP``."""

    def __init__(  # pylint: disable=super-init-not-called,too-many-arguments
        self,
        dc_id: int,
        test_mode: bool,
        ipv6: bool,
        proxy: dict,
        media: bool = False,
        protocol_factory: Any = FastTCPAbridged,
        *,
        is_cdn: bool = False,
    ) -> None:
        self.dc_id = dc_id
        self.test_mode = test_mode
        self.ipv6 = ipv6
        self.proxy = proxy
        self.media = media
        self.is_cdn = is_cdn
        self.protocol_factory = wrap_protocol_factory(protocol_factory)
        self.address = resolve_dc_address(dc_id, test_mode, ipv6, media, is_cdn=is_cdn)
        self.protocol: Optional[TCP] = None

    async def connect(self) -> None:
        """Connect with per-attempt DC endpoint rotation across live ``dc_options``."""
        for attempt in range(Connection.MAX_CONNECTION_ATTEMPTS):
            if attempt > 0:
                next_addr = resolve_dc_address(
                    self.dc_id,
                    self.test_mode,
                    self.ipv6,
                    self.media,
                    is_cdn=self.is_cdn,
                )
                self.address = next_addr
            self.protocol = self.protocol_factory(
                ipv6=self.ipv6, proxy=cast(Any, self.proxy)
            )
            try:
                log.info("Connecting to DC%s %s...", self.dc_id, self.address)
                await self.protocol.connect(self.address)
            except OSError as exc:
                log.warning(
                    "Unable to connect to DC%s %s: %s",
                    self.dc_id,
                    self.address,
                    exc,
                )
                if self.protocol is not None:
                    await self.protocol.close()
                await asyncio.sleep(0.3 if attempt == 0 else 1.0)
            else:
                log.info(
                    "Connected! %s DC%s%s - IPv%s (%s)",
                    "Test" if self.test_mode else "Production",
                    self.dc_id,
                    " (media)" if self.media else "",
                    "6" if self.ipv6 else "4",
                    self.address,
                )
                return
        log.warning("Connection failed for DC%s!", self.dc_id)
        raise ConnectionError


# ---------------------------------------------------------------------------
# Persistent cross-DC auth_key cache stored strictly inside sessions/ (0600)
# ---------------------------------------------------------------------------

_dc_key_lock = threading.RLock()
_dc_key_mem_cache: Dict[Tuple[str, int, bool, bool], bytes] = {}
_dc_key_ephemeral_cache: (
    "weakref.WeakKeyDictionary[Any, Dict[Tuple[int, bool, bool], bytes]]"
) = weakref.WeakKeyDictionary()


def _dc_key_db_path(client: Any) -> Optional[str]:
    """Return a 0600 SQLite path inside the client's session workdir, if available."""
    workdir = getattr(client, "workdir", None)
    name = getattr(client, "name", None)
    if not workdir or not name or getattr(client, "in_memory", False):
        return None
    safe_name = os.path.basename(str(name)).strip()
    if not safe_name:
        return None
    return os.path.join(str(workdir), f"{safe_name}.dc_keys.sqlite")


def _dc_key_namespace(client: Any) -> Optional[str]:
    """Return a stable cache namespace key for disk-backed clients, or None."""
    path = _dc_key_db_path(client)
    if path:
        return os.path.abspath(path)
    return None


def _ephemeral_get_locked(
    client: Any, subkey: Tuple[int, bool, bool]
) -> Optional[bytes]:
    """Read an in-memory client DC auth key from the WeakKeyDictionary cache."""
    if client is None:
        return None
    try:
        bucket = _dc_key_ephemeral_cache.get(client)
    except TypeError:
        return _dc_key_mem_cache.get((f"mem:{id(client)}", *subkey))
    return bucket.get(subkey) if bucket is not None else None


def _ephemeral_put_locked(
    client: Any, subkey: Tuple[int, bool, bool], auth_key: bytes
) -> None:
    """Store an in-memory client DC auth key without pinning ``client``."""
    if client is None:
        return
    try:
        bucket = _dc_key_ephemeral_cache.get(client)
        if bucket is None:
            bucket = {}
            _dc_key_ephemeral_cache[client] = bucket
        bucket[subkey] = auth_key
    except TypeError:
        _dc_key_mem_cache[(f"mem:{id(client)}", *subkey)] = auth_key


def _ephemeral_delete_locked(client: Any, subkey: Tuple[int, bool, bool]) -> None:
    """Remove an in-memory client DC auth key from the WeakKeyDictionary cache."""
    if client is None:
        return
    try:
        bucket = _dc_key_ephemeral_cache.get(client)
    except TypeError:
        _dc_key_mem_cache.pop((f"mem:{id(client)}", *subkey), None)
        return
    if bucket is not None:
        bucket.pop(subkey, None)


def _ensure_dc_key_table(conn: sqlite3.Connection) -> None:
    """Create the ``dc_auth_keys`` SQLite table if missing."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS dc_auth_keys (
            dc_id INTEGER NOT NULL,
            test_mode INTEGER NOT NULL,
            is_cdn INTEGER NOT NULL,
            auth_key BLOB NOT NULL,
            updated_at REAL NOT NULL,
            PRIMARY KEY (dc_id, test_mode, is_cdn)
        )
        """)


def get_cached_dc_auth_key(
    client: Any, dc_id: int, test_mode: bool, *, is_cdn: bool = False
) -> Optional[bytes]:
    """Look up a previously exported cross-DC/CDN ``auth_key``."""
    subkey = (int(dc_id), bool(test_mode), bool(is_cdn))
    ns = _dc_key_namespace(client)
    with _dc_key_lock:
        if ns is None:
            return _ephemeral_get_locked(client, subkey)
        key = (ns, *subkey)
        cached = _dc_key_mem_cache.get(key)
        if cached is not None:
            return cached
        db_path = _dc_key_db_path(client)
        if not db_path or not os.path.exists(db_path):
            return None
        try:
            conn = sqlite3.connect(db_path, timeout=5.0)
            try:
                _ensure_dc_key_table(conn)
                row = conn.execute(
                    "SELECT auth_key FROM dc_auth_keys "
                    "WHERE dc_id=? AND test_mode=? AND is_cdn=?",
                    (int(dc_id), int(bool(test_mode)), int(bool(is_cdn))),
                ).fetchone()
                if (
                    row
                    and isinstance(row[0], (bytes, bytearray))
                    and len(row[0]) == 256
                ):
                    raw_key = bytes(row[0])
                    _dc_key_mem_cache[key] = raw_key
                    return raw_key
            finally:
                conn.close()
        except OSError:
            return None
        except sqlite3.Error:
            return None
    return None


def _ensure_private_db_file(db_path: str) -> None:
    """Create ``db_path`` with mode 0600 before SQLite opens it (no 0644 window)."""
    fd = os.open(db_path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    try:
        os.chmod(db_path, 0o600)
    except OSError:
        pass


def put_cached_dc_auth_key(
    client: Any,
    dc_id: int,
    test_mode: bool,
    auth_key: bytes,
    *,
    is_cdn: bool = False,
) -> None:
    """Persist an exported cross-DC/CDN ``auth_key`` inside ``sessions/`` (0600)."""
    if not auth_key or len(auth_key) != 256:
        return
    subkey = (int(dc_id), bool(test_mode), bool(is_cdn))
    ns = _dc_key_namespace(client)
    with _dc_key_lock:
        if ns is None:
            _ephemeral_put_locked(client, subkey, bytes(auth_key))
            return
        key = (ns, *subkey)
        _dc_key_mem_cache[key] = bytes(auth_key)
        db_path = _dc_key_db_path(client)
        if not db_path:
            return
        try:
            parent = os.path.dirname(os.path.abspath(db_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            _ensure_private_db_file(db_path)
            conn = sqlite3.connect(db_path, timeout=5.0)
            try:
                conn.execute("PRAGMA journal_mode=MEMORY")
                _ensure_dc_key_table(conn)
                conn.execute(
                    "INSERT INTO dc_auth_keys("
                    "dc_id, test_mode, is_cdn, auth_key, updated_at"
                    ") VALUES (?, ?, ?, ?, ?) "
                    "ON CONFLICT(dc_id, test_mode, is_cdn) DO UPDATE SET "
                    "auth_key=excluded.auth_key, updated_at=excluded.updated_at",
                    (
                        int(dc_id),
                        int(bool(test_mode)),
                        int(bool(is_cdn)),
                        bytes(auth_key),
                        time.time(),
                    ),
                )
                conn.commit()
            finally:
                conn.close()
        except (OSError, sqlite3.Error):
            pass


def delete_cached_dc_auth_key(
    client: Any, dc_id: int, test_mode: bool, *, is_cdn: bool = False
) -> None:
    """Evict an invalidated cross-DC/CDN ``auth_key`` (e.g. after 404 Unauthorized)."""
    subkey = (int(dc_id), bool(test_mode), bool(is_cdn))
    ns = _dc_key_namespace(client)
    with _dc_key_lock:
        if ns is None:
            _ephemeral_delete_locked(client, subkey)
            return
        _dc_key_mem_cache.pop((ns, *subkey), None)
        db_path = _dc_key_db_path(client)
        if not db_path or not os.path.exists(db_path):
            return
        try:
            conn = sqlite3.connect(db_path, timeout=5.0)
            try:
                conn.execute("PRAGMA journal_mode=MEMORY")
                _ensure_dc_key_table(conn)
                conn.execute(
                    "DELETE FROM dc_auth_keys WHERE dc_id=? AND test_mode=? AND is_cdn=?",
                    (int(dc_id), int(bool(test_mode)), int(bool(is_cdn))),
                )
                conn.commit()
            finally:
                conn.close()
        except (OSError, sqlite3.Error):
            pass


def clear_dc_auth_key_cache() -> None:
    """Clear in-memory cross-DC auth key cache (tests/shutdown)."""
    with _dc_key_lock:
        _dc_key_mem_cache.clear()
        _dc_key_ephemeral_cache.clear()


def _decode_tl_bytes_slice(
    pmv: memoryview, offset: int, limit_end: int
) -> Optional[bytes]:
    """Slice a TL ``bytes`` field directly out of ``pmv`` with a single copy."""
    if offset >= limit_end:
        return None
    first = pmv[offset]
    if first <= 253:
        blen = first
        bstart = offset + 1
    elif first == 254 and offset + 4 <= limit_end:
        blen = pmv[offset + 1] | (pmv[offset + 2] << 8) | (pmv[offset + 3] << 16)
        bstart = offset + 4
    else:
        return None
    if bstart + blen > limit_end:
        return None
    return bytes(pmv[bstart : bstart + blen])


def _try_parse_media_rpc_result(
    pmv: memoryview, payload_end: int
) -> Optional[raw.types.RpcResult]:
    """Fast-path parser for ``RpcResult(upload.File | upload.CdnFile)``."""
    # Minimum RpcResult (4 + 8) + inner constructor (4) + payload header
    if payload_end < 52:
        return None
    if struct.unpack_from("<I", pmv, 32)[0] != _RPC_RESULT_ID:
        return None
    req_msg_id = struct.unpack_from("<q", pmv, 36)[0]
    inner_id = struct.unpack_from("<I", pmv, 44)[0]

    if inner_id == _UPLOAD_FILE_ID and payload_end >= 57:
        storage_id, mtime = struct.unpack_from("<Ii", pmv, 48)
        storage_cls = _STORAGE_FILE_TYPES.get(storage_id)
        if storage_cls is not None:
            file_bytes = _decode_tl_bytes_slice(pmv, 56, payload_end)
            if file_bytes is not None:
                return raw.types.RpcResult(
                    req_msg_id=req_msg_id,
                    result=raw.types.upload.File(
                        type=storage_cls(),
                        mtime=mtime,
                        bytes=file_bytes,
                    ),
                )
    elif inner_id == _UPLOAD_CDN_FILE_ID and payload_end >= 49:
        file_bytes = _decode_tl_bytes_slice(pmv, 48, payload_end)
        if file_bytes is not None:
            return raw.types.RpcResult(
                req_msg_id=req_msg_id,
                result=raw.types.upload.CdnFile(bytes=file_bytes),
            )
    return None


def unpack_fast(  # pylint: disable=too-many-locals
    packet: bytes,
    session_id: bytes,
    auth_key: bytes,
    auth_key_id: bytes,
) -> Message:
    """Decrypt, verify, and decode an MTProto packet with minimal copies."""
    mv = memoryview(packet)
    SecurityCheckMismatch.check(
        len(mv) >= 24 and mv[:8] == auth_key_id, "b.read(8) == auth_key_id"
    )
    msg_key = bytes(mv[8:24])
    aes_key, aes_iv = mtproto.kdf(auth_key, msg_key, False)

    cipher_in: Any = (
        mv[24:] if getattr(aes, "tgcrypto", None) is not None else bytes(mv[24:])
    )
    plain = aes.ige256_decrypt(cipher_in, aes_key, aes_iv)
    pmv = memoryview(plain)
    SecurityCheckMismatch.check(len(pmv) >= 32, "len(plain) >= 32")
    SecurityCheckMismatch.check(pmv[8:16] == session_id, "data.read(8) == session_id")

    # Verify SHA-256 msg_key with streaming update (avoids copying 1 MiB plaintext).
    digest_ctx = sha256(auth_key[96:128])
    digest_ctx.update(pmv)
    SecurityCheckMismatch.check(
        msg_key == digest_ctx.digest()[8:24],
        "msg_key == sha256(auth_key[96:96 + 32] + data.getvalue()).digest()[8:24]",
    )

    msg_id, seq_no, length = struct.unpack_from("<qii", pmv, 16)
    payload_total = len(pmv) - 32
    padding_len = payload_total - length
    SecurityCheckMismatch.check(12 <= padding_len <= 1024, "12 <= len(padding) <= 1024")
    SecurityCheckMismatch.check(payload_total % 4 == 0, "len(payload) % 4 == 0")
    SecurityCheckMismatch.check(msg_id % 2 != 0, "message.msg_id % 2 != 0")

    payload_end = 32 + length
    fast_body = _try_parse_media_rpc_result(pmv, payload_end)
    if fast_body is not None:
        return Message(cast(Any, fast_body), msg_id, seq_no, length)

    try:
        body = TLObject.read(BytesIO(pmv[32:payload_end]))
    except KeyError as exc:
        if exc.args and exc.args[0] == 0:
            raise ConnectionError(
                "Received empty data. Check your internet connection."
            ) from exc
        raise ValueError(
            f"The server sent an unknown constructor: {hex(exc.args[0])}"
        ) from exc

    return Message(cast(Any, body), msg_id, seq_no, length)
