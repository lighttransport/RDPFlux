from __future__ import annotations

import asyncio
import ctypes
import logging
import os
import struct
import threading
import time
from ctypes import wintypes

from .transport import AsyncTransport

LOG = logging.getLogger(__name__)
WTS_CURRENT_SESSION = 0xFFFFFFFF
WTS_CHANNEL_OPTION_DYNAMIC = 0x00000001
ERROR_SEM_TIMEOUT = 121
ERROR_IO_INCOMPLETE = 996
ERROR_IO_PENDING = 997
ERROR_TIMEOUT = 1460

# A read that simply ran out its timeout with no data is normal for a polling
# loop and must not tear the channel down. WTSVirtualChannelRead reports that as
# ERROR_IO_INCOMPLETE on a dynamic channel rather than one of the timeout codes;
# ERROR_IO_PENDING is the same "no data yet" condition from overlapped I/O.
BENIGN_READ_ERRORS = frozenset({0, ERROR_SEM_TIMEOUT, ERROR_IO_INCOMPLETE, ERROR_IO_PENDING, ERROR_TIMEOUT})

# MS-RDPBCGR 2.2.6.1: static virtual channel data is chunked, and every chunk
# carries a CHANNEL_PDU_HEADER whose length field is the size of the whole
# reassembled message rather than of the chunk.
CHANNEL_PDU_HEADER = struct.Struct("<II")
CHANNEL_CHUNK_LENGTH = 1600
CHANNEL_FLAG_FIRST = 0x00000001
CHANNEL_FLAG_LAST = 0x00000002
CHANNEL_PACKET_COMPRESSED = 0x00200000
MAX_SVC_MESSAGE = 1024 * 1024
READ_BUFFER_SIZE = 64 * 1024
# Reads hold the channel lock for their whole timeout, and a write must wait for
# it. While the channel is busy (traffic in the last ACTIVE_WINDOW seconds) poll
# with a short timeout so replies are not held back: with only the idle timeout,
# each write could wait up to 200 ms and a request/response over a fresh stream
# (OPEN_RESULT, DATA, WINDOW_UPDATE, HALF_CLOSE, CLOSE) took about a second.
# When idle, fall back to the long timeout to keep the poll loop cheap.
READ_TIMEOUT_MS = 200
ACTIVE_READ_TIMEOUT_MS = 10
ACTIVE_WINDOW = 2.0


def read_timeout_ms(idle_seconds: float) -> int:
    """Read timeout for the next poll, given the seconds since the last traffic."""
    return ACTIVE_READ_TIMEOUT_MS if idle_seconds < ACTIVE_WINDOW else READ_TIMEOUT_MS


class WTSError(OSError):
    pass


class ChunkReassembler:
    """Rebuild static-virtual-channel messages from CHANNEL_PDU_HEADER chunks.

    Each WTSVirtualChannelRead returns exactly one chunk, so chunk boundaries are
    read boundaries; only the payloads need to be accumulated across reads.
    """

    def __init__(self, max_message: int = MAX_SVC_MESSAGE) -> None:
        self._message = bytearray()
        self._max_message = max_message
        self._declared_length: int | None = None

    @property
    def pending(self) -> int:
        """Bytes accumulated for a message that has not seen CHANNEL_FLAG_LAST."""
        return len(self._message)

    def feed(self, chunk: bytes) -> bytes | None:
        """Return the completed message, or None while more chunks are pending."""
        try:
            if len(chunk) < CHANNEL_PDU_HEADER.size:
                raise WTSError(f"channel chunk shorter than CHANNEL_PDU_HEADER: {len(chunk)} bytes")
            length, flags = CHANNEL_PDU_HEADER.unpack_from(chunk)
            if flags & CHANNEL_PACKET_COMPRESSED:
                raise WTSError("compressed virtual channel data is not supported")
            if length == 0:
                raise WTSError("zero-length channel messages are invalid")
            if length > self._max_message:
                raise WTSError(f"channel message length {length} exceeds {self._max_message}")
            if flags & CHANNEL_FLAG_FIRST:
                self._message.clear()
                self._declared_length = length
            elif self._declared_length is None:
                raise WTSError("channel continuation arrived without CHANNEL_FLAG_FIRST")
            elif length != self._declared_length:
                raise WTSError("channel message length changed during reassembly")
            self._message.extend(chunk[CHANNEL_PDU_HEADER.size:])
            if len(self._message) > length or len(self._message) > self._max_message:
                raise WTSError("channel message exceeded its declared reassembly limit")
            if not flags & CHANNEL_FLAG_LAST:
                return None
            if len(self._message) != length:
                actual = len(self._message)
                raise WTSError(f"channel message reassembled to {actual} bytes, header declared {length}")
            message = bytes(self._message)
            self._reset()
            return message
        except Exception:
            self._reset()
            raise

    def _reset(self) -> None:
        self._message.clear()
        self._declared_length = None


class WTSChannelTransport(AsyncTransport):
    def __init__(self, handle: int, channel_name: str, *, dynamic: bool = True) -> None:
        if os.name != "nt":
            raise RuntimeError("WTS virtual channels are only available on Windows")
        self.handle = handle
        self.channel_name = channel_name
        self.dynamic = dynamic
        self._closed = False
        self._write_lock = asyncio.Lock()
        # WTSVirtualChannelRead prefixes every chunk with CHANNEL_PDU_HEADER even
        # when the channel was opened with WTS_CHANNEL_OPTION_DYNAMIC, so reads are
        # reassembled on both channel types. Writes stay unheadered either way: the
        # RDP stack adds the header itself.
        self._reassembler = ChunkReassembler()
        # A timed-out read reports ERROR_IO_INCOMPLETE, the overlapped "not
        # signaled" status, so the RDP stack may still hold this buffer when the
        # call returns. Keep one buffer alive for the life of the transport rather
        # than freeing a fresh one after every poll.
        self._read_buffer = ctypes.create_string_buffer(READ_BUFFER_SIZE)
        # Same reasoning for writes: reuse one buffer instead of handing the stack
        # a fresh allocation per chunk and freeing it the moment the call returns.
        self._write_buffer = ctypes.create_string_buffer(CHANNEL_CHUNK_LENGTH)
        # WTSVirtualChannelRead and Write run on separate to_thread workers and the
        # WTS API gives no thread-safety guarantee for one handle, so serialise them.
        self._io_lock = threading.Lock()
        # time.monotonic() of the last read or write that moved data
        self._last_traffic = float("-inf")
        self._wts = ctypes.WinDLL("wtsapi32", use_last_error=True)
        self._configure_api()

    def _configure_api(self) -> None:
        self._wts.WTSVirtualChannelRead.argtypes = [wintypes.HANDLE, wintypes.ULONG, ctypes.c_void_p, wintypes.ULONG, ctypes.POINTER(wintypes.ULONG)]
        self._wts.WTSVirtualChannelRead.restype = wintypes.BOOL
        self._wts.WTSVirtualChannelWrite.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.ULONG, ctypes.POINTER(wintypes.ULONG)]
        self._wts.WTSVirtualChannelWrite.restype = wintypes.BOOL
        self._wts.WTSVirtualChannelClose.argtypes = [wintypes.HANDLE]
        self._wts.WTSVirtualChannelClose.restype = wintypes.BOOL

    @classmethod
    def open(cls, channel_name: str, *, dynamic: bool) -> "WTSChannelTransport":
        if os.name != "nt":
            raise RuntimeError("the RDP agent requires Windows")
        wts = ctypes.WinDLL("wtsapi32", use_last_error=True)
        wts.WTSVirtualChannelOpenEx.argtypes = [wintypes.DWORD, ctypes.c_char_p, wintypes.DWORD]
        wts.WTSVirtualChannelOpenEx.restype = wintypes.HANDLE
        flags = WTS_CHANNEL_OPTION_DYNAMIC if dynamic else 0
        handle = wts.WTSVirtualChannelOpenEx(WTS_CURRENT_SESSION, channel_name.encode("ascii"), flags)
        if not handle:
            error = ctypes.get_last_error()
            raise WTSError(error, f"cannot open RDP channel {channel_name}")
        return cls(handle, channel_name, dynamic=dynamic)

    def _blocking_read_once(self) -> bytes | None:
        if self._closed:
            return b""
        buffer = self._read_buffer
        received = wintypes.ULONG()
        timeout = read_timeout_ms(time.monotonic() - self._last_traffic)
        with self._io_lock:
            if self._closed:
                return b""
            ok = self._wts.WTSVirtualChannelRead(
                self.handle, timeout, buffer, len(buffer), ctypes.byref(received),
            )
            error = 0 if ok else ctypes.get_last_error()
        if ok:
            if received.value:
                self._last_traffic = time.monotonic()
                if received.value > len(buffer):
                    raise WTSError("RDP channel returned more bytes than the read buffer")
                data = buffer.raw[:received.value]
                LOG.debug("channel read %d bytes: %s", len(data), data[:32].hex(" "))
                message = self._reassembler.feed(data)
                if message is None:
                    LOG.debug("chunk incomplete; %d bytes pending reassembly",
                              self._reassembler.pending)
                return message
            return None
        if error in BENIGN_READ_ERRORS:
            return None
        raise WTSError(error, f"read from RDP channel {self.channel_name} failed")

    async def read(self) -> bytes:
        while not self._closed:
            message = await asyncio.to_thread(self._blocking_read_once)
            if message is not None:
                return message
            # Yield between polls so a waiting writer can acquire the handle lock.
            await asyncio.sleep(0.001 if time.monotonic() - self._last_traffic < ACTIVE_WINDOW else 0.01)
        return b""

    def _write_all(self, data: bytes) -> None:
        """Write one chunk. The caller holds _io_lock."""
        if len(data) > CHANNEL_CHUNK_LENGTH:
            raise WTSError(f"chunk of {len(data)} exceeds CHANNEL_CHUNK_LENGTH")
        buffer = self._write_buffer
        buffer[:len(data)] = data
        written = wintypes.ULONG()
        if self._closed:
            raise WTSError("RDP channel is closed")
        ok = self._wts.WTSVirtualChannelWrite(self.handle, buffer, len(data), ctypes.byref(written))
        error = 0 if ok else ctypes.get_last_error()
        if not ok:
            raise WTSError(error, f"write to RDP channel {self.channel_name} failed")
        if written.value != len(data):
            raise WTSError(f"short RDP channel write: {written.value}/{len(data)}")
        self._last_traffic = time.monotonic()

    def _blocking_write(self, data: bytes) -> None:
        if not data:
            return
        # The RDP stack adds CHANNEL_PDU_HEADER itself; we only respect the chunk
        # limit. Our own frame decoder reassembles across the resulting messages.
        # Hold the handle lock for the whole frame: taking it per chunk let a read
        # poll slip in between chunks and stall the rest of the frame for its timeout.
        with self._io_lock:
            for offset in range(0, len(data), CHANNEL_CHUNK_LENGTH):
                self._write_all(data[offset:offset + CHANNEL_CHUNK_LENGTH])

    async def write(self, data: bytes) -> None:
        if self._closed:
            raise WTSError("RDP channel is closed")
        async with self._write_lock:
            if self._closed:
                raise WTSError("RDP channel is closed")
            await asyncio.to_thread(self._blocking_write, data)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True

        def close_handle() -> None:
            with self._io_lock:
                self._wts.WTSVirtualChannelClose(self.handle)

        await asyncio.to_thread(close_handle)


def open_agent_transport(mode: str) -> WTSChannelTransport:
    errors: list[Exception] = []
    candidates = []
    if mode in ("auto", "dvc"):
        candidates.append(("com.rdpflux.v1", True))
    if mode in ("auto", "svc"):
        candidates.append(("rdp2tcp", False))
    for name, dynamic in candidates:
        try:
            return WTSChannelTransport.open(name, dynamic=dynamic)
        except Exception as exc:
            errors.append(exc)
    detail = "; ".join(str(error) for error in errors)
    raise WTSError(f"no compatible RDP virtual channel is available: {detail}")
