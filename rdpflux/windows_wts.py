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
# Poll timeout for one read. With overlapped I/O (the normal path) a read that
# outlives it stays pending and the next poll picks up the same request, and writes
# never wait for reads, so the value only bounds how quickly close() is noticed.
#
# The fallback path (WTSVirtualChannelRead/Write under one lock) must not use a
# short timeout: a WTSVirtualChannelRead that times out can still complete inside
# the RDP stack, and the message it received is then lost. With a 10 ms busy poll
# that dropped channel messages under upload load (stream data where a frame
# header belonged, "invalid frame magic"). There, writes wait up to one poll.
READ_TIMEOUT_MS = 200
ACTIVE_WINDOW = 2.0

WTS_VIRTUAL_FILE_HANDLE = 1  # WTS_VIRTUAL_CLASS WTSVirtualFileHandle
ERROR_OPERATION_ABORTED = 995
WAIT_OBJECT_0 = 0
WAIT_TIMEOUT = 0x102
DUPLICATE_SAME_ACCESS = 0x2


class OVERLAPPED(ctypes.Structure):
    _fields_ = [
        ("Internal", ctypes.c_size_t),
        ("InternalHigh", ctypes.c_size_t),
        ("Offset", wintypes.DWORD),
        ("OffsetHigh", wintypes.DWORD),
        ("hEvent", wintypes.HANDLE),
    ]


def _kernel32():
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateEventW.argtypes = [ctypes.c_void_p, wintypes.BOOL, wintypes.BOOL, wintypes.LPCWSTR]
    k.CreateEventW.restype = wintypes.HANDLE
    k.ResetEvent.argtypes = [wintypes.HANDLE]
    k.ResetEvent.restype = wintypes.BOOL
    k.ReadFile.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p, ctypes.POINTER(OVERLAPPED)]
    k.ReadFile.restype = wintypes.BOOL
    k.WriteFile.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p, ctypes.POINTER(OVERLAPPED)]
    k.WriteFile.restype = wintypes.BOOL
    k.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    k.WaitForSingleObject.restype = wintypes.DWORD
    k.GetOverlappedResult.argtypes = [wintypes.HANDLE, ctypes.POINTER(OVERLAPPED), ctypes.POINTER(wintypes.DWORD), wintypes.BOOL]
    k.GetOverlappedResult.restype = wintypes.BOOL
    k.CancelIoEx.argtypes = [wintypes.HANDLE, ctypes.c_void_p]
    k.CancelIoEx.restype = wintypes.BOOL
    k.CloseHandle.argtypes = [wintypes.HANDLE]
    k.CloseHandle.restype = wintypes.BOOL
    k.GetCurrentProcess.restype = wintypes.HANDLE
    k.DuplicateHandle.argtypes = [wintypes.HANDLE, wintypes.HANDLE, wintypes.HANDLE, ctypes.POINTER(wintypes.HANDLE),
                                  wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    k.DuplicateHandle.restype = wintypes.BOOL
    return k


class OverlappedFile:
    """ReadFile/WriteFile on a handle opened for overlapped I/O, one read kept pending.

    A read that outlives its poll timeout is not abandoned: the request, its buffer
    and its OVERLAPPED stay with this object, and the next read() waits on the same
    request, so a message that arrives just after a timeout is still delivered.
    Reads and writes use separate OVERLAPPED structures, events and buffers and may
    run on different threads at the same time, which overlapped handles support; a
    write therefore never waits for a read poll.
    """

    def __init__(self, handle: int, read_size: int, write_size: int, *, owns_handle: bool = False) -> None:
        self._k = _kernel32()
        self.handle = handle
        self._owns_handle = owns_handle
        self._read_buffer = ctypes.create_string_buffer(read_size)
        self._write_buffer = ctypes.create_string_buffer(write_size)
        self._read_ov = OVERLAPPED()
        self._write_ov = OVERLAPPED()
        self._read_ov.hEvent = self._k.CreateEventW(None, True, False, None)
        self._write_ov.hEvent = self._k.CreateEventW(None, True, False, None)
        if not self._read_ov.hEvent or not self._write_ov.hEvent:
            error = ctypes.get_last_error()
            self._close_events()
            raise WTSError(error, "CreateEvent failed")
        self._read_pending = False
        self._write_pending = False
        self._read_lock = threading.Lock()
        self._write_lock = threading.Lock()
        self._closed = False

    def read(self, timeout_ms: int) -> bytes | None:
        """The next message, or None when none completed within timeout_ms."""
        k = self._k
        with self._read_lock:
            if self._closed:
                raise WTSError("RDP channel is closed")
            if not self._read_pending:
                k.ResetEvent(self._read_ov.hEvent)
                if not k.ReadFile(self.handle, self._read_buffer, len(self._read_buffer), None,
                                  ctypes.byref(self._read_ov)):
                    error = ctypes.get_last_error()
                    if error != ERROR_IO_PENDING:
                        raise WTSError(error, "ReadFile on the RDP channel failed")
                # Completed or queued: either way the event is set on completion.
                self._read_pending = True
            waited = k.WaitForSingleObject(self._read_ov.hEvent, timeout_ms)
            if waited == WAIT_TIMEOUT:
                return None  # still pending; the next call waits on the same request
            if waited != WAIT_OBJECT_0:
                raise WTSError(ctypes.get_last_error(), "waiting for the RDP channel failed")
            received = wintypes.DWORD()
            ok = k.GetOverlappedResult(self.handle, ctypes.byref(self._read_ov), ctypes.byref(received), False)
            error = 0 if ok else ctypes.get_last_error()
            self._read_pending = False
            if not ok:
                raise WTSError(error, "read from the RDP channel failed")
            return self._read_buffer.raw[:received.value] if received.value else None

    def write(self, data: bytes) -> None:
        """Write one message and wait for it to complete."""
        if len(data) > len(self._write_buffer):
            raise WTSError(f"write of {len(data)} bytes exceeds the {len(self._write_buffer)}-byte buffer")
        k = self._k
        with self._write_lock:
            if self._closed:
                raise WTSError("RDP channel is closed")
            self._write_buffer[:len(data)] = data
            k.ResetEvent(self._write_ov.hEvent)
            self._write_pending = True
            if not k.WriteFile(self.handle, self._write_buffer, len(data), None, ctypes.byref(self._write_ov)):
                error = ctypes.get_last_error()
                if error != ERROR_IO_PENDING:
                    self._write_pending = False
                    raise WTSError(error, "WriteFile on the RDP channel failed")
            written = wintypes.DWORD()
            ok = k.GetOverlappedResult(self.handle, ctypes.byref(self._write_ov), ctypes.byref(written), True)
            error = 0 if ok else ctypes.get_last_error()
            self._write_pending = False
            if not ok:
                raise WTSError(error, "write to the RDP channel failed")
            if written.value != len(data):
                raise WTSError(f"short RDP channel write: {written.value}/{len(data)}")

    def close(self) -> None:
        """Cancel outstanding I/O, wait until the kernel has released the buffers, free the events."""
        if self._closed:
            return
        self._closed = True
        k = self._k
        # A reader or writer may be inside its call; cancel until each has let go.
        for lock in (self._read_lock, self._write_lock):
            while not lock.acquire(timeout=0.1):
                k.CancelIoEx(self.handle, None)
        try:
            if self._read_pending:
                k.CancelIoEx(self.handle, ctypes.byref(self._read_ov))
                done = wintypes.DWORD()
                k.GetOverlappedResult(self.handle, ctypes.byref(self._read_ov), ctypes.byref(done), True)
                self._read_pending = False
            self._close_events()
            if self._owns_handle:
                k.CloseHandle(self.handle)
        finally:
            self._write_lock.release()
            self._read_lock.release()

    def _close_events(self) -> None:
        for ov in (self._read_ov, self._write_ov):
            if ov.hEvent:
                self._k.CloseHandle(ov.hEvent)
                ov.hEvent = None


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
        # Fallback path only: WTSVirtualChannelRead and Write run on separate
        # to_thread workers and the WTS API gives no thread-safety guarantee for one
        # handle, so serialise them.
        self._io_lock = threading.Lock()
        # time.monotonic() of the last read or write that moved data
        self._last_traffic = float("-inf")
        self._wts = ctypes.WinDLL("wtsapi32", use_last_error=True)
        self._configure_api()
        # Normal path: overlapped ReadFile/WriteFile on the channel's file handle.
        self._file: OverlappedFile | None = None
        try:
            self._file = OverlappedFile(self._duplicate_file_handle(), READ_BUFFER_SIZE, CHANNEL_CHUNK_LENGTH,
                                        owns_handle=True)
            LOG.info("RDP channel %s: overlapped file I/O", channel_name)
        except Exception as exc:
            LOG.warning("RDP channel %s: no overlapped file handle (%s); using WTSVirtualChannelRead/Write",
                        channel_name, exc)

    def _duplicate_file_handle(self) -> int:
        """The channel's file handle (WTSVirtualFileHandle), duplicated so it is ours to close."""
        pointer = ctypes.c_void_p()
        size = wintypes.DWORD()
        if not self._wts.WTSVirtualChannelQuery(self.handle, WTS_VIRTUAL_FILE_HANDLE, ctypes.byref(pointer),
                                                ctypes.byref(size)):
            raise WTSError(ctypes.get_last_error(), "WTSVirtualChannelQuery(WTSVirtualFileHandle) failed")
        try:
            if not pointer.value or size.value < ctypes.sizeof(wintypes.HANDLE):
                raise WTSError(f"WTSVirtualChannelQuery returned {size.value} bytes")
            source = ctypes.cast(pointer, ctypes.POINTER(wintypes.HANDLE)).contents.value
            k = _kernel32()
            duplicate = wintypes.HANDLE()
            process = k.GetCurrentProcess()
            if not k.DuplicateHandle(process, source, process, ctypes.byref(duplicate), 0, False,
                                     DUPLICATE_SAME_ACCESS):
                raise WTSError(ctypes.get_last_error(), "DuplicateHandle failed")
            return duplicate.value
        finally:
            self._wts.WTSFreeMemory(pointer)

    def _configure_api(self) -> None:
        self._wts.WTSVirtualChannelRead.argtypes = [wintypes.HANDLE, wintypes.ULONG, ctypes.c_void_p, wintypes.ULONG, ctypes.POINTER(wintypes.ULONG)]
        self._wts.WTSVirtualChannelRead.restype = wintypes.BOOL
        self._wts.WTSVirtualChannelWrite.argtypes = [wintypes.HANDLE, ctypes.c_void_p, wintypes.ULONG, ctypes.POINTER(wintypes.ULONG)]
        self._wts.WTSVirtualChannelWrite.restype = wintypes.BOOL
        self._wts.WTSVirtualChannelClose.argtypes = [wintypes.HANDLE]
        self._wts.WTSVirtualChannelClose.restype = wintypes.BOOL
        self._wts.WTSVirtualChannelQuery.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.POINTER(ctypes.c_void_p),
                                                     ctypes.POINTER(wintypes.DWORD)]
        self._wts.WTSVirtualChannelQuery.restype = wintypes.BOOL
        self._wts.WTSFreeMemory.argtypes = [ctypes.c_void_p]
        self._wts.WTSFreeMemory.restype = None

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
        file = getattr(self, "_file", None)
        if file is not None:
            try:
                data = file.read(READ_TIMEOUT_MS)
            except WTSError:
                if self._closed:
                    return b""
                raise
            return None if data is None else self._accept(data)
        buffer = self._read_buffer
        received = wintypes.ULONG()
        timeout = READ_TIMEOUT_MS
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
                return self._accept(buffer.raw[:received.value])
            return None
        if error in BENIGN_READ_ERRORS:
            return None
        raise WTSError(error, f"read from RDP channel {self.channel_name} failed")

    def _accept(self, data: bytes) -> bytes | None:
        """Feed one channel chunk; the completed message, or None while more are pending."""
        self._last_traffic = time.monotonic()
        LOG.debug("channel read %d bytes: %s", len(data), data[:32].hex(" "))
        message = self._reassembler.feed(data)
        if message is None:
            LOG.debug("chunk incomplete; %d bytes pending reassembly", self._reassembler.pending)
        return message

    async def read(self) -> bytes:
        while not self._closed:
            message = await asyncio.to_thread(self._blocking_read_once)
            if message is not None:
                return message
            if getattr(self, "_file", None) is None:
                # Fallback path: yield between polls so a waiting writer can take the handle lock.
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
        file = getattr(self, "_file", None)
        if file is not None:
            for offset in range(0, len(data), CHANNEL_CHUNK_LENGTH):
                file.write(data[offset:offset + CHANNEL_CHUNK_LENGTH])
            self._last_traffic = time.monotonic()
            return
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
            file = getattr(self, "_file", None)
            if file is not None:
                file.close()  # cancels pending I/O and waits for the kernel to let go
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
