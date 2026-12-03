"""OverlappedFile against real Windows overlapped I/O, over a message-mode named pipe.

The RDP channel's file handle (WTSVirtualFileHandle) is likewise opened for overlapped
I/O and returns one channel chunk per ReadFile, so a pipe exercises the same calls.
"""
import asyncio
import ctypes
import os
import random
import threading
import time
import uuid

import pytest

pytestmark = pytest.mark.skipif(os.name != "nt", reason="overlapped I/O is Windows-only")

if os.name == "nt":
    from ctypes import wintypes

    from rdpflux.windows_wts import (CHANNEL_CHUNK_LENGTH, CHANNEL_FLAG_FIRST, CHANNEL_FLAG_LAST,
                                     CHANNEL_PDU_HEADER, ChunkReassembler, OverlappedFile, WTSError)

PIPE_ACCESS_DUPLEX = 0x3
FILE_FLAG_OVERLAPPED = 0x40000000
PIPE_TYPE_MESSAGE = 0x4
PIPE_READMODE_MESSAGE = 0x2
GENERIC_READ = 0x80000000
GENERIC_WRITE = 0x40000000
OPEN_EXISTING = 3
INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value


def pipe_pair(buffer=65536):
    """Two overlapped handles joined by a message-mode named pipe."""
    k = ctypes.WinDLL("kernel32", use_last_error=True)
    k.CreateNamedPipeW.restype = wintypes.HANDLE
    k.CreateNamedPipeW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD,
                                   wintypes.DWORD, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p]
    k.CreateFileW.restype = wintypes.HANDLE
    k.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                              wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    name = rf"\\.\pipe\rdpflux-test-{uuid.uuid4().hex}"
    server = k.CreateNamedPipeW(name, PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED,
                                PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE, 1, buffer, buffer, 0, None)
    assert server and server != INVALID_HANDLE_VALUE, ctypes.get_last_error()
    client = k.CreateFileW(name, GENERIC_READ | GENERIC_WRITE, 0, None, OPEN_EXISTING, FILE_FLAG_OVERLAPPED, None)
    assert client and client != INVALID_HANDLE_VALUE, ctypes.get_last_error()
    # A client end opens in byte-read mode; read whole messages, as the channel handle does.
    mode = wintypes.DWORD(PIPE_READMODE_MESSAGE)
    assert k.SetNamedPipeHandleState(wintypes.HANDLE(client), ctypes.byref(mode), None, None), ctypes.get_last_error()
    a = OverlappedFile(server, 65536, CHANNEL_CHUNK_LENGTH, owns_handle=True)
    # b plays the RDP stack's side, which also writes CHANNEL_PDU_HEADER + chunk
    b = OverlappedFile(client, 65536, 65536, owns_handle=True)
    return a, b


def read_until(f, timeout=5.0, poll_ms=200):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = f.read(poll_ms)
        if data is not None:
            return data
    raise AssertionError("no message")


def test_a_message_that_arrives_after_a_timeout_is_not_lost():
    a, b = pipe_pair()
    try:
        assert a.read(10) is None  # times out; the read stays pending
        b.write(b"late")
        assert read_until(a) == b"late"
    finally:
        a.close(); b.close()


def test_no_message_is_lost_with_1ms_polls_under_load():
    """The failure the short WTS poll had: many messages, polls timing out between them."""
    a, b = pipe_pair()
    rng = random.Random(1)
    sent = [rng.randbytes(rng.randint(1, CHANNEL_CHUNK_LENGTH)) for _ in range(3000)]

    def writer():
        for i, m in enumerate(sent):
            b.write(m)
            if i % 50 == 0:
                time.sleep(0.002)

    t = threading.Thread(target=writer)
    t.start()
    got, timeouts = [], 0
    deadline = time.monotonic() + 60
    while len(got) < len(sent) and time.monotonic() < deadline:
        data = a.read(1)
        if data is None:
            timeouts += 1
        else:
            got.append(data)
    t.join()
    a.close(); b.close()
    assert timeouts > 0, "the test must actually time polls out"
    assert got == sent


def test_a_write_does_not_wait_for_a_pending_read():
    a, b = pipe_pair()
    try:
        started = threading.Event()
        result = {}

        def long_read():
            started.set()
            result["data"] = a.read(5000)

        t = threading.Thread(target=long_read)
        t.start()
        started.wait()
        time.sleep(0.05)
        t0 = time.monotonic()
        a.write(b"reply")  # same handle, while its read waits for up to 5 s
        assert read_until(b, 2) == b"reply"
        assert time.monotonic() - t0 < 1.0
        b.write(b"wake")
        t.join(5)
        assert result["data"] == b"wake"
    finally:
        a.close(); b.close()


def test_close_cancels_a_pending_read_promptly():
    a, b = pipe_pair()
    errors = []

    def reader():
        try:
            while True:
                a.read(10_000)
        except WTSError as exc:
            errors.append(exc)

    t = threading.Thread(target=reader)
    t.start()
    time.sleep(0.1)
    t0 = time.monotonic()
    a.close()
    t.join(5)
    assert not t.is_alive() and errors
    assert time.monotonic() - t0 < 2.0
    a.close()  # idempotent
    b.close()


def test_close_unblocks_a_write_the_peer_never_reads():
    a, b = pipe_pair(buffer=4096)
    errors = []

    def writer():
        try:
            while True:
                a.write(b"w" * CHANNEL_CHUNK_LENGTH)
        except WTSError as exc:
            errors.append(exc)

    t = threading.Thread(target=writer)
    t.start()
    time.sleep(0.3)
    assert t.is_alive(), "the write should be blocked on the full pipe"
    t0 = time.monotonic()
    a.close()
    t.join(5)
    assert not t.is_alive() and errors
    assert time.monotonic() - t0 < 2.0
    b.close()


def test_transport_reassembles_and_chunks_over_overlapped_io():
    """WTSChannelTransport's read()/write() on the overlapped path, end to end."""
    from rdpflux.windows_wts import WTSChannelTransport

    a, b = pipe_pair()
    transport = object.__new__(WTSChannelTransport)
    transport.handle = None
    transport.channel_name = "test"
    transport._closed = False
    transport._write_lock = asyncio.Lock()
    transport._io_lock = threading.Lock()
    transport._last_traffic = float("-inf")
    transport._reassembler = ChunkReassembler()
    transport._file = a

    body = bytes(range(256)) * 20  # 5120 bytes: four channel chunks
    parts = [body[i:i + CHANNEL_CHUNK_LENGTH] for i in range(0, len(body), CHANNEL_CHUNK_LENGTH)]
    for i, part in enumerate(parts):
        flags = (CHANNEL_FLAG_FIRST if i == 0 else 0) | (CHANNEL_FLAG_LAST if i == len(parts) - 1 else 0)
        b.write(CHANNEL_PDU_HEADER.pack(len(body), flags) + part)

    async def run():
        assert await asyncio.wait_for(transport.read(), 5) == body
        await transport.write(body)

    asyncio.run(run())
    got = b"".join(read_until(b) for _ in parts)
    assert got == body  # written in CHANNEL_CHUNK_LENGTH pieces, without headers
    a.close(); b.close()
