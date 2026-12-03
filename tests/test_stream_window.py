"""Negotiated per-stream receive windows (HELLO "recv_window"), compatible with older peers."""
import asyncio
import time

import pytest

from rdpflux.config import ConfigError, load_agent_config, load_client_config
from rdpflux.mux import (DEFAULT_STREAM_WINDOW, INITIAL_WINDOW, MAX_AGGREGATE_WINDOW, MAX_BUFFERED_DATA,
                         MAX_STREAM_WINDOW, MIN_STREAM_WINDOW, MuxPeer, MuxStream, effective_stream_window)
from rdpflux.protocol import Frame, MessageType, ProtocolError, decode_control, encode_control
from rdpflux.transport import AsyncTransport, MemoryTransport


class LegacyPeer(MuxPeer):
    """A protocol-v1 peer from before recv_window: its HELLO has no recv_window and it
    sends and accepts exactly INITIAL_WINDOW per stream."""

    async def _send_hello(self) -> None:
        hello = decode_control(self._hello_payload)
        hello.pop("recv_window", None)
        await self._send(Frame(MessageType.HELLO, payload=encode_control(hello)))

    def _maybe_ready(self) -> None:
        self.send_window = self.receive_window = INITIAL_WINDOW
        super()._maybe_ready()


class DelayedTransport(AsyncTransport):
    """In-memory transport that delivers each write `delay` seconds later, in order."""

    def __init__(self, delay: float) -> None:
        self.delay, self.peer, self.closed = delay, None, False
        self._incoming: asyncio.Queue = asyncio.Queue()

    @classmethod
    def pair(cls, delay: float):
        a, b = cls(delay), cls(delay)
        a.peer, b.peer = b, a
        return a, b

    async def read(self) -> bytes:
        due, data = await self._incoming.get()
        if data is None:
            return b""
        wait = due - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        return data

    async def write(self, data: bytes) -> None:
        if self.closed or self.peer is None or self.peer.closed:
            raise ConnectionError("transport is closed")
        await self.peer._incoming.put((time.monotonic() + self.delay, bytes(data)))

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            await self._incoming.put((0, None))
            if self.peer is not None:
                await self.peer._incoming.put((0, None))


async def connect(client_cls=MuxPeer, agent_cls=MuxPeer, client_window=DEFAULT_STREAM_WINDOW,
                  agent_window=DEFAULT_STREAM_WINDOW, transport=None):
    left, right = transport or MemoryTransport.pair()
    client = client_cls(left, role="client", keepalive_interval=0, stream_window=client_window)
    agent = agent_cls(right, role="agent", keepalive_interval=0, stream_window=agent_window)
    accepted: asyncio.Queue = asyncio.Queue()

    async def on_open(stream, _metadata):
        await accepted.put(stream)

    agent.set_handlers(on_open=on_open)
    client.set_handlers(on_open=on_open)
    await asyncio.gather(client.start(), agent.start())
    await asyncio.wait_for(asyncio.gather(client.wait_ready(), agent.wait_ready()), 5)
    return client, agent, accepted


async def transfer(client, accepted, size):
    stream = await client.open_stream({"kind": "tcp", "host": "127.0.0.1", "port": 1})
    remote = await asyncio.wait_for(accepted.get(), 5)

    async def drain():
        got = 0
        while got < size:
            data = await remote.read(1 << 20)
            assert data
            got += len(data)
        return got

    reader = asyncio.create_task(drain())
    await stream.write(b"z" * size)
    assert await asyncio.wait_for(reader, 30) == size
    return stream, remote


async def test_hello_keeps_the_v1_window_field_for_older_peers():
    left, _right = MemoryTransport.pair()
    peer = MuxPeer(left, role="client", keepalive_interval=0, handshake_retransmit=0, stream_window=2 << 20)
    await peer.start()
    hello = decode_control(peer._hello_payload)
    assert hello["window"] == INITIAL_WINDOW, "older peers reject any other value"
    assert hello["recv_window"] == 2 << 20
    await peer.close()


async def test_new_peers_use_each_others_receive_window():
    client, agent, accepted = await connect(client_window=2 << 20, agent_window=MIN_STREAM_WINDOW)
    assert (client.send_window, client.receive_window) == (MIN_STREAM_WINDOW, 2 << 20)
    assert (agent.send_window, agent.receive_window) == (2 << 20, MIN_STREAM_WINDOW)
    stream, remote = await transfer(client, accepted, 3 << 20)
    assert stream._send_window == MIN_STREAM_WINDOW and remote._receive_window == MIN_STREAM_WINDOW
    await asyncio.gather(client.close(), agent.close())


@pytest.mark.parametrize("legacy_side", ["client", "agent"])
async def test_older_peer_gets_the_v1_window_both_ways(legacy_side):
    client_cls, agent_cls = (LegacyPeer, MuxPeer) if legacy_side == "client" else (MuxPeer, LegacyPeer)
    client, agent, accepted = await connect(client_cls, agent_cls, client_window=8 << 20, agent_window=8 << 20)
    for peer in (client, agent):
        assert (peer.send_window, peer.receive_window) == (INITIAL_WINDOW, INITIAL_WINDOW)
    await transfer(client, accepted, 2 << 20)  # many window updates, no window violation
    await asyncio.gather(client.close(), agent.close())


async def test_invalid_peer_receive_window_is_rejected():
    left, _right = MemoryTransport.pair()
    peer = MuxPeer(left, role="agent", keepalive_interval=0, handshake_retransmit=0)
    for bad in (1, MAX_STREAM_WINDOW + 1, "big", True):
        hello = {"role": "client", "version": 1, "nonce": "a", "window": INITIAL_WINDOW, "recv_window": bad}
        with pytest.raises(ProtocolError, match="receive window"):
            await peer._dispatch(Frame(MessageType.HELLO, payload=encode_control(hello)))
    await peer.close()


def test_stream_window_argument_is_validated():
    left, _ = MemoryTransport.pair()
    for bad in (MIN_STREAM_WINDOW - 1, MAX_STREAM_WINDOW + 1, 1.5, True):
        with pytest.raises(ValueError):
            MuxPeer(left, role="client", stream_window=bad)


def test_advertised_window_keeps_total_receive_memory_bounded():
    assert effective_stream_window(DEFAULT_STREAM_WINDOW, 128) == DEFAULT_STREAM_WINDOW  # defaults: 128 MiB
    assert effective_stream_window(MAX_STREAM_WINDOW, 128) == MAX_AGGREGATE_WINDOW // 128
    assert effective_stream_window(MAX_STREAM_WINDOW, 4096) == MIN_STREAM_WINDOW
    for streams in (1, 8, 128, 1000, 4096):
        for window in (MIN_STREAM_WINDOW, DEFAULT_STREAM_WINDOW, MAX_STREAM_WINDOW):
            assert effective_stream_window(window, streams) * streams <= max(MAX_AGGREGATE_WINDOW,
                                                                             MIN_STREAM_WINDOW * streams)
    left, _ = MemoryTransport.pair()
    peer = MuxPeer(left, role="client", max_streams=4096, stream_window=MAX_STREAM_WINDOW)
    assert peer.stream_window == MIN_STREAM_WINDOW


async def test_aggregate_receive_limit_holds_every_full_window():
    client, agent, _ = await connect(client_window=1 << 20, agent_window=1 << 20)
    assert client.max_buffered_incoming == max(MAX_BUFFERED_DATA, (1 << 20) * client.max_streams)
    await asyncio.gather(client.close(), agent.close())
    left, _ = MemoryTransport.pair()
    fresh = MuxPeer(left, role="client", max_streams=8)
    assert fresh.max_buffered_incoming == MAX_BUFFERED_DATA, "before the handshake: the v1 window"


async def test_receive_window_is_enforced_at_the_negotiated_size():
    client, agent, accepted = await connect(client_window=MIN_STREAM_WINDOW, agent_window=MIN_STREAM_WINDOW)
    stream = MuxStream(client, 99)
    client.streams[99] = stream
    await stream._receive(b"x" * MIN_STREAM_WINDOW)
    with pytest.raises(ProtocolError, match="receive window"):
        await stream._receive(b"x")
    await asyncio.gather(client.close(), agent.close())


async def test_larger_window_speeds_up_a_high_latency_transfer():
    async def timed(window):
        client, agent, accepted = await connect(client_window=window, agent_window=window,
                                                transport=DelayedTransport.pair(0.02))
        start = time.monotonic()
        await transfer(client, accepted, 4 << 20)
        elapsed = time.monotonic() - start
        await asyncio.gather(client.close(), agent.close())
        return elapsed

    small, large = await timed(INITIAL_WINDOW), await timed(2 << 20)
    assert large * 2 < small, (small, large)


def test_config_stream_window(tmp_path):
    client = tmp_path / "client.json"
    client.write_text('{"limits": {"stream_window": 2097152}}')
    assert load_client_config(client).stream_window == 2 << 20
    agent = tmp_path / "agent.json"
    agent.write_text('{"stream_window": 524288}')
    assert load_agent_config(agent).stream_window == 512 << 10
    assert load_client_config(None).stream_window == DEFAULT_STREAM_WINDOW
    client.write_text('{"limits": {"stream_window": 1024}}')
    with pytest.raises(ConfigError, match="stream_window"):
        load_client_config(client)


def test_callback_queue_takes_whatever_the_windows_allow():
    """The mstsc callback queue must not close the channel for data the peer may legally send."""
    from rdpflux.mux import RECEIVE_QUEUE_SLACK
    from rdpflux.transport import MAX_CALLBACK_BUFFER, CallbackTransport

    transport = CallbackTransport(lambda data: None)
    peer = MuxPeer(transport, role="client", max_streams=16, stream_window=4 << 20)
    hello = {"role": "agent", "version": 1, "nonce": "n", "window": INITIAL_WINDOW, "recv_window": 1 << 20}
    asyncio.run(peer._dispatch(Frame(MessageType.HELLO, payload=encode_control(hello))))
    assert peer.receive_window == 4 << 20
    allowed = peer.max_buffered_incoming + RECEIVE_QUEUE_SLACK
    assert allowed > MAX_CALLBACK_BUFFER
    chunk = b"d" * 1590  # a DVC message as the agent sends them
    for _ in range(allowed // len(chunk)):  # every stream's full window, queued before the loop reads
        assert transport.feed_from_thread(chunk)
    with pytest.raises(BufferError):
        transport.feed_from_thread(b"d" * (len(chunk) * 2))  # beyond what the protocol permits


def test_callback_queue_keeps_its_floor_for_an_older_peer():
    from rdpflux.transport import MAX_CALLBACK_BUFFER, CallbackTransport

    transport = CallbackTransport(lambda data: None)
    peer = MuxPeer(transport, role="client", max_streams=4)
    hello = {"role": "agent", "version": 1, "nonce": "n", "window": INITIAL_WINDOW}
    asyncio.run(peer._dispatch(Frame(MessageType.HELLO, payload=encode_control(hello))))
    assert transport._max_bytes >= MAX_CALLBACK_BUFFER
    assert transport._max_bytes >= peer.max_buffered_incoming


async def test_retransmitted_hello_with_a_different_receive_window_is_rejected():
    left, _right = MemoryTransport.pair()
    peer = MuxPeer(left, role="agent", keepalive_interval=0, handshake_retransmit=0)
    hello = {"role": "client", "version": 1, "nonce": "a", "window": INITIAL_WINDOW, "recv_window": 1 << 20}
    await peer._dispatch(Frame(MessageType.HELLO, payload=encode_control(hello)))
    hello["recv_window"] = 2 << 20
    with pytest.raises(ProtocolError, match="changed"):
        await peer._dispatch(Frame(MessageType.HELLO, payload=encode_control(hello)))
    assert peer.send_window == 1 << 20, "windows do not change after the first HELLO"
    await peer.close()


async def test_different_max_streams_on_each_side():
    left, right = MemoryTransport.pair()
    client = MuxPeer(left, role="client", keepalive_interval=0, max_streams=4096, stream_window=MAX_STREAM_WINDOW)
    agent = MuxPeer(right, role="agent", keepalive_interval=0, max_streams=4, stream_window=MAX_STREAM_WINDOW)
    accepted: asyncio.Queue = asyncio.Queue()

    async def on_open(stream, _metadata):
        await accepted.put(stream)

    agent.set_handlers(on_open=on_open)
    client.set_handlers(on_open=on_open)
    await asyncio.gather(client.start(), agent.start())
    await asyncio.wait_for(asyncio.gather(client.wait_ready(), agent.wait_ready()), 5)
    assert client.receive_window == MIN_STREAM_WINDOW  # 4096 streams: clamped to the floor
    assert agent.receive_window == MAX_STREAM_WINDOW   # 4 streams x 16 MiB fits in 256 MiB
    assert client.send_window == MAX_STREAM_WINDOW and agent.send_window == MIN_STREAM_WINDOW
    await transfer(client, accepted, 3 << 20)
    await asyncio.gather(client.close(), agent.close())
