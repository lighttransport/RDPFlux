from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import logging
import socket
import struct
from dataclasses import dataclass
from typing import Any

from .config import AgentConfig, ClientConfig, Endpoint, ForwardRule
from .mux import MuxPeer, MuxStream, StreamClosed, describe_exception
from .policy import resolve_allowed, validate_reverse_listener

LOG = logging.getLogger(__name__)


async def bridge_socket(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, stream: MuxStream,
                        idle_timeout: float = 0.0) -> None:
    loop = asyncio.get_running_loop()
    last_activity = loop.time()

    async def socket_to_mux() -> None:
        nonlocal last_activity
        while data := await reader.read(16 * 1024):
            last_activity = loop.time()
            await stream.write(data)
        await stream.write_eof()

    async def mux_to_socket() -> None:
        nonlocal last_activity
        while data := await stream.read(16 * 1024):
            last_activity = loop.time()
            writer.write(data)
            await writer.drain()
        if stream.remote_reset:
            raise StreamClosed(stream.close_reason or "mux stream reset by peer")
        if writer.can_write_eof():
            writer.write_eof()
            await writer.drain()

    async def idle_monitor() -> None:
        while True:
            await asyncio.sleep(min(1.0, idle_timeout))
            if loop.time() - last_activity >= idle_timeout:
                raise TimeoutError("idle timeout")

    pumps = {asyncio.create_task(socket_to_mux()), asyncio.create_task(mux_to_socket())}
    monitor = asyncio.create_task(idle_monitor()) if idle_timeout > 0 else None
    abort_reason = ""
    try:
        pending = set(pumps)
        watched = set(pumps)
        if monitor:
            watched.add(monitor)
        while pending:
            done, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                watched.discard(task)
                pending.discard(task)
                if task.cancelled():
                    continue
                exc = task.exception()
                if exc is not None:
                    abort_reason = describe_exception(exc)
                    pending.clear()
                    break
    except asyncio.CancelledError:
        abort_reason = "bridge cancelled"
        raise
    finally:
        if monitor:
            monitor.cancel()
        for task in pumps:
            task.cancel()
        await asyncio.gather(*pumps, return_exceptions=True)
        if monitor:
            await asyncio.gather(monitor, return_exceptions=True)
        with contextlib.suppress(Exception):
            await stream.close(abort_reason)
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()


async def bridge_tcp(left_reader: asyncio.StreamReader, left_writer: asyncio.StreamWriter,
                     right_reader: asyncio.StreamReader, right_writer: asyncio.StreamWriter,
                     idle_timeout: float = 0.0) -> None:
    """Bridge two ordinary TCP connections without involving the RDP mux."""
    loop = asyncio.get_running_loop()
    last_activity = loop.time()

    async def pump(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal last_activity
        while data := await reader.read(16 * 1024):
            last_activity = loop.time()
            writer.write(data)
            await writer.drain()
        if writer.can_write_eof():
            writer.write_eof()
            await writer.drain()

    async def idle_monitor() -> None:
        while True:
            await asyncio.sleep(min(1.0, idle_timeout))
            if loop.time() - last_activity >= idle_timeout:
                raise TimeoutError("idle timeout")

    pumps = {
        asyncio.create_task(pump(left_reader, right_writer)),
        asyncio.create_task(pump(right_reader, left_writer)),
    }
    monitor = asyncio.create_task(idle_monitor()) if idle_timeout > 0 else None
    try:
        watched = set(pumps)
        if monitor:
            watched.add(monitor)
        await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
    finally:
        if monitor:
            monitor.cancel()
        for task in pumps:
            task.cancel()
        await asyncio.gather(*pumps, return_exceptions=True)
        if monitor:
            await asyncio.gather(monitor, return_exceptions=True)
        for tcp_writer in (left_writer, right_writer):
            tcp_writer.close()
        await asyncio.gather(left_writer.wait_closed(), right_writer.wait_closed(),
                             return_exceptions=True)


class ClientForwarder:
    def __init__(self, peer: MuxPeer, config: ClientConfig) -> None:
        self.peer = peer
        self.config = config
        self.servers: list[asyncio.AbstractServer] = []
        self.tasks: set[asyncio.Task[Any]] = set()
        self.reverse_rules: dict[str, ForwardRule] = {}
        self.control_http: Any = None
        self.static_rules: list[tuple[str, ForwardRule]] = []
        self.runtime: dict[str, tuple[ForwardRule, asyncio.AbstractServer]] = {}
        self._runtime_counter = 0
        self._runtime_lock = asyncio.Lock()
        self._closing = False
        self.peer.set_handlers(on_open=self._on_open)

    def _spawn(self, coroutine: Any) -> None:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _accept(self, coroutine: Any, writer: asyncio.StreamWriter) -> None:
        if len(self.tasks) >= self.config.max_streams:
            coroutine.close()
            writer.close()
            return
        self._spawn(coroutine)

    async def start(self) -> None:
        await self.peer.start()
        await self.peer.wait_ready()
        for rule in [*self.config.local_forwards, *self.config.sync_forwards]:
            if rule.kind == "control":
                if self.config.control_listen is not None or self.control_http is not None:
                    raise ValueError("desktop control listener configured more than once")
                await self._start_control(rule.listen)
                continue
            server = await asyncio.start_server(
                lambda r, w, item=rule: self._accept(self._handle_local(r, w, item), w),
                rule.listen.host, rule.listen.port,
            )
            self.servers.append(server)
            self.static_rules.append(("local", rule))
            LOG.info("local forward %s -> %s", rule.listen, rule.target)
        for rule in self.config.proxy_forwards:
            server = await asyncio.start_server(
                lambda r, w, item=rule: self._accept(self._handle_proxy(r, w, item), w),
                rule.listen.host, rule.listen.port,
            )
            self.servers.append(server)
            self.static_rules.append(("proxy", rule))
            LOG.info("direct proxy %s -> %s", rule.listen, rule.target)
        for endpoint in self.config.socks:
            server = await asyncio.start_server(
                lambda r, w: self._accept(self._handle_socks(r, w), w), endpoint.host, endpoint.port,
            )
            self.servers.append(server)
            LOG.info("SOCKS5 listening on %s", endpoint)
        for index, rule in enumerate(self.config.reverse_forwards):
            rule_id = rule.name or f"reverse-{index + 1}"
            if rule_id in self.reverse_rules:
                raise ValueError(f"duplicate reverse rule name {rule_id}")
            self.reverse_rules[rule_id] = rule
            await self.peer.request_listener({"kind": "reverse", "rule_id": rule_id, "listen": str(rule.listen)})
            LOG.info("reverse forward %s -> client %s", rule.listen, rule.target)
        if self.config.control_listen is not None:
            await self._start_control(self.config.control_listen)

    async def _start_control(self, listen: Endpoint) -> None:
        from .control.client import ControlClient
        from .control.http import ControlHTTPServer

        server = ControlHTTPServer(
            ControlClient(self.peer), token=self.config.control_token,
            exec_enabled=self.config.enable_exec,
            files_enabled=self.config.enable_file_transfer,
            system_enabled=self.config.control_system_ops,
            clipboard_enabled=self.config.control_clipboard,
            max_sessions=self.config.control_max_sessions,
            session_idle_timeout=self.config.control_session_idle_timeout,
            forwards=self if self.config.control_forwards else None,
        )
        self.control_http = server
        self.servers.append(await server.start(listen.host, listen.port))
        LOG.info("desktop control REST API on %s (token %s)", listen,
                 "required" if self.config.control_token else "DISABLED (allow_no_token)")

    # --- runtime forwards (control API /v1/forwards)
    def _listen_allowed(self, endpoint: Endpoint) -> bool:
        host = endpoint.host.strip("[]").lower()
        if host == "localhost":
            return True
        try:
            if ipaddress.ip_address(host).is_loopback:
                return True
        except ValueError:
            return False
        return host in {h.strip("[]").lower() for h in self.config.control_forward_hosts}

    def list_forwards(self) -> list[dict[str, Any]]:
        """Configured and runtime forwards with their bound addresses."""
        out: list[dict[str, Any]] = []
        for kind, rule in self.static_rules:
            out.append({"id": None, "kind": kind, "name": rule.name, "listen": str(rule.listen),
                        "target": str(rule.target), "runtime": False})
        for forward_id, (rule, server) in self.runtime.items():
            bound = [s.getsockname() for s in server.sockets or []]
            out.append({"id": forward_id, "kind": "local", "name": rule.name, "listen": str(rule.listen),
                        "bound": [f"{b[0]}:{b[1]}" for b in bound], "target": str(rule.target),
                        "runtime": True})
        return out

    async def add_forward(self, listen: str, target: str, name: str = "") -> dict[str, Any]:
        """Open a local listener whose connections go to `target` through the agent (like a
        local_forwards rule, but without restarting the client). The agent's target policy
        still applies to every connection."""
        from .config import ConfigError, parse_endpoint
        try:
            listen_ep = parse_endpoint(listen, default_host="127.0.0.1", allow_zero_port=True)
            target_ep = parse_endpoint(target)
        except (ConfigError, ValueError) as exc:
            raise ValueError(str(exc)) from exc
        if not self._listen_allowed(listen_ep):
            raise PermissionError(f"listen host {listen_ep.host} is not loopback and not in control.forward_hosts")
        rule = ForwardRule(listen_ep, target_ep, name)
        async with self._runtime_lock:
            if self._closing:
                raise PermissionError("client is closing")
            if len(self.runtime) >= self.config.control_max_forwards:
                raise PermissionError(f"too many runtime forwards (max {self.config.control_max_forwards})")
            server = await asyncio.start_server(
                lambda r, w: self._accept(self._handle_local(r, w, rule), w),
                listen_ep.host, listen_ep.port,
            )
            self._runtime_counter += 1
            forward_id = f"f{self._runtime_counter}"
            self.runtime[forward_id] = (rule, server)
        LOG.info("runtime forward %s: %s -> %s", forward_id, listen_ep, target_ep)
        return next(f for f in self.list_forwards() if f["id"] == forward_id)

    async def remove_forward(self, forward_id: str) -> bool:
        entry = self.runtime.pop(forward_id, None)
        if entry is None:
            return False
        entry[1].close()
        with contextlib.suppress(Exception):
            await entry[1].wait_closed()
        LOG.info("runtime forward %s removed", forward_id)
        return True

    async def _handle_local(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, rule: ForwardRule) -> None:
        try:
            if rule.target is None:
                raise ValueError("local control forwarding must be handled by the control HTTP server")
            stream = await self.peer.open_stream({"kind": "tcp", "host": rule.target.host, "port": rule.target.port}, self.config.connect_timeout)
            await bridge_socket(reader, writer, stream, self.config.idle_timeout)
        except Exception as exc:
            LOG.warning("forward to %s failed: %s", rule.target, describe_exception(exc))
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def _handle_proxy(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                            rule: ForwardRule) -> None:
        target_writer: asyncio.StreamWriter | None = None
        try:
            if rule.target is None:
                raise ValueError("control is not valid for proxy forwarding")
            target_reader, target_writer = await asyncio.wait_for(
                asyncio.open_connection(rule.target.host, rule.target.port),
                self.config.connect_timeout,
            )
            await bridge_tcp(reader, writer, target_reader, target_writer, self.config.idle_timeout)
        except Exception as exc:
            LOG.warning("direct proxy to %s failed: %s", rule.target, describe_exception(exc))
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            if target_writer is not None:
                target_writer.close()
                with contextlib.suppress(Exception):
                    await target_writer.wait_closed()

    async def _handle_socks(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        stream: MuxStream | None = None
        try:
            target = await asyncio.wait_for(
                self._read_socks_target(reader, writer), self.config.connect_timeout,
            )
            if target is None:
                return
            host, port = target
            stream = await self.peer.open_stream({"kind": "tcp", "host": host, "port": port}, self.config.connect_timeout)
            await self._socks_reply(writer, 0)
            await bridge_socket(reader, writer, stream, self.config.idle_timeout)
        except (asyncio.IncompleteReadError, UnicodeError):
            pass
        except Exception as exc:
            LOG.warning("SOCKS connection failed: %s", describe_exception(exc))
            if stream is None:
                with contextlib.suppress(Exception):
                    await self._socks_reply(writer, 5)
        finally:
            if not writer.is_closing():
                writer.close()
                with contextlib.suppress(Exception):
                    await writer.wait_closed()

    async def _read_socks_target(self, reader: asyncio.StreamReader,
                                 writer: asyncio.StreamWriter) -> tuple[str, int] | None:
        version, methods_count = await reader.readexactly(2)
        methods = await reader.readexactly(methods_count)
        if version != 5 or 0 not in methods:
            writer.write(b"\x05\xff")
            await writer.drain()
            return None
        writer.write(b"\x05\x00")
        await writer.drain()
        version, command, reserved, address_type = await reader.readexactly(4)
        if version != 5 or command != 1 or reserved != 0:
            await self._socks_reply(writer, 7)
            return None
        if address_type == 1:
            host = socket.inet_ntop(socket.AF_INET, await reader.readexactly(4))
        elif address_type == 4:
            host = socket.inet_ntop(socket.AF_INET6, await reader.readexactly(16))
        elif address_type == 3:
            length = (await reader.readexactly(1))[0]
            if length == 0:
                raise ValueError("empty SOCKS hostname")
            host = (await reader.readexactly(length)).decode("idna")
        else:
            await self._socks_reply(writer, 8)
            return None
        (port,) = struct.unpack("!H", await reader.readexactly(2))
        if port == 0:
            await self._socks_reply(writer, 8)
            return None
        return host, port

    @staticmethod
    async def _socks_reply(writer: asyncio.StreamWriter, status: int) -> None:
        writer.write(bytes((5, status, 0, 1)) + b"\x00\x00\x00\x00\x00\x00")
        await writer.drain()

    async def _on_open(self, stream: MuxStream, metadata: dict[str, Any]) -> None:
        if metadata.get("kind") != "reverse":
            raise ValueError("agent may only initiate configured reverse streams")
        rule_id = metadata.get("rule_id")
        if not isinstance(rule_id, str) or rule_id not in self.reverse_rules:
            raise ValueError("unknown reverse rule")
        target = self.reverse_rules[rule_id].target
        if target is None:
            raise ValueError("reverse control forwarding is not supported")
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(target.host, target.port), self.config.connect_timeout,
        )
        if len(self.tasks) >= self.config.max_streams:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            raise ConnectionError("forwarding task limit reached")
        self._spawn(bridge_socket(reader, writer, stream, self.config.idle_timeout))

    async def _close_runtime(self) -> None:
        self._closing = True
        async with self._runtime_lock:
            forward_ids = list(self.runtime)
        for forward_id in forward_ids:
            await self.remove_forward(forward_id)

    async def close(self) -> None:
        await self._close_runtime()
        for server in self.servers:
            server.close()
        await asyncio.gather(*(server.wait_closed() for server in self.servers), return_exceptions=True)
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.peer.close()


@dataclass(slots=True)
class _ReverseListener:
    request_id: int
    rule_id: str
    server: asyncio.AbstractServer


class AgentForwarder:
    def __init__(self, peer: MuxPeer, config: AgentConfig, control: Any = None) -> None:
        self.peer = peer
        self.config = config
        self.control = control
        self.listeners: dict[str, _ReverseListener] = {}
        self.listeners_by_request: dict[int, _ReverseListener] = {}
        self.tasks: set[asyncio.Task[Any]] = set()
        self.peer.set_handlers(on_open=self._on_open, on_listen=self._on_listen,
                               on_cancel_listen=self._cancel_listener)

    def _spawn(self, coroutine: Any) -> None:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def _accept(self, coroutine: Any, writer: asyncio.StreamWriter) -> None:
        if len(self.tasks) >= self.config.max_streams:
            coroutine.close()
            writer.close()
            return
        self._spawn(coroutine)

    async def start(self) -> None:
        await self.peer.start()
        await self.peer.wait_ready()

    async def _connect_allowed(self, target: Endpoint) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        addresses = await resolve_allowed(target, self.config)
        last_error: Exception | None = None
        for family, address in addresses:
            try:
                return await asyncio.wait_for(
                    asyncio.open_connection(address, target.port, family=family), self.config.connect_timeout,
                )
            except (OSError, asyncio.TimeoutError) as exc:
                last_error = exc
        raise ConnectionError(f"cannot connect to {target}: {last_error}")

    async def _on_open(self, stream: MuxStream, metadata: dict[str, Any]) -> None:
        if metadata.get("kind") == "control":
            if not self.config.enable_control or self.control is None:
                raise ValueError("desktop control is disabled")
            if len(self.tasks) >= self.config.max_streams:
                raise ConnectionError("forwarding task limit reached")
            self._spawn(self.control.handle(stream))
            return
        if metadata.get("kind") != "tcp":
            raise ValueError("unsupported stream kind")
        host, port = metadata.get("host"), metadata.get("port")
        if (not isinstance(host, str) or isinstance(port, bool)
                or not isinstance(port, int) or not 1 <= port <= 65535):
            raise ValueError("invalid TCP destination")
        reader, writer = await self._connect_allowed(Endpoint(host, port))
        if len(self.tasks) >= self.config.max_streams:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
            raise ConnectionError("forwarding task limit reached")
        self._spawn(bridge_socket(reader, writer, stream))

    async def _on_listen(self, request_id: int, metadata: dict[str, Any]) -> dict[str, Any]:
        if metadata.get("kind") != "reverse":
            raise ValueError("unsupported listener kind")
        rule_id, raw_listen = metadata.get("rule_id"), metadata.get("listen")
        if not isinstance(rule_id, str) or not rule_id or not isinstance(raw_listen, str):
            raise ValueError("invalid reverse listener")
        if rule_id in self.listeners:
            raise ValueError("reverse listener already exists")
        from .config import parse_endpoint
        endpoint = parse_endpoint(raw_listen)
        validate_reverse_listener(endpoint, self.config)
        server = await asyncio.start_server(
            lambda r, w: self._accept(self._handle_reverse(r, w, rule_id), w), endpoint.host, endpoint.port,
        )
        listener = _ReverseListener(request_id, rule_id, server)
        self.listeners[rule_id] = listener
        self.listeners_by_request[request_id] = listener
        return {"rule_id": rule_id, "listen": str(endpoint)}

    async def _cancel_listener(self, request_id: int) -> None:
        listener = self.listeners_by_request.pop(request_id, None)
        if listener is None:
            return
        self.listeners.pop(listener.rule_id, None)
        listener.server.close()
        await listener.server.wait_closed()

    async def _handle_reverse(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, rule_id: str) -> None:
        try:
            stream = await self.peer.open_stream({"kind": "reverse", "rule_id": rule_id}, self.config.connect_timeout)
            await bridge_socket(reader, writer, stream)
        except Exception as exc:
            LOG.warning("reverse stream %s failed: %s", rule_id, describe_exception(exc))
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    async def close(self) -> None:
        for listener in self.listeners.values():
            listener.server.close()
        await asyncio.gather(*(x.server.wait_closed() for x in self.listeners.values()), return_exceptions=True)
        self.listeners.clear()
        self.listeners_by_request.clear()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.peer.close()
