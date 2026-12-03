from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

from .client import ControlClient, ControlError, ControlRequestTooLarge
from .openapi import build_spec

LOG = logging.getLogger(__name__)

MAX_REQUEST_BODY = 128 * 1024 * 1024
MAX_HEADERS = 64 * 1024
_STATUS = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden",
           404: "Not Found", 405: "Method Not Allowed", 409: "Conflict", 413: "Payload Too Large",
           429: "Too Many Requests",
           500: "Internal Server Error", 502: "Bad Gateway"}


class ControlHTTPServer:
    """Loopback REST facade over a ControlClient.

    Runs on the client's event loop and shares its mux peer, so there is no extra
    process hop between the LLM and the tunnel. A bearer token guards it because
    a loopback listener is reachable by any local process.
    """

    def __init__(self, control: ControlClient, *, token: str,
                 exec_enabled: bool = False, files_enabled: bool = False,
                 system_enabled: bool = False, clipboard_enabled: bool = False,
                 max_sessions: int = 8, session_idle_timeout: float = 1800.0,
                 forwards: Any = None) -> None:
        self.control = control
        # The client's forwarder when control.forwards is enabled: /v1/forwards manages
        # local listeners at runtime. None keeps the routes disabled.
        self.forwards = forwards
        self.token = token
        self._spec = build_spec(exec_enabled=exec_enabled, files_enabled=files_enabled,
                                system_enabled=system_enabled, clipboard_enabled=clipboard_enabled,
                                forwards_enabled=forwards is not None)
        self._server: asyncio.AbstractServer | None = None
        self._shells: dict[str, Any] = {}
        self._shell_touched: dict[str, float] = {}
        self.max_sessions = max_sessions
        self.session_idle_timeout = session_idle_timeout

    async def start(self, host: str, port: int) -> asyncio.AbstractServer:
        self._server = await asyncio.start_server(self._handle, host, port)
        return self._server

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            with contextlib_suppress():
                await self._server.wait_closed()
        await asyncio.gather(*(shell.close() for shell in self._shells.values()),
                             return_exceptions=True)
        self._shells.clear()
        self._shell_touched.clear()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await _read_request(reader)
            if request is None:
                return
            method, path, headers, body = request
            status, ctype, payload = await self._route(method, path, headers, body)
        except _HTTPError as exc:
            status, ctype, payload = exc.status, "application/json", _json_error(exc.message)
        except Exception as exc:
            LOG.exception("control HTTP handler failed")
            status, ctype, payload = 500, "application/json", _json_error(str(exc))
        else:
            pass
        try:
            await _write_response(writer, status, ctype, payload)
        finally:
            writer.close()
            with contextlib_suppress():
                await writer.wait_closed()

    async def _route(self, method: str, path: str, headers: dict[str, str],
                     body: bytes) -> tuple[int, str, bytes]:
        parsed = urlsplit(path)
        route = parsed.path
        query = parse_qs(parsed.query)

        if route == "/openapi.json" and method == "GET":
            return 200, "application/json", _dumps(self._spec)
        if route in ("/health", "/") and method == "GET":
            return 200, "application/json", _dumps({"ok": True})

        self._authorize(headers)

        if route == "/v1/screenshot" and method == "POST":
            return await self._screenshot(_json_body(body))
        if route == "/v1/action" and method == "POST":
            return await self._forward("action", _json_body(body))
        if route == "/v1/exec" and method == "POST":
            return await self._forward("exec", _json_body(body))
        if route == "/v1/dir" and method == "GET":
            return await self._forward("list_dir", {"path": _one(query, "path", ".")})
        if route == "/v1/system/processes" and method == "GET":
            return await self._forward("system_process_list", {})
        if route == "/v1/system/processes/terminate" and method == "POST":
            return await self._forward("system_process_terminate", _json_body(body))
        if route == "/v1/system/services" and method == "GET":
            return await self._forward("system_service_list", {"name": _one(query, "name", "")})
        if route == "/v1/system/services/control" and method == "POST":
            return await self._forward("system_service_control", _json_body(body))
        if route == "/v1/system/tasks" and method == "GET":
            return await self._forward("system_task_list", {"name": _one(query, "name", "")})
        if route == "/v1/system/tasks/run" and method == "POST":
            return await self._forward("system_task_run", _json_body(body))
        if route == "/v1/system/diagnostics" and method == "GET":
            return await self._forward("system_diagnostics", {})
        if route == "/v1/clipboard" and method == "GET":
            return await self._forward("clipboard_read", {})
        if route == "/v1/clipboard" and method == "PUT":
            return await self._forward("clipboard_write", _json_body(body))
        if route == "/v1/sessions" and method == "POST":
            return await self._session_open(_json_body(body))
        if route.startswith("/v1/sessions/"):
            return await self._session_route(method, route, body)
        if route == "/v1/file":
            return await self._file(method, query, body)
        if route == "/v1/forwards" or route.startswith("/v1/forwards/"):
            return await self._forwards_route(method, route, body)
        raise _HTTPError(404, f"no route for {method} {route}")

    async def _reap_idle_sessions(self) -> None:
        if self.session_idle_timeout <= 0:
            return
        now = time.monotonic()
        stale = [session_id for session_id, touched in self._shell_touched.items()
                 if now - touched > self.session_idle_timeout]
        for session_id in stale:
            shell = self._shells.pop(session_id, None)
            self._shell_touched.pop(session_id, None)
            if shell is not None:
                await shell.close()

    async def _session_open(self, params: dict[str, Any]) -> tuple[int, str, bytes]:
        await self._reap_idle_sessions()
        if len(self._shells) >= self.max_sessions:
            raise _HTTPError(429, f"too many concurrent sessions (max {self.max_sessions})")
        try:
            shell = await self.control.open_shell(
                program=params.get("program", "powershell"), cwd=params.get("cwd"))
        except ControlError as exc:
            raise _HTTPError(_control_status(exc), str(exc)) from exc
        session_id = secrets.token_urlsafe(18)
        self._shells[session_id] = shell
        self._shell_touched[session_id] = time.monotonic()
        return 200, "application/json", _dumps({"session": session_id})

    async def _session_route(self, method: str, route: str, body: bytes) -> tuple[int, str, bytes]:
        parts = route.split("/")
        if len(parts) < 5 or not parts[3]:
            raise _HTTPError(404, "invalid session path")
        session = self._shells.get(parts[3])
        if session is None:
            raise _HTTPError(404, "no such session")
        operation = parts[4]
        if method == "POST" and operation == "run":
            params = _json_body(body)
            command = params.get("command")
            if not isinstance(command, str):
                raise _HTTPError(400, "command must be a string")
            chunks: list[str] = []
            try:
                code = await session.run(command, chunks.append)
            except ControlError as exc:
                raise _HTTPError(502, str(exc)) from exc
            self._shell_touched[parts[3]] = time.monotonic()
            return 200, "application/json", _dumps({"exit_code": code, "stdout": "".join(chunks)})
        if method == "POST" and operation == "interrupt":
            await session.interrupt()
            self._shell_touched[parts[3]] = time.monotonic()
            return 200, "application/json", _dumps({"interrupted": True})
        if method == "DELETE" and operation == "close":
            await session.close()
            self._shells.pop(parts[3], None)
            self._shell_touched.pop(parts[3], None)
            return 200, "application/json", _dumps({"closed": True})
        raise _HTTPError(405, f"{method} not allowed on session")

    async def _forwards_route(self, method: str, route: str, body: bytes) -> tuple[int, str, bytes]:
        if self.forwards is None:
            raise _HTTPError(403, "runtime forwards are disabled; set control.forwards in the client config")
        if route == "/v1/forwards" and method == "GET":
            return 200, "application/json", _dumps({"forwards": self.forwards.list_forwards()})
        if route == "/v1/forwards" and method == "POST":
            params = _json_body(body)
            listen, target = params.get("listen"), params.get("target")
            name = params.get("name", "")
            if not isinstance(listen, str) or not isinstance(target, str) or not isinstance(name, str):
                raise _HTTPError(400, "listen and target must be endpoint strings")
            try:
                created = await self.forwards.add_forward(listen, target, name)
            except PermissionError as exc:
                raise _HTTPError(403, str(exc)) from exc
            except ValueError as exc:
                raise _HTTPError(400, str(exc)) from exc
            except OSError as exc:
                raise _HTTPError(409, f"cannot listen on {listen}: {exc}") from exc
            return 200, "application/json", _dumps(created)
        parts = route.split("/")
        if len(parts) == 4 and parts[3] and method == "DELETE":
            if not await self.forwards.remove_forward(parts[3]):
                raise _HTTPError(404, "no such runtime forward")
            return 200, "application/json", _dumps({"removed": parts[3]})
        raise _HTTPError(405, f"{method} not allowed on {route}")

    def _authorize(self, headers: dict[str, str]) -> None:
        if not self.token:
            return
        header = headers.get("authorization", "")
        prefix = "bearer "
        supplied = header[len(prefix):] if header.lower().startswith(prefix) else ""
        if not supplied or not secrets.compare_digest(supplied, self.token):
            raise _HTTPError(401, "missing or invalid bearer token")

    async def _screenshot(self, params: dict[str, Any]) -> tuple[int, str, bytes]:
        try:
            result, body = await self.control.request("screenshot", params)
        except ControlError as exc:
            raise _HTTPError(_control_status(exc), str(exc)) from exc
        ctype = "image/jpeg" if result.get("format") == "jpeg" else "image/png"
        return 200, ctype, body

    async def _forward(self, op: str, params: dict[str, Any]) -> tuple[int, str, bytes]:
        try:
            result, _ = await self.control.request(op, params)
        except ControlError as exc:
            raise _HTTPError(_control_status(exc), str(exc)) from exc
        return 200, "application/json", _dumps(result)

    async def _file(self, method: str, query: dict, body: bytes) -> tuple[int, str, bytes]:
        path = _one(query, "path")
        if not path:
            raise _HTTPError(400, "path query parameter is required")
        try:
            if method == "GET":
                _, data = await self.control.read_file(path)
                return 200, "application/octet-stream", data
            if method == "PUT":
                create = _one(query, "create_parents", "").lower() in ("1", "true", "yes")
                result = await self.control.write_file(path, body, create_parents=create)
                return 200, "application/json", _dumps(result)
        except ControlError as exc:
            raise _HTTPError(_control_status(exc), str(exc)) from exc
        raise _HTTPError(405, f"{method} not allowed on /v1/file")


def _control_status(exc: ControlError) -> int:
    """413 when the request itself cannot be framed; 502 for agent failures."""
    return 413 if isinstance(exc, ControlRequestTooLarge) else 502


class _HTTPError(Exception):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


def contextlib_suppress():
    import contextlib
    return contextlib.suppress(Exception)


def _dumps(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def _json_error(message: str) -> bytes:
    return _dumps({"error": message})


def _one(query: dict, key: str, default: str = "") -> str:
    values = query.get(key)
    return values[0] if values else default


def _json_body(body: bytes) -> dict[str, Any]:
    if not body:
        return {}
    try:
        value = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise _HTTPError(400, f"invalid JSON body: {exc}") from exc
    if not isinstance(value, dict):
        raise _HTTPError(400, "request body must be a JSON object")
    return value


async def _read_request(reader: asyncio.StreamReader):
    try:
        head = await reader.readuntil(b"\r\n\r\n")
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
        return None
    if len(head) > MAX_HEADERS:
        raise _HTTPError(413, "request headers too large")
    lines = head.decode("latin-1").split("\r\n")
    method, path, _ = (lines[0].split(" ", 2) + ["", ""])[:3]
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()

    body = b""
    length = int(headers.get("content-length", "0") or "0")
    if length > MAX_REQUEST_BODY:
        raise _HTTPError(413, "request body too large")
    if length:
        try:
            body = await reader.readexactly(length)
        except asyncio.IncompleteReadError:
            raise _HTTPError(400, "request body shorter than Content-Length")
    return method.upper(), path, headers, body


async def _write_response(writer: asyncio.StreamWriter, status: int, ctype: str, body: bytes) -> None:
    reason = _STATUS.get(status, "OK")
    head = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: {ctype}\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("latin-1")
    writer.write(head + body)
    await writer.drain()
