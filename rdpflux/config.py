from __future__ import annotations

import ipaddress
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .control.files import FileRule

DEFAULT_MAX_FILE_UPLOAD = 128 * 1024 * 1024
MIN_CONTROL_TOKEN_LENGTH = 16


class ConfigError(ValueError):
    pass


@dataclass(slots=True, frozen=True)
class Endpoint:
    host: str
    port: int

    def __str__(self) -> str:
        host = f"[{self.host}]" if ":" in self.host else self.host
        return f"{host}:{self.port}"


def parse_endpoint(value: str, *, default_host: str | None = None, allow_zero_port: bool = False) -> Endpoint:
    if not isinstance(value, str):
        raise ConfigError("endpoint must be a string")
    value = value.strip()
    if value.startswith("["):
        end = value.find("]")
        if end < 0 or end + 1 >= len(value) or value[end + 1] != ":":
            raise ConfigError(f"invalid endpoint: {value}")
        host, raw_port = value[1:end], value[end + 2:]
    elif ":" in value:
        host, raw_port = value.rsplit(":", 1)
    elif default_host is not None:
        host, raw_port = default_host, value
    else:
        raise ConfigError(f"endpoint requires host and port: {value}")
    host = host.strip()
    raw_port = raw_port.strip()
    if not host:
        if default_host is None:
            raise ConfigError(f"endpoint has an empty host: {value}")
        host = default_host
    if any(ord(character) < 32 or ord(character) == 127 for character in host):
        raise ConfigError("endpoint host contains control characters")
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ConfigError(f"invalid port in endpoint: {value}") from exc
    if not (0 if allow_zero_port else 1) <= port <= 65535:
        raise ConfigError(f"port is outside 1..65535: {port}")
    return Endpoint(host, port)


@dataclass(slots=True, frozen=True)
class ForwardRule:
    listen: Endpoint
    target: Endpoint | None
    name: str = ""
    kind: str = "tcp"


@dataclass(slots=True, frozen=True)
class FileRootConfig:
    name: str
    path: str
    allowlist: list[FileRule] = field(default_factory=list)
    denylist: list[str] = field(default_factory=list)


@dataclass(slots=True)
class ClientConfig:
    local_forwards: list[ForwardRule] = field(default_factory=list)
    # Convenience namespace for file synchronization tools such as Mutagen.
    # These are TCP forwards, just like local_forwards, but are kept separate
    # so that a configuration documents which listeners are sync-related.
    sync_forwards: list[ForwardRule] = field(default_factory=list)
    # Direct TCP proxies from this client machine to another private-network
    # endpoint. These do not cross the RDP mux.
    proxy_forwards: list[ForwardRule] = field(default_factory=list)
    socks: list[Endpoint] = field(default_factory=list)
    reverse_forwards: list[ForwardRule] = field(default_factory=list)
    # When set, expose the remote desktop-control service as a loopback REST API.
    # The token guards it, since any local process can reach a loopback listener.
    control_listen: Endpoint | None = None
    control_token: str = ""
    allow_no_token: bool = False
    enable_exec: bool = False
    enable_file_transfer: bool = False
    control_system_ops: bool = False
    control_clipboard: bool = False
    control_max_sessions: int = 8
    # Runtime forward management through the control API (/v1/forwards): off by
    # default. Runtime listeners bind to loopback only, unless their host is
    # listed in control_forward_hosts (e.g. a trusted LAN address of this machine).
    control_forwards: bool = False
    control_forward_hosts: list[str] = field(default_factory=list)
    control_max_forwards: int = 32
    control_session_idle_timeout: float = 1800.0
    max_streams: int = 128
    stream_window: int = 1024 * 1024
    connect_timeout: float = 15.0
    idle_timeout: float = 0.0


@dataclass(slots=True, frozen=True)
class AllowedTarget:
    network: ipaddress.IPv4Network | ipaddress.IPv6Network
    first_port: int = 1
    last_port: int = 65535

    def permits(self, address: str, port: int) -> bool:
        try:
            ip = ipaddress.ip_address(address)
        except ValueError:
            return False
        return ip in self.network and self.first_port <= port <= self.last_port


@dataclass(slots=True)
class AgentConfig:
    allow_targets: list[AllowedTarget] = field(default_factory=lambda: [
        AllowedTarget(ipaddress.ip_network("127.0.0.0/8")),
        AllowedTarget(ipaddress.ip_network("::1/128")),
    ])
    enable_reverse: bool = False
    allow_nonloopback_reverse: bool = False
    # Desktop control is opt-in like reverse forwarding. Shell execution and file
    # transfer are separate flags because they turn desktop control into arbitrary
    # remote code execution, so they should not ride along with screenshots.
    enable_control: bool = False
    enable_exec: bool = False
    enable_file_transfer: bool = False
    enable_system_ops: bool = False
    enable_clipboard: bool = False
    allow_process_terminate: bool = False
    system_service_allowlist: list[str] = field(default_factory=list)
    system_task_allowlist: list[str] = field(default_factory=list)
    file_root: str = ""
    max_file_upload: int = DEFAULT_MAX_FILE_UPLOAD
    file_allowlist: list[FileRule] = field(default_factory=list)
    file_denylist: list[str] = field(default_factory=list)
    file_roots: list[FileRootConfig] = field(default_factory=list)
    max_streams: int = 128
    stream_window: int = 1024 * 1024
    connect_timeout: float = 15.0


def _load_json(path: str | Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        value = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"cannot load {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ConfigError("configuration root must be an object")
    return value


def _rule(value: Any, label: str) -> ForwardRule:
    if not isinstance(value, dict) or not isinstance(value.get("listen"), str) or not isinstance(value.get("target"), str):
        raise ConfigError(f"{label} entries require string listen and target fields")
    name = value.get("name", "")
    if not isinstance(name, str):
        raise ConfigError(f"{label} entry names must be strings")
    target = value["target"]
    if target == "control":
        if label != "local_forwards":
            raise ConfigError(f"{label} target 'control' is only valid for local_forwards")
        return ForwardRule(parse_endpoint(value["listen"]), None, name, "control")
    if not isinstance(target, str):
        raise ConfigError(f"{label} entries require string listen and target fields")
    return ForwardRule(parse_endpoint(value["listen"]), parse_endpoint(target), name)


def _array(raw: dict[str, Any], name: str) -> list[Any]:
    value = raw.get(name, [])
    if not isinstance(value, list):
        raise ConfigError(f"{name} must be an array")
    return value


def _integer(value: Any, name: str, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{name} must be an integer")
    if not minimum <= value <= maximum:
        raise ConfigError(f"{name} must be between {minimum} and {maximum}")
    return value


def _number(value: Any, name: str, *, minimum: float, maximum: float | None = None,
            allow_zero: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number")
    result = float(value)
    if not math.isfinite(result):
        raise ConfigError(f"{name} must be finite")
    if result < minimum or (result == 0 and not allow_zero):
        qualifier = "non-negative" if allow_zero and minimum == 0 else f"greater than {minimum}"
        raise ConfigError(f"{name} must be {qualifier}")
    if maximum is not None and result > maximum:
        raise ConfigError(f"{name} must not exceed {maximum}")
    return result


def _boolean(raw: dict[str, Any], name: str, default: bool) -> bool:
    value = raw.get(name, default)
    if not isinstance(value, bool):
        raise ConfigError(f"{name} must be a boolean")
    return value


def load_client_config(path: str | Path | None) -> ClientConfig:
    raw = _load_json(path)
    cfg = ClientConfig()
    cfg.local_forwards = [_rule(v, "local_forwards") for v in _array(raw, "local_forwards")]
    cfg.sync_forwards = [_rule(v, "sync_forwards") for v in _array(raw, "sync_forwards")]
    cfg.proxy_forwards = [_rule(v, "proxy_forwards") for v in _array(raw, "proxy_forwards")]
    cfg.reverse_forwards = [_rule(v, "reverse_forwards") for v in _array(raw, "reverse_forwards")]
    cfg.socks = []
    for value in _array(raw, "socks"):
        if isinstance(value, str):
            listen = value
        elif isinstance(value, dict) and isinstance(value.get("listen"), str):
            listen = value["listen"]
        else:
            raise ConfigError("socks entries must be endpoint strings or objects with a string listen field")
        cfg.socks.append(parse_endpoint(listen))
    control = raw.get("control")
    if isinstance(control, dict):
        listen = control.get("listen")
        if isinstance(listen, str) and listen:
            cfg.control_listen = parse_endpoint(listen, default_host="127.0.0.1")
        token = control.get("token", "")
        if not isinstance(token, str):
            raise ConfigError("control.token must be a string")
        cfg.control_token = token
        cfg.allow_no_token = _boolean(control, "allow_no_token", cfg.allow_no_token)
        cfg.enable_exec = _boolean(control, "exec", cfg.enable_exec)
        cfg.enable_file_transfer = _boolean(control, "file_transfer", cfg.enable_file_transfer)
        cfg.control_system_ops = _boolean(control, "system_ops", cfg.control_system_ops)
        cfg.control_clipboard = _boolean(control, "clipboard", cfg.control_clipboard)
        cfg.control_forwards = _boolean(control, "forwards", cfg.control_forwards)
        hosts = control.get("forward_hosts", [])
        if not isinstance(hosts, list) or not all(isinstance(h, str) and h for h in hosts):
            raise ConfigError("control.forward_hosts must be a list of host strings")
        cfg.control_forward_hosts = list(hosts)
        cfg.control_max_forwards = _integer(control.get("max_forwards", cfg.control_max_forwards),
                                            "control.max_forwards", minimum=1, maximum=1024)
        cfg.control_max_sessions = _integer(control.get("max_sessions", cfg.control_max_sessions),
                                            "control.max_sessions", minimum=1, maximum=256)
        cfg.control_session_idle_timeout = _number(
            control.get("session_idle_timeout", cfg.control_session_idle_timeout),
            "control.session_idle_timeout", minimum=0, allow_zero=True)
        if cfg.control_listen is not None and not cfg.allow_no_token:
            if len(cfg.control_token) < MIN_CONTROL_TOKEN_LENGTH:
                raise ConfigError(
                    "control.token must be set (at least "
                    f"{MIN_CONTROL_TOKEN_LENGTH} characters) when control.listen "
                    "is configured; the loopback control API is otherwise "
                    "reachable by any local process. Set control.allow_no_token "
                    "to true to explicitly opt out for local development."
                )
    elif control is not None:
        raise ConfigError("control must be an object")
    limits = raw.get("limits", {})
    if not isinstance(limits, dict):
        raise ConfigError("limits must be an object")
    cfg.max_streams = _integer(limits.get("max_streams", cfg.max_streams), "limits.max_streams",
                               minimum=1, maximum=4096)
    cfg.stream_window = _integer(limits.get("stream_window", cfg.stream_window), "limits.stream_window",
                                 minimum=64 * 1024, maximum=16 * 1024 * 1024)
    cfg.connect_timeout = _number(limits.get("connect_timeout", cfg.connect_timeout),
                                  "limits.connect_timeout", minimum=0, maximum=300)
    cfg.idle_timeout = _number(limits.get("idle_timeout", cfg.idle_timeout),
                               "limits.idle_timeout", minimum=0, allow_zero=True)
    return cfg


def parse_allowed_target(value: str) -> AllowedTarget:
    network_part, separator, port_part = value.rpartition(":")
    try:
        candidate = ipaddress.ip_network(network_part.strip("[]"), strict=False) if separator else None
    except ValueError:
        candidate = None
    if candidate is None:
        network_part, port_part = value, "1-65535"
        try:
            network = ipaddress.ip_network(network_part.strip("[]"), strict=False)
        except ValueError as exc:
            raise ConfigError(f"invalid network in allow-target: {value}") from exc
    else:
        network = candidate
    try:
        if port_part == "*":
            first, last = 1, 65535
        elif "-" in port_part:
            a, b = port_part.split("-", 1)
            first, last = int(a), int(b)
        else:
            first = last = int(port_part)
    except ValueError as exc:
        raise ConfigError(f"invalid port range in allow-target: {value}") from exc
    if not 1 <= first <= last <= 65535:
        raise ConfigError(f"invalid port range in allow-target: {value}")
    return AllowedTarget(network, first, last)


def load_agent_config(path: str | Path | None) -> AgentConfig:
    raw = _load_json(path)
    cfg = AgentConfig()
    if "allow_targets" in raw:
        if not isinstance(raw["allow_targets"], list):
            raise ConfigError("allow_targets must be an array")
        cfg.allow_targets = [parse_allowed_target(str(v)) for v in raw["allow_targets"]]
    cfg.enable_reverse = _boolean(raw, "enable_reverse", cfg.enable_reverse)
    cfg.allow_nonloopback_reverse = _boolean(raw, "allow_nonloopback_reverse", cfg.allow_nonloopback_reverse)
    cfg.enable_control = _boolean(raw, "enable_control", cfg.enable_control)
    cfg.enable_exec = _boolean(raw, "enable_exec", cfg.enable_exec)
    cfg.enable_file_transfer = _boolean(raw, "enable_file_transfer", cfg.enable_file_transfer)
    cfg.enable_system_ops = _boolean(raw, "enable_system_ops", cfg.enable_system_ops)
    cfg.enable_clipboard = _boolean(raw, "enable_clipboard", cfg.enable_clipboard)
    cfg.allow_process_terminate = _boolean(raw, "allow_process_terminate", cfg.allow_process_terminate)
    for key, target in (("system_service_allowlist", cfg.system_service_allowlist),
                        ("system_task_allowlist", cfg.system_task_allowlist)):
        if key in raw:
            values = raw[key]
            if (not isinstance(values, list)
                    or not all(isinstance(value, str) and value.strip() for value in values)):
                raise ConfigError(f"{key} must be an array of non-empty strings")
            target.extend(value.strip() for value in values)
    file_root = raw.get("file_root", cfg.file_root)
    if not isinstance(file_root, str):
        raise ConfigError("file_root must be a string")
    cfg.file_root = file_root
    cfg.max_file_upload = _integer(raw.get("max_file_upload", cfg.max_file_upload),
                                    "max_file_upload", minimum=1, maximum=4 * 1024 * 1024 * 1024)
    allowlist = raw.get("file_allowlist", [])
    if not isinstance(allowlist, list):
        raise ConfigError("file_allowlist must be an array")
    for item in allowlist:
        if not isinstance(item, dict) or not isinstance(item.get("pattern"), str):
            raise ConfigError("file_allowlist entries require a pattern")
        mode = item.get("mode")
        if mode not in ("read", "write", "read_write"):
            raise ConfigError("file_allowlist mode must be read, write, or read_write")
        if not item["pattern"].strip():
            raise ConfigError("file_allowlist patterns must be non-empty")
        cfg.file_allowlist.append(FileRule(item["pattern"].strip(), mode))
    denylist = raw.get("file_denylist", [])
    if (not isinstance(denylist, list)
            or not all(isinstance(value, str) and value.strip() for value in denylist)):
        raise ConfigError("file_denylist must be an array of non-empty strings")
    cfg.file_denylist.extend(value.strip() for value in denylist)
    roots = raw.get("file_roots", [])
    if not isinstance(roots, list):
        raise ConfigError("file_roots must be an array")
    for item in roots:
        if not isinstance(item, dict) or not isinstance(item.get("name"), str):
            raise ConfigError("file_roots entries require a name")
        name = item["name"].strip()
        path = item.get("path")
        if not name or not isinstance(path, str) or not path.strip():
            raise ConfigError("file_roots entries require non-empty name and path")
        if any(char in name for char in ":/\\"):
            raise ConfigError("file root names must not contain ':', '/', or '\\'")
        root_allow = item.get("allowlist", [])
        if not isinstance(root_allow, list):
            raise ConfigError("file root allowlist must be an array")
        parsed_allow: list[FileRule] = []
        for rule in root_allow:
            if not isinstance(rule, dict) or not isinstance(rule.get("pattern"), str):
                raise ConfigError("file root allowlist entries require a pattern")
            mode = rule.get("mode")
            if mode not in ("read", "write", "read_write"):
                raise ConfigError("file root allowlist mode must be read, write, or read_write")
            if not rule["pattern"].strip():
                raise ConfigError("file root allowlist patterns must be non-empty")
            parsed_allow.append(FileRule(rule["pattern"].strip(), mode))
        root_deny = item.get("denylist", [])
        if (not isinstance(root_deny, list)
                or not all(isinstance(value, str) and value.strip() for value in root_deny)):
            raise ConfigError("file root denylist must be an array of non-empty strings")
        cfg.file_roots.append(FileRootConfig(name, path.strip(), parsed_allow,
                                              [value.strip() for value in root_deny]))
    cfg.max_streams = _integer(raw.get("max_streams", cfg.max_streams), "max_streams",
                               minimum=1, maximum=4096)
    cfg.stream_window = _integer(raw.get("stream_window", cfg.stream_window), "stream_window",
                                 minimum=64 * 1024, maximum=16 * 1024 * 1024)
    cfg.connect_timeout = _number(raw.get("connect_timeout", cfg.connect_timeout),
                                  "connect_timeout", minimum=0, maximum=300)
    return cfg
