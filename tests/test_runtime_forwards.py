import asyncio
import json

import pytest

from rdpflux.config import AgentConfig, ClientConfig, ConfigError, Endpoint, load_client_config
from rdpflux.control.ctl import build_parser
from rdpflux.control.openapi import build_spec
from rdpflux.forwarding import AgentForwarder, ClientForwarder
from rdpflux.mux import MuxPeer
from rdpflux.transport import MemoryTransport

from tests.test_control_http import raw_request
from tests.test_mux_forwarding import start_echo_server

TOKEN = "change-me-change-me-change-me"


async def pair(**config):
    left, right = MemoryTransport.pair()
    client = ClientForwarder(MuxPeer(left, role="client"), ClientConfig(
        control_listen=Endpoint("127.0.0.1", 0), control_token=TOKEN, **config))
    agent = AgentForwarder(MuxPeer(right, role="agent"), AgentConfig())
    await asyncio.gather(agent.start(), client.start())
    port = client.control_http._server.sockets[0].getsockname()[1]
    return client, agent, port


async def echo_through(port, payload):
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(payload)
    await writer.drain()
    data = await reader.readexactly(len(payload))
    writer.close()
    await writer.wait_closed()
    return data


@pytest.mark.asyncio
async def test_add_use_list_and_remove_a_runtime_forward():
    echo = await start_echo_server()
    echo_port = echo.sockets[0].getsockname()[1]
    client, agent, port = await pair(control_forwards=True)
    try:
        body = json.dumps({"listen": "127.0.0.1:0", "target": f"127.0.0.1:{echo_port}", "name": "web"}).encode()
        status, _, payload = await raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
        assert status == 200, payload
        created = json.loads(payload)
        assert created["runtime"] and created["name"] == "web"
        bound_port = int(created["bound"][0].rsplit(":", 1)[1])
        assert await echo_through(bound_port, b"through a runtime forward") == b"through a runtime forward"

        status, _, payload = await raw_request(port, "GET", "/v1/forwards", token=TOKEN)
        assert [f["id"] for f in json.loads(payload)["forwards"] if f["runtime"]] == [created["id"]]

        status, _, payload = await raw_request(port, "DELETE", f"/v1/forwards/{created['id']}", token=TOKEN)
        assert status == 200
        # Windows can retry a refused loopback connection for more than two seconds.
        with pytest.raises(ConnectionRefusedError):
            await asyncio.wait_for(asyncio.open_connection("127.0.0.1", bound_port), 10)
        status, _, _ = await raw_request(port, "DELETE", f"/v1/forwards/{created['id']}", token=TOKEN)
        assert status == 404
    finally:
        await client.close()
        await agent.close()
        echo.close()
        await echo.wait_closed()


@pytest.mark.asyncio
async def test_runtime_forwards_are_disabled_by_default():
    client, agent, port = await pair()
    try:
        status, _, payload = await raw_request(port, "GET", "/v1/forwards", token=TOKEN)
        assert status == 403 and b"control.forwards" in payload
        assert "/v1/forwards" not in client.control_http._spec["paths"]
    finally:
        await client.close()
        await agent.close()


@pytest.mark.asyncio
async def test_runtime_forwards_need_the_token():
    client, agent, port = await pair(control_forwards=True)
    try:
        status, _, _ = await raw_request(port, "GET", "/v1/forwards")
        assert status == 401
    finally:
        await client.close()
        await agent.close()


@pytest.mark.asyncio
async def test_non_loopback_listen_needs_forward_hosts():
    client, agent, port = await pair(control_forwards=True)
    try:
        body = json.dumps({"listen": "0.0.0.0:0", "target": "127.0.0.1:1"}).encode()
        status, _, payload = await raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
        assert status == 403 and b"forward_hosts" in payload
        body = json.dumps({"listen": "nonsense", "target": "127.0.0.1:1"}).encode()
        status, _, _ = await raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
        assert status == 400
    finally:
        await client.close()
        await agent.close()
    assert client._listen_allowed(Endpoint("::1", 1))
    allowed = ClientForwarder.__new__(ClientForwarder)
    allowed.config = ClientConfig(control_forward_hosts=["192.0.2.10"])
    assert allowed._listen_allowed(Endpoint("192.0.2.10", 1))
    assert not allowed._listen_allowed(Endpoint("192.0.2.11", 1))


@pytest.mark.asyncio
async def test_runtime_forward_limit_and_busy_port():
    client, agent, port = await pair(control_forwards=True, control_max_forwards=1)
    try:
        body = json.dumps({"listen": "127.0.0.1:0", "target": "127.0.0.1:1"}).encode()
        status, _, payload = await raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
        assert status == 200
        busy = json.loads(payload)["bound"][0]
        await client.remove_forward(json.loads(payload)["id"])
        blocker = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        busy = f"127.0.0.1:{blocker.sockets[0].getsockname()[1]}"
        body = json.dumps({"listen": busy, "target": "127.0.0.1:1"}).encode()
        status, _, _ = await raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
        assert status == 409
        blocker.close()
        await client.add_forward("127.0.0.1:0", "127.0.0.1:1")
        with pytest.raises(PermissionError):
            await client.add_forward("127.0.0.1:0", "127.0.0.1:1")
    finally:
        await client.close()
        await agent.close()
    assert client.runtime == {}


@pytest.mark.asyncio
async def test_concurrent_runtime_forward_requests_share_the_limit():
    client, agent, port = await pair(control_forwards=True, control_max_forwards=1)
    try:
        body = json.dumps({"listen": "127.0.0.1:0", "target": "127.0.0.1:1"}).encode()
        responses = await asyncio.gather(*(
            raw_request(port, "POST", "/v1/forwards", body=body, token=TOKEN)
            for _ in range(4)
        ))
        assert sorted(status for status, _, _ in responses) == [200, 403, 403, 403]
        assert len(client.runtime) == 1
    finally:
        await client.close()
        await agent.close()


def test_config_parses_runtime_forward_options(tmp_path):
    path = tmp_path / "client.json"
    path.write_text(json.dumps({"control": {"listen": "127.0.0.1:18080", "token": TOKEN, "forwards": True,
                                            "forward_hosts": ["192.0.2.10"], "max_forwards": 4}}))
    cfg = load_client_config(path)
    assert cfg.control_forwards and cfg.control_forward_hosts == ["192.0.2.10"] and cfg.control_max_forwards == 4
    path.write_text(json.dumps({"control": {"listen": "127.0.0.1:18080", "token": TOKEN, "forward_hosts": "x"}}))
    with pytest.raises(ConfigError):
        load_client_config(path)


def test_openapi_and_ctl_parser():
    assert "/v1/forwards" in build_spec(exec_enabled=False, files_enabled=False, forwards_enabled=True)["paths"]
    args = build_parser().parse_args(["forward", "add", "127.0.0.1:0=127.0.0.1:80", "--name", "web"])
    assert args.forward_action == "add" and args.rule == "127.0.0.1:0=127.0.0.1:80"
    assert build_parser().parse_args(["forward", "list"]).retries == 3
