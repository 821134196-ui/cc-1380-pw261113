"""极简 HTTP/1.1 实现：服务端读写辅助 + 带网络策略钩子的客户端。

仅支持本实验需要的 GET 与短连接（Connection: close），避免引入第三方依赖。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field


class HTTPError(Exception):
    """HTTP 层基础异常。"""


class ConnectionRefused(HTTPError):
    """对端拒绝连接（后端停掉/未监听）。"""


class Blackhole(HTTPError):
    """连接被策略丢弃：不建连、不响应，模拟路由黑洞/丢包。"""


class RemoteTimeout(HTTPError):
    """连接或读取超时。"""


@dataclass
class Request:
    method: str
    path: str
    headers: dict[str, str] = field(default_factory=dict)


async def read_request(reader: asyncio.StreamReader) -> Request:
    """从连接读取一个请求行 + 头部（本实验无请求体）。"""
    line = await reader.readline()
    if not line:
        raise HTTPError("空连接")
    try:
        method, path, _version = line.decode().strip().split(" ", 2)
    except ValueError as exc:
        raise HTTPError(f"非法请求行: {line!r}") from exc
    headers: dict[str, str] = {}
    while True:
        hline = await reader.readline()
        if hline in (b"\r\n", b"\n", b""):
            break
        name, _, value = hline.decode().partition(":")
        headers[name.strip().lower()] = value.strip()
    return Request(method=method, path=path, headers=headers)


def write_response(
    writer: asyncio.StreamWriter,
    status: int,
    reason: str,
    body: bytes,
    extra_headers: dict[str, str] | None = None,
) -> None:
    head = [f"HTTP/1.1 {status} {reason}"]
    head.append("Content-Type: text/plain; charset=utf-8")
    head.append(f"Content-Length: {len(body)}")
    head.append("Connection: close")
    for k, v in (extra_headers or {}).items():
        head.append(f"{k}: {v}")
    writer.write(("\r\n".join(head) + "\r\n\r\n").encode() + body)


async def http_get(
    host: str,
    port: int,
    path: str,
    timeout: float,
    policy=None,
    policy_key: tuple[str, str, str] | None = None,
) -> tuple[int, bytes, dict[str, str]]:
    """发起一次 GET。

    policy 可选，形如 NetworkPolicy；policy_key 为 (入口id, 后端id, 路径)。
    - 策略判定为阻断 -> Blackhole（不发任何包）
    - 拒绝连接 -> ConnectionRefused
    - 超时 -> RemoteTimeout
    成功时返回 (状态码, 响应体, 响应头)。
    """
    if policy is not None:
        decision = policy.evaluate(*policy_key)
        if decision == "blackhole":
            raise Blackhole(f"策略阻断 {policy_key}")
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
    except asyncio.TimeoutError as exc:
        raise RemoteTimeout(f"连接超时 {host}:{port}") from exc
    except OSError as exc:
        raise ConnectionRefused(f"连接被拒 {host}:{port}: {exc}") from exc
    try:
        writer.write(f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n".encode())
        await writer.drain()
        status_line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not status_line:
            raise HTTPError("对端无响应行")
        parts = status_line.decode().split(" ", 2)
        status = int(parts[1])
        headers: dict[str, str] = {}
        while True:
            hline = await asyncio.wait_for(reader.readline(), timeout=timeout)
            if hline in (b"\r\n", b"\n", b""):
                break
            name, _, value = hline.decode().partition(":")
            headers[name.strip().lower()] = value.strip()
        body = await asyncio.wait_for(reader.read(), timeout=timeout)
        return status, body, headers
    except asyncio.TimeoutError as exc:
        raise RemoteTimeout(f"读取超时 {host}:{port}{path}") from exc
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (OSError, ConnectionError):
            pass
