"""后端服务：每个后端按路径分别监听独立端口。

同一后端的不同路径走不同端口，因此某条路径可以单独停掉/阻断，
而其他路径继续提供服务——用于区分“一条路径坏了”和“整个后端不可用”。
后端运行在自己的线程与 asyncio 事件循环里。
"""

from __future__ import annotations

import asyncio
import threading

from .clock import Clock
from .httpcore import Request, read_request, write_response


class BackendRuntime:
    def __init__(self, backend_id: str, paths: list[str], clock: Clock) -> None:
        self.backend_id = backend_id
        self.paths = list(paths)
        self.clock = clock
        # 每个路径一个监听端口；启动前为 0
        self.ports: dict[str, int] = {p: 0 for p in paths}
        self._servers: dict[str, asyncio.AbstractServer] = {}
        self._stop_event: threading.Event | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()

    # ---- 进程内回调（运行在后端自己的事件循环线程） ----
    def _make_handler(self, path: str):
        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                req: Request = await read_request(reader)
                body = (
                    f"backend={self.backend_id} path={path} t={self.clock.now():.3f}".encode()
                )
                write_response(
                    writer,
                    200,
                    "OK",
                    body,
                    {"X-Backend": self.backend_id, "X-Backend-Path": path},
                )
                await writer.drain()
            except Exception:  # 异常连接直接关闭，入口侧表现为连接失败
                pass
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except (OSError, ConnectionError):
                    pass

        return handle

    async def _serve(self) -> None:
        loop = asyncio.get_running_loop()
        for path in self.paths:
            server = await asyncio.start_server(self._make_handler(path), "127.0.0.1", 0)
            self._servers[path] = server
            sock = server.sockets[0]
            self.ports[path] = sock.getsockname()[1]
        self._loop = loop
        self._ready.set()
        stop_event = asyncio.Event()

        def watcher() -> None:
            self._stop_event.wait()
            loop.call_soon_threadsafe(stop_event.set)

        threading.Thread(target=watcher, daemon=True).start()
        await stop_event.wait()

    def _run(self) -> None:
        self._stop_event = threading.Event()
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(self._serve())
        finally:
            loop.close()

    # ---- 线程控制 ----
    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name=f"backend-{self.backend_id}", daemon=True
        )
        self._thread.start()
        self._ready.wait(timeout=5)

    async def _close_servers(self) -> None:
        for server in self._servers.values():
            server.close()
        for server in self._servers.values():
            await server.wait_closed()
        self._servers.clear()

    def stop(self) -> None:
        """停掉整个后端：所有路径端口同时关闭，模拟整后端宕机。"""
        if self._loop is None or self._stop_event is None:
            return
        fut = asyncio.run_coroutine_threadsafe(self._close_servers(), self._loop)
        fut.result(timeout=5)

    def join(self) -> None:
        """实验结束：通知服务循环退出并回收线程。"""
        if self._stop_event is not None:
            self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5)

    async def _reopen(self) -> None:
        for path in self.paths:
            server = await asyncio.start_server(self._make_handler(path), "127.0.0.1", 0)
            self._servers[path] = server
            self.ports[path] = server.sockets[0].getsockname()[1]

    def restart(self) -> None:
        """整后端恢复：重新监听（使用新端口，模拟重建实例）。"""
        if self._loop is None:
            raise RuntimeError("后端事件循环不存在")
        fut = asyncio.run_coroutine_threadsafe(self._reopen(), self._loop)
        fut.result(timeout=5)
