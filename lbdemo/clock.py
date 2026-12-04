"""统一时钟：所有组件以实验启动时刻为零点，保证跨线程时间戳可比。"""

from __future__ import annotations

import time


class Clock:
    def __init__(self) -> None:
        self.t0 = time.monotonic()

    def now(self) -> float:
        return time.monotonic() - self.t0
