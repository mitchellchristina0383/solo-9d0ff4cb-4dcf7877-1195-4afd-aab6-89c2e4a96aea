"""全局共享的重试名额（token budget）。

规则（需求口径）：
- 所有查询共用同一份名额；
- 初始名额为 0；
- 每累计 4 次「首发」返回 200，补 1 个名额；
- 名额最多存 2 个，存满后补发机会挂起，等有空位再入账；
- 只有发起重试时才扣除名额；扣完后即便重试超时，也算已用；
- 首发请求永远不检查/不占用名额，因此重试在途不会阻塞任何首发。

本模块只做线程安全的计数，不涉及 HTTP，方便单测。
"""

from __future__ import annotations

import threading


class RetryBudget:
    REFILL_EVERY = 4  # 每 4 次首发 200
    MAX_TOKENS = 2     # 最多存 2 个

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.reset()

    def reset(self) -> None:
        with self._lock:
            # 累计首发 200 次数
            self._first_200_total = 0
            # 累计已发放名额 / 累计已消耗名额；当前名额 = 发放 - 消耗
            self._refilled_total = 0
            self._consumed_total = 0

    def record_first_200(self) -> None:
        """首发收到 200 时调用，按累计计数补发名额（上限 MAX_TOKENS）。"""
        with self._lock:
            self._first_200_total += 1
            earned = self._first_200_total // self.REFILL_EVERY
            # 存满时 refilled 暂时落后于 earned，进度保留；
            # 一旦名额被消耗出空位，后续再有首发 200 即会补入账。
            while (
                self._refilled_total < earned
                and (self._refilled_total - self._consumed_total) < self.MAX_TOKENS
            ):
                self._refilled_total += 1

    def try_consume(self) -> bool:
        """发起重试前调用：有名额则原子扣 1 个并返回 True，否则 False。"""
        with self._lock:
            if self._refilled_total - self._consumed_total > 0:
                self._consumed_total += 1
                return True
            return False

    def state(self) -> dict:
        with self._lock:
            tokens = self._refilled_total - self._consumed_total
            return {
                "tokens": tokens,
                "max_tokens": self.MAX_TOKENS,
                "refill_every": self.REFILL_EVERY,
                "first_200_total": self._first_200_total,
                "refilled_total": self._refilled_total,
                "consumed_total": self._consumed_total,
                # 距离下一个补发名额还缺几次首发 200
                "progress": self._first_200_total % self.REFILL_EVERY,
            }
