"""RetryBudget 单元测试（纯标准库）：python3 tests/test_budget.py"""
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "gateway"))
from budget import RetryBudget  # noqa: E402


class TestRetryBudget(unittest.TestCase):
    def test_initial_zero(self):
        b = RetryBudget()
        self.assertEqual(b.state()["tokens"], 0)

    def test_refill_every_four_first_200(self):
        b = RetryBudget()
        for _ in range(3):
            b.record_first_200()
        self.assertEqual(b.state()["tokens"], 0)
        b.record_first_200()  # 第 4 次
        self.assertEqual(b.state()["tokens"], 1)
        for _ in range(4):
            b.record_first_200()  # 第 8 次
        self.assertEqual(b.state()["tokens"], 2)

    def test_cap_two_with_banked_progress(self):
        b = RetryBudget()
        for _ in range(12):  # 本应发 3 个，但上限 2
            b.record_first_200()
        s = b.state()
        self.assertEqual(s["tokens"], 2)
        self.assertEqual(s["refilled_total"], 2)
        # 消耗一个后，挂起的补发应在下次首发 200 时入账，进度不丢
        self.assertTrue(b.try_consume())
        self.assertEqual(b.state()["tokens"], 1)
        b.record_first_200()
        self.assertEqual(b.state()["tokens"], 2)

    def test_consume_deducts_and_empty_returns_false(self):
        b = RetryBudget()
        self.assertFalse(b.try_consume())  # 初始 0，拿不到
        for _ in range(4):
            b.record_first_200()
        self.assertTrue(b.try_consume())
        self.assertEqual(b.state()["tokens"], 0)
        self.assertFalse(b.try_consume())  # 扣掉后超时也算已用、不退回

    def test_concurrent_consume_only_one_wins(self):
        b = RetryBudget()
        for _ in range(4):
            b.record_first_200()
        wins = []
        lock = threading.Lock()

        def worker():
            ok = b.try_consume()
            with lock:
                wins.append(ok)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(wins), 1)  # 只有一个线程抢到最后名额
        self.assertEqual(b.state()["tokens"], 0)

    def test_reset(self):
        b = RetryBudget()
        for _ in range(4):
            b.record_first_200()
        b.reset()
        self.assertEqual(b.state()["tokens"], 0)
        self.assertEqual(b.state()["first_200_total"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
