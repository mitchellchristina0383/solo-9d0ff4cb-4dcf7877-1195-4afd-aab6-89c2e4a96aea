"""diagnostics.compute_diagnosis 单元测试（纯标准库）：
python3 tests/test_diagnostics.py
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "gateway"))
from diagnostics import compute_diagnosis  # noqa: E402


def timeout_result(qid, attempt=1, wall_end=100.0, result="timeout"):
    """构造一个网关侧超时查询结果。"""
    return {
        "query_id": qid,
        "result": result,
        "status": 504,
        "attempts": [
            {"query_id": qid, "attempt": attempt, "outcome": "timeout",
             "status": None, "wall_start": wall_end - 0.2, "wall_end": wall_end}
        ],
    }


def ok_result(qid):
    return {"query_id": qid, "result": "ok", "status": 200, "attempts": [
        {"query_id": qid, "attempt": 1, "outcome": "response", "status": 200,
         "wall_start": 0.0, "wall_end": 0.1}]}


def diag(qid, attempt, start, end):
    return {"query_id": qid, "attempt": attempt, "start_wall": start,
            "end_wall": end, "seq": 1, "status": 200, "delay": 0.0}


class TestDiagnosis(unittest.TestCase):
    def test_linger_sum_basic(self):
        # 超时@100；上游 99.9 开始、102 结束；cutoff=105 -> linger=2s
        results = [timeout_result("q1", wall_end=100.0)]
        records = [diag("q1", 1, 99.9, 102.0)]
        out = compute_diagnosis(results, records, cutoff=105.0)
        self.assertAlmostEqual(out["total_linger_seconds"], 2.0, places=6)
        self.assertEqual(out["peak_concurrent"], 1)
        self.assertEqual(out["still_processing"], [])

    def test_cutoff_truncates_and_lists_inflight(self):
        # 上游到 cutoff 仍未结束：算到截止，并列入 still_processing
        results = [timeout_result("q1", wall_end=100.0)]
        records = [diag("q1", 1, 99.9, None)]
        out = compute_diagnosis(results, records, cutoff=103.0)
        self.assertAlmostEqual(out["total_linger_seconds"], 3.0, places=6)
        self.assertEqual(len(out["still_processing"]), 1)
        self.assertEqual(out["still_processing"][0]["query_id"], "q1")
        self.assertAlmostEqual(
            out["still_processing"][0]["seconds_into_processing"], 3.1, places=6)

    def test_peak_concurrent_two_overlapping(self):
        # 两个超时查询，超时后的占用区间在 [100,102] 重叠 -> 峰值 2
        results = [timeout_result("q1", wall_end=100.0),
                   timeout_result("q2", wall_end=100.5)]
        records = [diag("q1", 1, 99.0, 102.0),
                   diag("q2", 1, 100.0, 103.0)]
        out = compute_diagnosis(results, records, cutoff=110.0)
        # q1 linger 2s（100->102），q2 linger 2.5s（100.5->103）
        self.assertAlmostEqual(out["total_linger_seconds"], 4.5, places=6)
        self.assertEqual(out["peak_concurrent"], 2)

    def test_peak_drops_to_one_after_first_ends(self):
        # q1 100->101，q2 100.5->103：峰值 2，总和 3.5
        results = [timeout_result("q1", wall_end=100.0),
                   timeout_result("q2", wall_end=100.5)]
        records = [diag("q1", 1, 99.0, 101.0),
                   diag("q2", 1, 100.0, 103.0)]
        out = compute_diagnosis(results, records, cutoff=110.0)
        self.assertAlmostEqual(out["total_linger_seconds"], 3.5, places=6)
        self.assertEqual(out["peak_concurrent"], 2)

    def test_non_timeout_queries_ignored(self):
        out = compute_diagnosis([ok_result("q1")], [], cutoff=110.0)
        self.assertEqual(out["total_linger_seconds"], 0.0)
        self.assertEqual(out["peak_concurrent"], 0)
        self.assertEqual(out["per_query"], [])

    def test_missing_upstream_record_marked_unverifiable(self):
        results = [timeout_result("q1", wall_end=100.0)]
        out = compute_diagnosis(results, [], cutoff=105.0)
        self.assertEqual(out["total_linger_seconds"], 0.0)
        self.assertEqual(len(out["per_query"]), 1)
        self.assertIn("无法核对", out["per_query"][0]["note"])

    def test_retry_timeout_matches_second_attempt(self):
        # 首发 503 已结束，重试（attempt=2）超时
        results = [{
            "query_id": "q9", "result": "retry_timeout", "status": 504,
            "attempts": [
                {"query_id": "q9", "attempt": 1, "outcome": "response",
                 "status": 503, "wall_start": 90.0, "wall_end": 90.05},
                {"query_id": "q9", "attempt": 2, "outcome": "timeout",
                 "status": None, "wall_start": 99.8, "wall_end": 100.0}],
        }]
        records = [diag("q9", 1, 90.0, 90.05), diag("q9", 2, 99.8, 104.0)]
        out = compute_diagnosis(results, records, cutoff=105.0)
        self.assertAlmostEqual(out["total_linger_seconds"], 4.0, places=6)
        self.assertEqual(out["per_query"][0]["attempt"], 2)

    def test_deadline_exceeded_attempt_not_counted(self):
        # 剩余时间 <=0、未实际发送的尝试不计占用
        results = [{
            "query_id": "q3", "result": "deadline_before_retry", "status": 504,
            "attempts": [
                {"query_id": "q3", "attempt": 1, "outcome": "deadline_exceeded",
                 "status": None, "wall_start": None, "wall_end": None}],
        }]
        out = compute_diagnosis(results, [], cutoff=105.0)
        self.assertEqual(out["total_linger_seconds"], 0.0)
        self.assertEqual(out["per_query"], [])

    def test_events_after_cutoff_do_not_change_result(self):
        # end_wall 在 cutoff 之后：与 None 等价，按 cutoff 截断
        results = [timeout_result("q1", wall_end=100.0)]
        records = [diag("q1", 1, 99.9, 120.0)]
        out = compute_diagnosis(results, records, cutoff=103.0)
        self.assertAlmostEqual(out["total_linger_seconds"], 3.0, places=6)
        self.assertEqual(out["still_processing"], [])  # 有终点（虽在截止后）

    def test_upstream_finished_before_timeout_zero_linger(self):
        # 上游在网关超时前已处理完（理论少见）：linger 为 0，不产生区间
        results = [timeout_result("q1", wall_end=100.0)]
        records = [diag("q1", 1, 99.0, 99.9)]
        out = compute_diagnosis(results, records, cutoff=105.0)
        self.assertEqual(out["total_linger_seconds"], 0.0)
        self.assertEqual(out["peak_concurrent"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
