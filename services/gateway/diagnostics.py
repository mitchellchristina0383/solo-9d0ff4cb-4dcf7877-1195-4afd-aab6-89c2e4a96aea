"""超时后上游占用诊断的纯计算（仅标准库，可单测）。

背景：网关在查询时限到期时返回 504，但上游处理可能仍在继续（读超时只断开
网关侧等待，不会替上游结束工作）。本模块依据：
- 网关侧每个超时尝试的墙钟超时时刻（attempt.wall_end）；
- 上游诊断记录里每次实际处理的起止墙钟（start_wall / end_wall，
  end_wall 为 None 表示观察截止时仍在处理）；
- 观察截止墙钟 cutoff；
统计一批查询：
  1. total_linger_seconds：各查询“超时之后仍占用上游”的时长总和；
  2. peak_concurrent：这些占用区间的同时占用峰值；
  3. still_processing：截止时仍在处理的查询。

口径：
- 只计上游实际处理的时段（以上游诊断记录为准；未实际发送的尝试不计）；
- 区间一律按 cutoff 截断（跨过截止算到截止，截止后的事件不改结果）；
- 普通日志是否清空/滚动与本计算无关，输入只依赖上面三类数据。
"""

from __future__ import annotations

# 结果中属于“查询时限到期”的类型
TIMEOUT_RESULTS = {"timeout", "retry_timeout", "deadline_before_retry"}


def _iso_of(wall: float | None) -> str | None:
    if wall is None:
        return None
    import time as _time

    return _time.strftime("%H:%M:%S", _time.localtime(wall)) + (
        f".{int(wall * 1000) % 1000:03d}"
    )


def compute_diagnosis(
    query_results: list[dict],
    diag_records: list[dict],
    cutoff: float,
) -> dict:
    """根据作业结果与上游诊断记录计算占用统计。

    参数：
      query_results: 作业内每个查询的结构化结果（含 attempts）。
      diag_records : 上游 /admin/diagnostics 的 records，元素至少含
                     query_id / attempt / start_wall / end_wall(可 None)。
      cutoff       : 观察截止墙钟（epoch 秒）。
    """
    # (query_id, attempt) -> 上游诊断记录
    upstream_map: dict[tuple[str, int], dict] = {}
    for rec in diag_records:
        try:
            key = (str(rec["query_id"]), int(rec["attempt"]))
        except (KeyError, TypeError, ValueError):
            continue
        upstream_map[key] = rec

    per_query: list[dict] = []
    intervals: list[tuple[float, float]] = []
    still_processing: list[dict] = []

    for result in query_results:
        if result.get("result") not in TIMEOUT_RESULTS:
            continue
        query_id = str(result.get("query_id", "-"))
        for attempt in result.get("attempts", []):
            # 只有网关实际发生读超时的尝试才有“超时之后”；
            # deadline_exceeded（剩余时间 <=0 未发送）没有上游占用。
            if attempt.get("outcome") not in ("timeout",):
                continue
            attempt_no = int(attempt["attempt"])
            timeout_wall = attempt.get("wall_end")
            if timeout_wall is None:
                # 没有墙钟则无法定位超时时刻，按未占用处理并标注
                per_query.append({
                    "query_id": query_id,
                    "attempt": attempt_no,
                    "linger_seconds": 0.0,
                    "note": "缺少网关墙钟，无法核对",
                })
                continue

            rec = upstream_map.get((query_id, attempt_no))
            if rec is None:
                # 网关说超时了却取不到对应上游诊断记录
                per_query.append({
                    "query_id": query_id,
                    "attempt": attempt_no,
                    "linger_seconds": 0.0,
                    "note": "缺少上游诊断记录，无法核对",
                })
                continue

            start = float(rec["start_wall"])
            end_raw = rec.get("end_wall")
            end = float(end_raw) if end_raw is not None else cutoff
            # 只计上游实际处理时段，并截断到观察截止
            up_start = min(start, cutoff)
            up_end = min(end, cutoff)
            # 超时之后仍占用 = 上游处理区间 ∩ [超时时刻, cutoff]
            linger_start = max(up_start, timeout_wall)
            linger_end = max(up_end, linger_start)
            linger = max(0.0, linger_end - linger_start)

            in_flight_at_cutoff = end_raw is None and start < cutoff
            item = {
                "query_id": query_id,
                "attempt": attempt_no,
                "timeout_at": _iso_of(timeout_wall),
                "upstream_start": _iso_of(start),
                "upstream_end": _iso_of(end_raw),
                "linger_seconds": round(linger, 6),
                "still_processing": in_flight_at_cutoff,
            }
            per_query.append(item)
            if linger > 0:
                intervals.append((linger_start, linger_end))
            if in_flight_at_cutoff:
                still_processing.append({
                    "query_id": query_id,
                    "attempt": attempt_no,
                    "upstream_start": _iso_of(start),
                    "seconds_into_processing": round(cutoff - start, 6),
                })

    peak = _peak_concurrent(intervals)
    total = round(sum(b - a for a, b in intervals), 6)
    return {
        "total_linger_seconds": total,
        "peak_concurrent": peak,
        "still_processing": still_processing,
        "per_query": per_query,
    }


def _peak_concurrent(intervals: list[tuple[float, float]]) -> int:
    """扫描线求同时占用峰值；同一时刻先减后加（端点相接不算并发）。"""
    events: list[tuple[float, int]] = []
    for start, end in intervals:
        if end <= start:
            continue
        events.append((start, 1))
        events.append((end, -1))
    # 时间升序；同点 -1 排在 +1 前
    events.sort(key=lambda e: (e[0], e[1]))
    current = 0
    peak = 0
    for _, delta in events:
        current += delta
        peak = max(peak, current)
    return peak
