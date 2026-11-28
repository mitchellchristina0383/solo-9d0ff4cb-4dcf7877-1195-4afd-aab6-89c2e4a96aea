"""缩略图网关（Flask）。

职责：
1. 代理 GET /thumb，通过真实 HTTP（requests）转发到样例上游；
2. 实现全查询共享的重试名额（budget.RetryBudget）：
   - 首发一律发送，不检查名额；
   - 首发 200 -> 计入累计，每 4 次补 1 名额，最多存 2；
   - 首发 503 且查询时限未到 -> 有名额则在发起重试时扣 1 个并重试一次，
     无名额直接回 503；
   - 重试最多一次；扣名额后即便重试超时/失败，名额也不退回；
   - 首发与重试共用同一查询时限，到期返回 504；
3. 提供并发查询作业接口与上游管理代理，供网页展示实际转发和剩余名额。
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import requests
from flask import Flask, jsonify, request, send_from_directory

from budget import RetryBudget
from diagnostics import compute_diagnosis

UPSTREAM_BASE = os.environ.get("UPSTREAM_BASE", "http://upstream:8000").rstrip("/")
# 诊断记录抓取地址默认与转发上游一致；单独可配仅为故障演练（模拟诊断口不可达）
DIAG_UPSTREAM_BASE = os.environ.get("DIAG_UPSTREAM_BASE", UPSTREAM_BASE).rstrip("/")
HTTP_CONNECT_TIMEOUT = float(os.environ.get("HTTP_CONNECT_TIMEOUT", "0.5"))
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "32"))
# 诊断作业在作业结束后的观察窗（秒）：窗口截止时冻结统计
DIAG_OBSERVE_SECONDS = float(os.environ.get("DIAG_OBSERVE_SECONDS", "5"))
# 截止时拉取上游诊断记录的重试次数（仅防瞬时网络抖动，不放宽截止口径）
DIAG_FETCH_RETRIES = 3

app = Flask(__name__, static_folder="static", static_url_path="/static")
budget = RetryBudget()

_lock = threading.Lock()
_forward_log: list[dict] = []   # 网关视角的每次实际转发
_jobs: dict[str, dict] = {}
_executor = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="query")
# 诊断会话：同一时刻只追踪一批
_diag_session: dict | None = None
_diag_lock = threading.Lock()


def _now_iso() -> str:
    return time.strftime("%H:%M:%S", time.localtime()) + f".{int(time.time() * 1000) % 1000:03d}"


def _add_forward(entry: dict) -> None:
    with _lock:
        _forward_log.append(entry)
        if len(_forward_log) > 500:
            del _forward_log[: len(_forward_log) - 500]


def _upstream_admin(method: str, path: str, json_body=None):
    url = f"{UPSTREAM_BASE}{path}"
    resp = requests.request(method, url, json=json_body, timeout=3)
    return resp.json(), resp.status_code


def _attempt_forward(query_id: str, attempt: int, deadline: float) -> dict:
    """发起一次真实 HTTP 转发，返回结构化结果（不抛异常）。"""
    remaining = deadline - time.monotonic()
    entry = {
        "query_id": query_id,
        "attempt": attempt,
        "ts": _now_iso(),
        "upstream_seq": None,
        # 墙钟起止（epoch 秒）：供诊断与上游处理时段做时间轴对齐
        "wall_start": None,
        "wall_end": None,
    }
    if remaining <= 0:
        entry.update(outcome="deadline_exceeded", status=None, elapsed=0.0)
        _add_forward(entry)
        return {"outcome": "deadline", **entry}

    started = time.monotonic()
    wall_start = time.time()
    entry["wall_start"] = wall_start
    try:
        resp = requests.get(
            f"{UPSTREAM_BASE}/thumb",
            headers={"X-Query-Id": query_id, "X-Attempt": str(attempt)},
            # 读超时取剩余时间，保证不会越过查询时限
            timeout=(HTTP_CONNECT_TIMEOUT, max(remaining, 0.001)),
        )
    except requests.exceptions.Timeout:
        # 读超时（剩余时间耗尽）与连接超时都按查询时限口径报超时
        wall_end = time.time()
        entry.update(outcome="timeout", status=None,
                     elapsed=time.monotonic() - started,
                     wall_end=wall_end)
        _add_forward(entry)
        return {"outcome": "timeout", **entry}
    except requests.exceptions.RequestException as exc:
        wall_end = time.time()
        entry.update(
            outcome="connection_error",
            status=None,
            elapsed=time.monotonic() - started,
            error=type(exc).__name__,
            wall_end=wall_end,
        )
        _add_forward(entry)
        return {"outcome": "connection_error", **entry}

    entry.update(
        outcome="response",
        status=resp.status_code,
        elapsed=time.monotonic() - started,
        upstream_seq=resp.headers.get("X-Upstream-Seq"),
        wall_end=time.time(),
    )
    _add_forward(entry)
    return entry


def _run_query(query_id: str, deadline_seconds: float) -> dict:
    deadline = time.monotonic() + deadline_seconds
    attempts: list[dict] = []

    # —— 首发：永远发送，与名额无关，重试在途也不阻塞 ——
    first = _attempt_forward(query_id, 1, deadline)
    attempts.append(first)

    if first["outcome"] == "response":
        if first["status"] == 200:
            budget.record_first_200()
            return {"query_id": query_id, "result": "ok", "status": 200,
                    "attempts": attempts, "budget": budget.state()}
        if first["status"] != 503:
            # 其它状态码透传，不重试、不产生名额
            return {"query_id": query_id, "result": "passthrough",
                    "status": first["status"], "attempts": attempts,
                    "budget": budget.state()}
        # 首发 503，落到下面的重试判断
    elif first["outcome"] in ("timeout", "deadline"):
        return {"query_id": query_id, "result": "timeout", "status": 504,
                "attempts": attempts, "budget": budget.state()}
    else:
        return {"query_id": query_id, "result": "bad_gateway", "status": 502,
                "attempts": attempts, "budget": budget.state()}

    # —— 首发 503：时限未到且有名额才重试 ——
    if time.monotonic() >= deadline:
        return {"query_id": query_id, "result": "deadline_before_retry",
                "status": 504, "attempts": attempts, "budget": budget.state()}

    if not budget.try_consume():
        return {"query_id": query_id, "result": "no_token_503", "status": 503,
                "attempts": attempts, "budget": budget.state()}

    # 名额在“发起重试时”扣除；之后无论结果如何都不退回
    second = _attempt_forward(query_id, 2, deadline)
    attempts.append(second)

    if second["outcome"] == "response":
        result = "retry_ok" if second["status"] == 200 else "retry_failed"
        return {"query_id": query_id, "result": result, "status": second["status"],
                "attempts": attempts, "budget": budget.state()}
    if second["outcome"] in ("timeout", "deadline"):
        return {"query_id": query_id, "result": "retry_timeout", "status": 504,
                "attempts": attempts, "budget": budget.state()}
    return {"query_id": query_id, "result": "retry_bad_gateway", "status": 502,
            "attempts": attempts, "budget": budget.state()}


def _job_done(fut, job_id: str) -> None:
    with _lock:
        try:
            result = fut.result()
        except Exception as exc:  # pragma: no cover - 防御性
            result = {"query_id": job_id, "result": "error", "status": 500,
                      "attempts": [], "error": f"{type(exc).__name__}: {exc}"}
        job = _jobs.get(job_id)
        if job is not None:
            if not isinstance(job.get("query_results"), list):
                job["query_results"] = []
            job["query_results"].append(result)
            # 全部查询都完成后才标记作业结束
            if len(job["query_results"]) == job["concurrency"]:
                job["finished_at"] = _now_iso()


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/thumb")
def thumb_proxy():
    """同步代理入口（也是真实 GET 转发，可直接用 curl 验证），返回结构化结果。"""
    deadline = float(request.args.get("deadline", "1.5"))
    result = _run_query(f"d-{uuid.uuid4().hex[:8]}", deadline)
    return jsonify(result), result["status"]


def _submit_job(concurrency: int, deadline: float) -> tuple[str, list[str]]:
    """按现有规则提交一批并发查询（首发/重试/名额口径完全不变）。"""
    n = max(1, min(int(concurrency), MAX_WORKERS))
    job_id = uuid.uuid4().hex
    with _lock:
        _jobs[job_id] = {"id": job_id, "concurrency": n, "deadline": deadline,
                         "started_at": _now_iso(), "finished_at": None,
                         "query_results": None, "query_ids": []}
    query_ids = []
    for i in range(n):
        qid = f"q-{job_id[:6]}-{i + 1:02d}"
        query_ids.append(qid)
        fut = _executor.submit(_run_query, qid, float(deadline))
        fut.add_done_callback(lambda f, j=job_id: _job_done(f, j))
    with _lock:
        _jobs[job_id]["query_ids"] = query_ids
        if len(_jobs) > 200:
            for old in list(_jobs.keys())[: -200]:
                _jobs.pop(old, None)
    return job_id, query_ids


@app.post("/api/queries")
def create_queries():
    """并发发起 n 个查询，立即返回作业 id，前端轮询结果。"""
    payload = request.get_json(force=True, silent=True) or {}
    concurrency = max(1, min(int(payload.get("concurrency", 1)), MAX_WORKERS))
    deadline = float(payload.get("deadline", 1.5))
    job_id, query_ids = _submit_job(concurrency, deadline)
    return jsonify({"job_id": job_id, "query_ids": query_ids})


@app.get("/api/jobs/<job_id>")
def get_job(job_id: str):
    with _lock:
        job = _jobs.get(job_id)
        if not job:
            return jsonify({"error": "not found"}), 404
        return jsonify(dict(job))


@app.get("/api/budget")
def get_budget():
    return jsonify(budget.state())


@app.post("/api/budget/reset")
def reset_budget():
    budget.reset()
    return jsonify(budget.state())


@app.get("/api/forwards")
def get_forwards():
    with _lock:
        return jsonify(list(_forward_log))


@app.post("/api/forwards/reset")
def reset_forwards():
    with _lock:
        _forward_log.clear()
    return jsonify({"ok": True})


# —— 超时后上游占用诊断（一次只追踪一批）——
def _diag_public(session: dict) -> dict:
    """会话对外视图（去掉内部簿记字段）。"""
    keep = {k: v for k, v in session.items() if not k.startswith("_")}
    return dict(keep)


def _watch_diagnostic_session(job_id: str, observe_seconds: float) -> None:
    """后台观察：等作业结束 -> 观察窗 -> 截止时取上游诊断记录并冻结统计。"""
    global _diag_session
    # 1) 等作业结束（结果以作业内快照为准，后续日志滚动不影响）
    while True:
        with _lock:
            job = _jobs.get(job_id)
        if job is not None and job.get("finished_at"):
            break
        time.sleep(0.05)
    with _diag_lock:
        if _diag_session is not None and _diag_session.get("job_id") == job_id:
            _diag_session["phase"] = "observing"
            _diag_session["job_finished_at"] = _now_iso()

    # 2) 作业结束后再观察 observe_seconds 秒
    time.sleep(observe_seconds)
    cutoff = time.time()

    # 3) 截止时取上游诊断记录（少量重试仅防瞬时抖动；截止口径不变）
    records = None
    last_error = None
    for _ in range(DIAG_FETCH_RETRIES):
        try:
            resp = requests.get(
                f"{DIAG_UPSTREAM_BASE}/admin/diagnostics", timeout=2)
            resp.raise_for_status()
            records = resp.json().get("records", [])
            break
        except requests.exceptions.RequestException as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            time.sleep(0.1)

    with _lock:
        job = _jobs.get(job_id)
        query_results = list(job["query_results"]) if job else []

    with _diag_lock:
        if _diag_session is None or _diag_session.get("job_id") != job_id:
            return
        _diag_session["cutoff_at"] = _now_iso()
        _diag_session["cutoff_wall"] = cutoff
        if records is None:
            # 取不到上游诊断记录：网页显示无法核对，不产出统计数字
            _diag_session["phase"] = "unavailable"
            _diag_session["status"] = "unavailable"
            _diag_session["note"] = f"无法核对：取不到上游诊断记录（{last_error}）"
            return
        stats = compute_diagnosis(query_results, records, cutoff)
        _diag_session.update(stats)
        _diag_session["phase"] = "done"
        _diag_session["status"] = "done"


@app.post("/api/diagnostics")
def create_diagnostic():
    """用当前上游响应脚本发起一批诊断查询并追踪（同一时刻只允许一批）。"""
    global _diag_session
    payload = request.get_json(force=True, silent=True) or {}
    concurrency = max(1, min(int(payload.get("concurrency", 1)), MAX_WORKERS))
    deadline = float(payload.get("deadline", 1.5))
    with _diag_lock:
        if _diag_session is not None and _diag_session.get("phase") in (
            "running",
            "observing",
        ):
            return jsonify({
                "error": "已有诊断批次在追踪中，请等本批观察结束后再发起",
                "session": _diag_public(_diag_session),
            }), 409
        job_id, query_ids = _submit_job(concurrency, deadline)
        _diag_session = {
            "job_id": job_id,
            "query_ids": query_ids,
            "concurrency": concurrency,
            "deadline": deadline,
            "observe_seconds": DIAG_OBSERVE_SECONDS,
            "phase": "running",
            "status": "running",
            "started_at": _now_iso(),
            "job_finished_at": None,
            "cutoff_at": None,
            "cutoff_wall": None,
            "total_linger_seconds": None,
            "peak_concurrent": None,
            "still_processing": [],
            "per_query": [],
            "note": None,
        }
        session_copy = _diag_public(_diag_session)
    threading.Thread(
        target=_watch_diagnostic_session,
        args=(job_id, DIAG_OBSERVE_SECONDS),
        name="diag-watch",
        daemon=True,
    ).start()
    return jsonify(session_copy)


@app.get("/api/diagnostics/current")
def get_diagnostic():
    with _diag_lock:
        if _diag_session is None:
            return jsonify({"status": "idle"}), 200
        return jsonify(_diag_public(_diag_session))


# —— 上游管理接口代理（浏览器只与网关通信）——
@app.get("/api/upstream/state")
def upstream_state():
    data, status = _upstream_admin("GET", "/admin/state")
    return jsonify(data), status


@app.get("/api/upstream/diagnostics")
def upstream_diagnostics():
    data, status = _upstream_admin("GET", "/admin/diagnostics")
    return jsonify(data), status


@app.post("/api/upstream/config")
def upstream_config():
    data, status = _upstream_admin("POST", "/admin/config", request.get_json(force=True))
    return jsonify(data), status


@app.post("/api/upstream/reset")
def upstream_reset():
    data, status = _upstream_admin("POST", "/admin/reset")
    return jsonify(data), status


if __name__ == "__main__":
    app.run(host="0.0.0.0",
            port=int(os.environ.get("GATEWAY_PORT", "8080")),
            threaded=True)
