"""样例缩略图上游服务（Flask）。

行为可由网页通过网关代理的管理接口配置：
- 依次为第 1、2、3... 次调用指定 (状态码, 延时秒)；
- 超出脚本长度的调用使用 default_status / default_delay；
- /thumb 走真实 HTTP 被网关转发，每次调用都会留下记录，供网页核对转发次数。
"""

from __future__ import annotations

import threading
import time

from flask import Flask, jsonify, request

# 1x1 PNG（最小合法 PNG）
PNG_1X1 = bytes.fromhex(
    "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c4"
    "890000000d49444154789c6360000002000100ffff03000006000557bfab4400"
    "00000049454e44ae426082"
)

app = Flask(__name__)
_lock = threading.Lock()
_state: dict = {
    "script": [],            # [{"status": 503, "delay": 0.1}, ...]
    "default_status": 200,
    "default_delay": 0.0,
    "call_count": 0,
    "calls": [],             # 每次实际响应记录
}


def _entry_for(index: int) -> dict:
    if index < len(_state["script"]):
        return _state["script"][index]
    return {"status": _state["default_status"], "delay": _state["default_delay"]}


@app.get("/thumb")
def thumb():
    with _lock:
        index = _state["call_count"]
        entry = _entry_for(index)
        status = int(entry["status"])
        delay = float(entry.get("delay", 0.0) or 0.0)
        _state["call_count"] += 1

    # 延时放在锁外，避免慢调用阻塞管理接口
    if delay > 0:
        time.sleep(delay)

    record = {
        "seq": index + 1,
        "status": status,
        "delay": delay,
        "query_id": request.headers.get("X-Query-Id", "-"),
        "attempt": request.headers.get("X-Attempt", "-"),
        "ts": time.time(),
    }
    with _lock:
        _state["calls"].append(record)
        if len(_state["calls"]) > 200:
            del _state["calls"][: len(_state["calls"]) - 200]

    if status == 200:
        return PNG_1X1, 200, {
            "Content-Type": "image/png",
            "X-Upstream-Seq": str(record["seq"]),
        }
    # 非 200 统一按纯文本错误体返回，状态码由脚本指定（如 503）
    return f"upstream status {status}".encode(), status, {
        "Content-Type": "text/plain; charset=utf-8",
        "X-Upstream-Seq": str(record["seq"]),
    }


@app.get("/admin/state")
def admin_state():
    with _lock:
        return jsonify(
            {
                "script": list(_state["script"]),
                "default_status": _state["default_status"],
                "default_delay": _state["default_delay"],
                "call_count": _state["call_count"],
                "calls": list(_state["calls"]),
            }
        )


@app.post("/admin/config")
def admin_config():
    payload = request.get_json(force=True, silent=True) or {}
    script = payload.get("script", [])
    if not isinstance(script, list):
        return jsonify({"error": "script must be a list"}), 400
    cleaned = []
    for i, item in enumerate(script):
        if not isinstance(item, dict):
            return jsonify({"error": f"script[{i}] must be an object"}), 400
        status = int(item.get("status", 200))
        delay = float(item.get("delay", 0.0) or 0.0)
        if not (100 <= status <= 599) or delay < 0:
            return jsonify({"error": f"invalid entry at script[{i}]"}), 400
        cleaned.append({"status": status, "delay": delay})
    with _lock:
        _state["script"] = cleaned
        if "default_status" in payload:
            _state["default_status"] = int(payload["default_status"])
        if "default_delay" in payload:
            _state["default_delay"] = float(payload["default_delay"] or 0.0)
    return jsonify({"ok": True})


@app.post("/admin/reset")
def admin_reset():
    with _lock:
        _state["call_count"] = 0
        _state["calls"] = []
    return jsonify({"ok": True})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8000, threaded=True)
