"""诊断功能端到端实测：通过网关真实 HTTP 接口验证超时后上游占用统计。

用法（先启动服务）:
  python3 tests/e2e_diagnostics.py
  GATEWAY=http://127.0.0.1:8080 python3 tests/e2e_diagnostics.py

覆盖：
  A. 一批多个首发超时：统计超时后占用总时长 / 同时占用峰值 / 逐查询明细
  B. 上游处理跨过观察截止：截断到截止，并列入“截止时仍在处理”
  C. 观察期间清空两侧普通日志：统计不变（诊断存储独立）
  D. 一次只追踪一批：第二批在活跃期返回 409
  E. 取不到上游诊断记录：网页/接口口径为 unavailable（无法核对）
"""
import json
import os
import sys
import time
import urllib.request
import urllib.error

BASE = os.environ.get("GATEWAY", "http://127.0.0.1:8080")
PASS = FAIL = 0


def call(method, path, body=None, timeout=15):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name} {detail}")
    else:
        FAIL += 1
        print(f"  ❌ {name} {detail}")


def reset_all():
    call("POST", "/api/budget/reset")
    call("POST", "/api/forwards/reset")
    call("POST", "/api/upstream/reset")


def configure(script, default_status=200, default_delay=0.0):
    call("POST", "/api/upstream/reset")
    call("POST", "/api/upstream/config",
         {"script": script, "default_status": default_status,
          "default_delay": default_delay})


def start_diag(concurrency, deadline):
    status, body = call("POST", "/api/diagnostics",
                        {"concurrency": concurrency, "deadline": deadline})
    return status, body


def wait_diag(expected_phase=("done", "unavailable"), timeout=20):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        _, s = call("GET", "/api/diagnostics/current")
        last = s
        if s.get("phase") in expected_phase:
            return s
        time.sleep(0.1)
    raise RuntimeError(f"diagnostic did not finish: {last}")


print(f"目标网关: {BASE}\n")

# ---------- A：一批多个首发超时，核对总时长与峰值 ----------
print("场景 A：3 个查询并发，时限 0.4s，上游统一慢 1.0s -> 全部首发超时")
reset_all()
configure([], default_status=200, default_delay=1.0)
t0 = time.monotonic()
status, body = start_diag(3, 0.4)
check("诊断批次创建成功", status == 200, str(status))
session = wait_diag()
wall_elapsed = time.monotonic() - t0
check("最终状态 done", session["phase"] == "done", session["phase"])
# 作业 ~0.4s + 观察 5s；允许调度余量
check("观察窗约 5 秒后才冻结", 5.0 <= wall_elapsed < 7.0, f"elapsed={wall_elapsed:.2f}s")
check("3 个查询都产生超时占用明细", len(session["per_query"]) == 3,
      f"per_query={len(session['per_query'])}")
# 超时@~0.4s，上游 1.0s 结束 -> 每个 linger ≈ 0.6s，总和 ≈ 1.8s
check("超时后占用总时长 ≈ 1.8s",
      abs(session["total_linger_seconds"] - 1.8) < 0.25,
      f"total={session['total_linger_seconds']:.3f}")
# 三个慢调用并行，超时后仍同时在处理 -> 峰值 3
check("同时占用峰值 = 3", session["peak_concurrent"] == 3,
      f"peak={session['peak_concurrent']}")
check("截止时无仍在处理的查询（1.0s < 5.4s）",
      session["still_processing"] == [], str(session["still_processing"]))
# 查询确实照常返回 504
_, job = call("GET", f"/api/jobs/{session['job_id']}")
check("本批查询照常返回且均为 504",
      all(r["status"] == 504 for r in job["query_results"]),
      str([r["status"] for r in job["query_results"]]))

# ---------- B：上游处理跨过观察截止 ----------
print("\n场景 B：上游慢 8s，时限 0.4s -> 截止（~5.4s）时仍在处理，按截止截断")
reset_all()
configure([], default_status=200, default_delay=8.0)
status, _ = start_diag(2, 0.4)
check("诊断批次创建成功", status == 200)
# 作业很快结束，在观察窗内清空日志（场景 C 一并验证）
time.sleep(1.0)
call("POST", "/api/forwards/reset")
call("POST", "/api/upstream/reset")
print("  · 观察窗内已清空网关转发日志并重置上游普通计数")
session = wait_diag()
check("最终状态 done（未因清空日志失败）", session["phase"] == "done")
# 超时@~0.4，截止@~5.4 -> 每个 linger ≈ 5.0s，总和 ≈ 10s
check("跨截止占用按截止截断，总时长 ≈ 10.0s",
      abs(session["total_linger_seconds"] - 10.0) < 0.35,
      f"total={session['total_linger_seconds']:.3f}")
check("同时占用峰值 = 2", session["peak_concurrent"] == 2,
      f"peak={session['peak_concurrent']}")
check("列出 2 个截止时仍在处理的查询",
      len(session["still_processing"]) == 2,
      str([x["query_id"] for x in session["still_processing"]]))
check("仍在处理明细带已处理时长（≈ 5.4s）",
      all(abs(x["seconds_into_processing"] - 5.4) < 0.4
          for x in session["still_processing"]),
      str([round(x["seconds_into_processing"], 2)
           for x in session["still_processing"]]))
check("逐查询标记 still_processing=true",
      all(p["still_processing"] for p in session["per_query"]))

# ---------- C：截止后的事件不改结果（冻结后再取一次应完全一致）----------
print("\n场景 C：截止后上游慢调用才结束，再次查询会话结果保持冻结")
frozen = json.dumps(session, sort_keys=True)
time.sleep(3.5)  # 等上游 8s 慢调用陆续结束
_, later = call("GET", "/api/diagnostics/current")
check("截止后会话统计不变", json.dumps(later, sort_keys=True) == frozen)

# ---------- D：一次只追踪一批 ----------
print("\n场景 D：活跃期间发起第二批 -> 409 拒绝")
reset_all()
configure([], default_status=200, default_delay=1.0)
status, first = start_diag(2, 0.4)
check("第一批创建成功", status == 200)
status2, second = start_diag(2, 0.4)
check("活跃期第二批被拒（409）", status2 == 409, str(status2))
check("拒绝信息带回当前会话", second.get("session", {}).get("phase") in
      ("running", "observing"))
wait_diag()  # 等第一批收尾，避免污染后续

# ---------- E：上游诊断口不可用时显示无法核对 ----------
print("\n场景 E：诊断口不可达 -> 会话 unavailable（网页显示无法核对）")
import subprocess  # noqa: E402

repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
pylibs = os.path.join(repo_root, ".pylibs", "lib", "python3.11", "site-packages")
gw_app = os.path.join(repo_root, "services", "gateway", "app.py")
env = dict(os.environ)
env["PYTHONPATH"] = pylibs + os.pathsep + env.get("PYTHONPATH", "")
env["UPSTREAM_BASE"] = "http://127.0.0.1:8000"        # 转发仍指向真实上游
env["DIAG_UPSTREAM_BASE"] = "http://127.0.0.1:9"      # 诊断口指向不可达地址
env["GATEWAY_PORT"] = "8081"
proc = subprocess.Popen(
    [sys.executable, gw_app], env=env,
    stdout=open("/tmp/thumb_gateway_diagfail.log", "w"),
    stderr=subprocess.STDOUT,
)
try:
    alt_base = "http://127.0.0.1:8081"
    for _ in range(50):
        try:
            urllib.request.urlopen(alt_base + "/api/budget", timeout=1)
            break
        except Exception:
            time.sleep(0.1)

    def alt_call(method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(alt_base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read().decode())

    # 上游慢 1s、时限 0.4s：查询照常 504，仅诊断抓取失败
    alt_call("POST", "/api/upstream/config",
             {"script": [], "default_status": 200, "default_delay": 1.0})
    st, _ = alt_call("POST", "/api/diagnostics",
                     {"concurrency": 1, "deadline": 0.4})
    check("故障网关诊断批次仍可创建", st == 200, str(st))
    deadline = time.monotonic() + 12
    sess = None
    while time.monotonic() < deadline:
        _, sess = alt_call("GET", "/api/diagnostics/current")
        if sess.get("phase") in ("done", "unavailable"):
            break
        time.sleep(0.2)
    check("诊断口不可达时状态为 unavailable", sess["phase"] == "unavailable",
          str(sess.get("phase")))
    check("note 提示无法核对", "无法核对" in (sess.get("note") or ""), sess.get("note"))
    check("不产出统计数字", sess["total_linger_seconds"] is None
          and sess["peak_concurrent"] is None)
finally:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()

print(f"\n==== 结果: {PASS} 通过 / {FAIL} 失败 ====")
sys.exit(1 if FAIL else 0)
