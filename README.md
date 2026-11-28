# 缩略图网关 · 共享重试名额试验台

网关代理本地样例缩略图服务，上游返回 **503** 时在**全局共享重试名额（budget）**
和**查询时限**内重试。所有转发都是真实 HTTP（`requests`）调用，可用网页配置上游
每次响应码/延时、并发发起查询、观察实际转发与剩余名额。

## 重试名额规则（实现口径）

| 规则 | 实现 |
| --- | --- |
| 所有查询共用名额，初始 0 | `RetryBudget` 全局单例，进程内共享，线程锁保护 |
| 每累计 4 次**首发** 200 补 1 个 | 按累计计数 `first_200_total // 4` 补发；重试的 200 不计入 |
| 最多存 2 个 | 名额到 2 后补发挂起，消耗出空位后下次首发 200 即入账（进度不丢） |
| 首发永远照常发送 | 首发路径不读取名额，重试在途也不阻塞任何首发 |
| 首发 503 且时限未到 | 有名额：**发起重试时**扣 1 个，最多重试一次；无名额：直接返回 503 |
| 名额扣除后不退回 | 重试超时/失败也算已用 |
| 首发与重试共用查询时限 | 每次转发读超时 = 剩余时间；到期返回 504 |
| 其它状态码（如 404） | 原样透传，不重试、不产生名额 |

## 目录结构

```
services/
  upstream/            样例缩略图上游（Flask，:8000）
    app.py             /thumb + /admin/* 配置接口，逐次响应码/延时脚本
  gateway/             网关（Flask，:8080）
    budget.py          共享重试名额（纯标准库，可单测）
    app.py             真实 HTTP 转发、时限、作业池、管理代理、网页
    static/index.html  试验台网页
docker-compose.yml     一键启动网页（upstream + gateway）
scripts/run_local.sh   无 Docker 时的本地启动
tests/test_budget.py   名额单元测试（6 项）
tests/e2e.py           端到端实测（32 项断言，含争用/超时）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
# 上游管理口同时暴露在 http://localhost:8000（调试用）
```

网页功能：

1. **上游脚本**：每行 `状态码 延时秒`，按调用顺序生效；超出脚本用默认值；
2. **名额面板**：剩余名额、首发 200 累计、已补/已消耗、补发进度条；
3. **发起查询**：设置并发数与查询时限（秒），后端线程池并发执行，前端轮询作业；
4. **查询结果 / 网关转发日志 / 上游调用记录**：三张表可交叉核对每次实际 HTTP 转发
   （网关视角与上游视角的序号一一对应）。

## 无 Docker 时本地运行

需要 Python 3.11 且已装 `flask`、`requests`：

```bash
./scripts/run_local.sh          # 前台起两个服务，Ctrl-C 一并退出
python3 tests/test_budget.py    # 单元测试
python3 tests/e2e.py            # 端到端实测（默认 http://127.0.0.1:8080）
```

## 关键接口

- `GET /thumb?deadline=1.5`：同步代理，返回结构化 JSON（含每次 attempt 与预算快照）
- `POST /api/queries`：body `{"concurrency": N, "deadline": S}`，返回 `job_id`
- `GET /api/jobs/<id>`：作业轮询，完成后 `query_results` 为每查询结果
- `GET /api/budget` / `POST /api/budget/reset`：名额查看/清零
- `GET /api/forwards` / `POST /api/forwards/reset`：网关转发日志
- `GET|POST /api/upstream/state|config`、`POST /api/upstream/reset`：上游管理代理

## 实测结果摘要（本仓库交付前本地实测）

- 单元测试 6/6 通过；端到端 32/32 通过。
- **争用最后一个名额**：4 个查询并发首发 503、仅 1 个名额，重复 10 轮，
  每轮都是恰好 1 个查询触发重试、其余 3 个直接 503，上游共收到 5 次调用，
  名额最终为 0、累计消耗 1。
- **超时**：首发延时超时限 → 504 且不耗名额；首发快速 503 后重试延时超时限 →
  504（`retry_timeout`），名额在发起重试时已扣、超时不退回。
- 并发 8 个慢首发 200 全部并行成功（约 0.4s，远小于串行 2.4s），正确补 2 名额。

## 待补事项

- 名额与脚本目前保存在进程内存，重启即丢失；如需多副本部署应迁到 Redis 等共享存储。
- 生产化需换 WSGI Server（gunicorn/uwsgi），Flask 内置服务器仅适合演示。
- 重试仅一次、无退避抖动；若未来允许多次重试，需要再定义每查询重试上限与退避策略。
- 上游脚本为单序列（所有调用共享序号），尚未支持按 query 维度编排。
- 未加鉴权/CORS 管控，管理接口仅适用于本地试验环境。
