# 网关 5xx 查询额度看板

网关故障排查场景：值班员需要知道**一轮排查还能跑多少查询**。本项目用 Flask + 内置
SQLite 实现一个网页看板，对网关访问日志做两类路由查询——**5xx 总数（汇总）**和
**最近的 5xx 请求（明细）**——并按 SQLite 固定步长进度回调精确扣费、控制额度。

## 核心机制

1. **额度模型**
   - 整轮额度：一轮排查内所有报表共享的总上限。
   - 单份报表额度：每一份报表独立的上限。
   - 多份报表可在同一轮内**并发运行**（后台线程，各持独立读连接）。
2. **扣费方式（关键）**
   - 每条查询在独立 SQLite 连接上通过 `Connection.set_progress_handler(cb, step)`
     注册进度回调，`step` 为固定 VM 指令步长（默认 100，见 `SQLITE_PROGRESS_STEP`）。
   - SQLite 每执行 `step` 条指令回调一次，**每次回调扣 1 份额度**；汇总查询和
     明细查询都计费。
   - 回调内先做判定：**下一次扣费若会超出单份上限或整轮上限中的任意一个**，立即
     抛出 `QuotaExceeded` 并让回调返回 1，SQLite 随即以 `OperationalError('interrupted')`
     中断当前查询。
   - **已扣额度保留、不退费**；中断只影响该报表，其余报表继续使用轮次余量。
3. **出报表条件**：汇总（5xx 总数）与明细（最近 5xx）**两阶段都完成**才标记
   `completed` 并落库报表内容；任一阶段中断则标记 `interrupted`，页面不展示报表
   内容，只展示实扣额度、耗时与中断原因。
4. **并发安全**：所有额度表写入经单一 writer 连接 + 线程锁串行化；访问日志走 WAL
   模式，多个报表扫描线程与写线程互不阻塞。`access_log.status` 刻意不建索引，保证
   全表扫描稳定产生进度回调（建索引会让扫描几乎不触发回调，扣费机制失效）。

## 页面功能

- 设置整轮 / 单份报表额度并开启新一轮（旧轮次自动封存，可随时回看）。
- 单份启动或一键**并发启动 3 份**报表；运行中页面每 0.7s 自动轮询刷新。
- 显示本轮余量、已扣额度、余量进度条。
- 每份报表显示：状态、**实扣额度**、**耗时(ms)**、5xx 总数、明细行数、
  **中断原因**（达到单份上限 / 达到整轮上限）。
- 完成的报表可进入详情页查看 50 条最近 5xx 明细；中断报表提示"不产出报表"。

## 目录结构

```
app/
  __init__.py      Flask 应用工厂（初始化 DB、种子数据、默认轮次）
  config.py        环境变量配置（DB 路径、回调步长、默认额度等）
  database.py      schema、WAL 连接、30 万行演示访问日志种子
  quota.py         QuotaManager：轮次/报表生命周期、回调扣费、双上限判定
  runner.py        ReportRunner：后台线程执行汇总+明细两阶段查询
  routes.py        页面路由与 JSON 轮询 API
  templates/       base / index / round / report 四个中文页面
scripts/
  seed_db.py       独立种子脚本（容器 entrypoint 调用，幂等）
  selftest.py      端到端自测（8 个用例，真实线程 + 真实 SQLite）
Dockerfile
docker-compose.yml
gunicorn.conf.py   1 worker × 8 threads（额度状态为进程内加锁模型）
entrypoint.sh
wsgi.py
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据持久化在命名卷 `gateway-data`（容器内 `/data/gateway.db`）。首次启动自动
建表并写入 30 万行演示日志（约 5% 为 5xx）。环境变量可调回调步长、种子行数、
明细条数与默认额度，见 `docker-compose.yml`。

## 本地运行（无 Docker 时）

```bash
pip install -r requirements.txt
export APP_DB_PATH=./data/gateway.db
python scripts/seed_db.py 300000
gunicorn --config gunicorn.conf.py wsgi:app
# 或开发模式：python wsgi.py
```

## 自测

```bash
PYTHONPATH=. python scripts/selftest.py
```

覆盖：种子数据与 5xx 真值、页面/API 渲染、正常报表两阶段齐备才完成、单份上限
中断且已扣保留、整轮上限中断与余量复用、4 份并发共享轮次额度且扣费守恒、
双上限直接判定、表单校验。

## 实测参考值（30 万行，步长 100 指令）

| 查询 | 进度回调次数（=扣费） |
|---|---|
| 5xx 总数（全表扫描汇总） | ≈ 9450 |
| 最近 5xx 明细（LIMIT 50） | ≈ 35 |
| 一份完整报表合计 | ≈ 9485 |

因此默认演示额度：整轮 20000、单份 8000。把单份额度调到 3000 以下可稳定观察
单份上限中断；整轮调到 10000 以下并并发多份可观察整轮上限竞争中断。
