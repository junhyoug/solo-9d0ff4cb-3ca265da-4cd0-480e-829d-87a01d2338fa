# 网关 5xx 查询额度看板

网关故障排查场景：值班员需要知道**一轮排查还能跑多少查询**。本项目用 Flask + 内置
SQLite 实现一个网页看板，对网关访问日志做两类路由查询——**5xx 总数（汇总）**和
**最近的 5xx 请求（明细）**——并按 SQLite 固定步长进度回调精确扣费、控制额度。

> 本期关键能力：网关向**原 SQLite 库**补写访问日志、且写事务长期不提交时，
> 看板仍可从网页启动报表、照常扣费并保存结果；两份查询以**开查时已提交的快照**
> 为准；旧数据卷升级后**按原编号**回查轮次/报表/实扣额度，升级中断可重启重试，
> 升级后的新报表与扣费重启后仍可查。

## 架构：两个 SQLite 库，一个数据卷

| 库 | 默认路径 | 归属 | 内容 | 看板的访问方式 |
|---|---|---|---|---|
| 日志库（原库） | `/data/gateway.db`（`APP_DB_PATH`） | 网关 | `access_log`（30 万行演示日志，5% 为 5xx）；旧版本还含额度表 | 报表线程**只读快照扫描**；启动时仅在表缺失时建表，表已存在则**不写该库** |
| 状态库（新） | `/data/dashboard.db`（`APP_STATE_DB_PATH`，缺省为日志库同目录 `dashboard.db`） | 看板 | `round_quota` / `report_run` / `report_payload` / `migration_state` / `migration_checkpoint` | 单一 writer 连接 + 线程锁串行化全部额度写入 |

为什么必须拆库：实测（SQLite 3.40，WAL）表明，一个连接在日志库上持有未提交的
写事务（`BEGIN` + 批量 `INSERT`）时，**同一库的第二个写连接会在 `busy_timeout`
后报 `database is locked`**；而读连接不受影响，仍能读到最后已提交快照。旧架构把
额度账写在 `gateway.db` 里，每次进度回调都要在同一库 `UPDATE+COMMIT`，网关持锁
补写时扣费/落库会被阻塞。拆库后，日志库的写锁与状态库的扣费写入互不相关；
WAL 下报表读线程与状态 writer 也互不阻塞。

## 核心机制

1. **额度模型**
   - 整轮额度：一轮排查内所有报表共享的总上限。
   - 单份报表额度：每一份报表独立的上限。
   - 多份报表可在同一轮内**并发运行**（后台线程，各持独立读连接）。
2. **扣费方式（关键）**
   - 每条查询在独立连接上通过 `Connection.set_progress_handler(cb, step)`
     注册进度回调，`step` 为固定 VM 指令步长（默认 100，见 `SQLITE_PROGRESS_STEP`）。
   - SQLite 每执行 `step` 条指令回调一次，**每次回调扣 1 份额度**；汇总查询和
     明细查询都计费。扣费走状态库。
   - 回调内先做判定：**下一次扣费若会超出单份上限或整轮上限中的任意一个**，立即
     抛出 `QuotaExceeded` 并让回调返回 1，SQLite 随即以
     `OperationalError('interrupted')` 中断当前查询；中断原因取回调捕获的确切上限。
   - **已扣额度保留、不退费**；中断只影响该报表，其余报表继续使用轮次余量。
3. **快照一致性（两次查询之间提交日志）**
   - 报表扫描连接以 `isolation_level=None` 打开，并在两阶段前显式 `BEGIN`，
     直到明细取回后才 `COMMIT`。WAL 读事务在首次读时固定快照，因此**汇总与明细
     都以开查瞬间已提交的日志为准**；查询期间（含两阶段之间）网关提交的补写对
     本报表不可见，只被之后新开的报表看到。
4. **出报表条件**：汇总与明细**两阶段都完成**才标记 `completed` 并落库报表内容
   （含 `snapshot_at`）；任一阶段中断则标记 `interrupted`，页面不展示报表内容，
   只展示实扣额度、耗时与中断原因。
5. **并发安全**：状态库所有写入经单一 writer 连接 + `threading.RLock` 串行化；
   日志库连接设 `PRAGMA query_only=ON`，看板物理上不会改写网关日志。
   `access_log.status` 刻意不建索引，保证全表扫描稳定产生进度回调。
6. **重启对账**：应用启动时把上次进程遗留的 `running` 报表（进程被 kill/重启）
   统一置为 `interrupted`（原因注明服务重启、已扣保留），避免页面永远显示“运行中”。

## 旧数据卷升级（原编号保留、中断可重试）

`app/migrate.py` 在应用启动时（以及容器 entrypoint 中 `scripts/upgrade_volume.py`）
执行：

1. 只读探测 `APP_DB_PATH` 中是否存在旧版额度表
   （`round_quota` / `report_run` / `report_payload`）。
2. 在状态库建立新 schema 与 `migration_state`（单行标记
   `running|done|skipped`、尝试次数、各表复制计数）和 `migration_checkpoint`
   （每张表一个检查点）。
3. 逐表复制，**显式插入原 `id`**，并对齐 `sqlite_sequence`——轮次/报表编号与
   实扣额度原样保留（如随仓库提供的旧卷：轮次 #1–#6、报表 #1–#8、
   明细 payload 属于 #7/#8）。
4. 每张表的数据行与该表检查点在**同一个事务**提交：任何时刻被杀，要么整表完成
   （含检查点），要么整表回滚；重启后看到 `running` 标记即续跑——已检查点的表
   跳过，未完成的表幂等重拷，最后补 `done` 标记。重复执行是纯 no-op。
5. 旧库**只读、不修改、不删除**；升级后网关仍继续写原 `gateway.db`。

页面顶部在成功导入历史时显示升级横幅；新增 **轮次归档**（`/rounds`，导航栏入口）
列出全部轮次（含报表数/完成数/已扣/余量），可按原编号进入
`/rounds/<id>/reports` 与 `/reports/<id>` 回查。API：`/api/rounds`、`/api/migration`。

## 页面功能

- 设置整轮 / 单份报表额度并开启新一轮（旧轮次自动封存，归档可回看）。
- 单份启动或一键**并发启动 3 份**；运行中页面每 0.7s 自动轮询刷新。
- 显示本轮余量、已扣额度、余量进度条、进行中任务数。
- 每份报表显示：状态、**实扣额度**、**耗时(ms)**、5xx 总数、明细行数、
  开查快照时间、**中断原因**（单份上限 / 整轮上限）。
- 完成的报表可进入详情页查看 50 条最近 5xx 明细；中断报表提示“不产出报表”。
- 轮次归档页按原编号回查所有历史轮次与报表。

## 目录结构

```
app/
  __init__.py      应用工厂：日志库初始化/种子、状态库初始化、升级、重启对账、默认轮次
  config.py         环境变量配置（APP_DB_PATH / APP_STATE_DB_PATH、步长、额度等）
  database.py      两套 schema、日志只读快照连接、状态 writer 连接、种子数据
  migrate.py       旧卷升级：检查点、原编号复制、中断续跑、升级标记
  quota.py         QuotaManager：轮次/报表生命周期、回调扣费、双上限判定、payload、对账
  runner.py        ReportRunner：显式快照事务执行汇总+明细、阶段钩子、结果落库
  routes.py        页面路由、轮次归档、JSON 轮询/归档/升级 API
  templates/       base / index / rounds / round / report 五个中文页面
scripts/
  seed_db.py               独立种子脚本（entrypoint 调用，幂等）
  upgrade_volume.py        旧卷升级 CLI（可重复执行；失败非零退出供重启重试）
  gateway_backfill_sim.py  网关补写+持锁模拟器（自测/演示“未提交写事务”场景）
  selftest.py              端到端自测（12 个用例，真实线程 + 真实 SQLite）
Dockerfile / docker-compose.yml / gunicorn.conf.py / entrypoint.sh / wsgi.py
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

默认把仓库内的 `./data`（即随附的旧数据卷 `gateway.db`，含 6 轮/8 报表历史）
**绑定挂载到 `/data`**：首次启动 entrypoint 先跑 `upgrade_volume.py` 把历史按原
编号迁入 `/data/dashboard.db`，再幂等种子检查，然后启动 gunicorn（1 worker ×
8 threads，额度状态为进程内加锁模型）。打开页面即可看到升级横幅、轮次 #6 与
报表 #8（实扣 9485、5xx 总数 15000、明细 50 条）。

想使用命名卷（全新部署、自动播种 30 万行）：

```bash
GATEWAY_DATA_DIR=gateway-data docker compose up --build
```

数据都在持久化卷/目录中；容器重启或升级中断后 `restart: unless-stopped` 会重新
执行 entrypoint，升级自动续跑。

## 本地运行（无 Docker 时）

```bash
pip install -r requirements.txt
export APP_DB_PATH=./data/gateway.db
export APP_STATE_DB_PATH=./data/dashboard.db   # 可省略，默认日志库同目录
python scripts/upgrade_volume.py "$APP_DB_PATH" "$APP_STATE_DB_PATH"
python scripts/seed_db.py 300000
gunicorn --config gunicorn.conf.py wsgi:app
# 或开发模式：python wsgi.py
```

## 模拟网关持锁补写（配合网页试跑）

```bash
# 另开终端：向原库插入 5000 条 5xx，事务保持未提交 240 秒后回滚（不污染数据）
python scripts/gateway_backfill_sim.py --rows 5000 --hold 240
# 期间在网页点击“启动一份报表”，或：
curl -X POST http://localhost:8000/reports/run
```

也可 `--commit --hold 0` 立即提交补写，随后新开的报表会看到新增的 5xx。

## 自测

```bash
PYTHONPATH=. python scripts/selftest.py
```

12 个用例覆盖：种子与 5xx 真值、页面/API/归档渲染、正常报表两阶段齐备才完成、
单份上限中断且已扣保留、整轮上限中断与余量复用、4 份并发共享轮次且扣费守恒、
双上限直接判定、表单校验，以及本期三个必测场景：

- `test_09` **持锁出报**：模拟网关在原库持有未提交批量写事务，同时经直接启动与
  真实 `POST /reports/run` 各跑一份报表——均完成，汇总只含已提交计数，扣费与
  payload 落状态库，轮次扣费守恒；锁释放回滚后原库计数不变。
- `test_10` **两次查询之间提交日志**：用阶段钩子在汇总完成后、明细开始前提交
  200 条新 5xx；运行中的报表两阶段都保持旧快照（总数/明细 id 均不含新行），
  随后新开的报表看到 `c0+200` 且明细含新 id。
- `MigrationUpgradeTests` **升级中断与重启**：构造旧版单文件卷（2 轮/3 报表/
  1 payload），在 `report_run` 阶段后注入中断 → 标记 `running` + 检查点部分存在；
  重跑升级续跑完成且原 id/实扣/payload 全保留、自增序列对齐；随后用同一持久化
  状态库第二次 `create_app` 模拟重启，旧历史与升级后新报表（编号接续为 #4）的
  状态/扣费/payload 均在，遗留 `running` 行（#5，charged=123）被对账为中断。

## 实测结果（本次交付环境）

- 自测：`PYTHONPATH=. python scripts/selftest.py` → **Ran 12 tests … OK**
  （约 6 秒，6 万行测试库，真实线程与 SQLite 3.40）。
- 真实旧卷升级：对随附 `data/gateway.db`（300000 行 / 15000 个 5xx；
  6 轮、8 报表、2 payload）执行 `scripts/upgrade_volume.py` →
  `round_quota 6 / report_run 8 / report_payload 2` 全部复制，原编号与实扣
  （如 #1=6656、#2=6666、#3=6678、#4=3000、#5/#6=500、#7/#8=9485）一致；
  生成 `data/dashboard.db`。
- 以容器同款 gunicorn 配置（1 worker × 8 threads）本地起服务对该卷试跑：
  - 历史页面 `/`、`/rounds`、`/rounds/1/reports`、`/reports/1`、`/reports/7`、
    `/reports/8` 全部 200；`/reports/8` 渲染 50 条明细；升级横幅与
    `/api/migration`、`/api/rounds` 数据正确。
  - **持锁出报**：模拟器持有 5000 条未提交 5xx（已提交真值仍 15000）时，
    `POST /reports/run` 产生报表 #9：进度回调扣费 98→4999→**9485**，
    2094ms 完成，`summary_5xx=15000`，明细 50 行 id 区间 299001–299905
    （未提交行 id 300001+ 被排除），payload 已保存，日志无 `database is locked`。
  - **同轮并发**：锁仍持有期间并发 3 个 POST → 报表 #10/#11/#12 全部完成，
    各扣 **9485**、汇总 15000；轮次 #6 已扣精确为 5×9485=**47425**。
  - **重启持久**：SIGTERM 停服（模拟器随后回滚），在新模拟器持 8000 条未提交
    行的情况下重启 gunicorn——启动无锁错误；#8–#12 全部可查；重启后再启动
    报表 #13，轮次余量仅 2575，回调在扣满 2575 后被整轮上限中断
    （`达到整轮额度上限（50000），中断该报表`，页面提示已扣 2575 保留），
    双上限在新进程照常生效。
  - 试跑结束后已把 `data/dashboard.db` 重置为“仅迁移历史”的干净升级产物
    （6/8/2，活动轮 #6 已扣 9485、余量 40515，下一报表编号 #9）；模拟器的
    未提交数据均回滚，`gateway.db` 保持 300000/15000。

## 实测参考值（30 万行，步长 100，状态库拆出后）

| 查询 | 进度回调次数（=扣费） |
|---|---|
| 5xx 总数（全表扫描汇总） | ≈ 9450 |
| 最近 5xx 明细（LIMIT 50） | ≈ 35 |
| 一份完整报表合计 | ≈ 9485（本次真实试跑 #8/#9/#10–#12 均为 9485） |

默认演示额度：整轮 20000、单份 8000。把单份额度调到 3000 以下可稳定观察单份
上限中断；整轮调到 10000 以下并并发多份可观察整轮上限竞争中断。

## 余项 / 环境说明

- 本交付沙箱内**没有 Docker 守护进程**（无 docker/podman、无 user namespace、
  非 root），因此未能在此环境实际执行 `docker compose up --build`；已用
  `docker-compose.yml` YAML 解析校验、`entrypoint.sh -n` 语法检查、Dockerfile
  依赖（Flask 3.0.3 / gunicorn 22.0.0）实际安装，并以**容器内完全相同的
  gunicorn 配置与入口命令**在本地对真实旧卷完成上述网页试跑。Compose 路径在
  具备 Docker 的环境中可直接按上文命令复现。
- `scripts/gateway_backfill_sim.py` 是网关补写的**模拟器**；真实网关只需保证对
  同一 `gateway.db` 的写事务行为符合 SQLite/WAL 语义（长事务未提交不阻塞读、
  但会阻塞同库写）——拆库后看板不再与该写锁竞争。
- 额度状态为单进程加锁模型，compose 固定 `workers=1`；如需多副本/多 worker，
  需把扣费计数改为状态库原子 `UPDATE ... SET charged=charged+?` 并以库级
  事务判定上限（当前架构下状态库已独立，演进成本低）。
- 页面密钥仍为本地演示固定值；生产部署请经环境变量注入 `SECRET_KEY` 并自行
  加反向代理/认证。
