# TSStore —— 无外部数据库的本地时序存储 API

面向监控网关补录/延迟指标场景的**纯本地**时序存储：零第三方依赖（Python 3.11+ 标准库），
不依赖任何外部数据库；提供原子批写、标签归一身份、序号墓碑（`=` / `!=` + 毫秒闭区间）、
MVCC 只读快照、硬链接钉盘、非阻塞刷盘压实，以及可重复的异常盘面恢复。

- 服务：`python -m tsstore.cli serve` 或 `docker compose up -d`
- 默认监听：`http://0.0.0.0:8080`（可用 `TSSTORE_PORT` / `--port` 改）
- 默认数据目录：`./data`（容器内 `/data`，由 compose 命名卷持久化）

---

## 1. 需求与实现对照

| 题目要求 | 实现位置 / 行为 |
| --- | --- |
| 序列由指标名 + 去空值归一标签集唯一标识 | `tsstore/model.py`：键值 trim、`None`/空串/纯空白标签丢弃、按 key 排序后 SHA1 派生 16B UID，与 JSON 键序无关 |
| 单批原子写多条样本 | 一个写批 = 一个 WAL 事务（BEGIN + 若干 SAMPLE + COMMIT，单帧组一次追加并 fsync）；恢复只重放带 COMMIT 的事务 |
| 同序列同毫秒同值幂等 | 对当前可见值做内容裁决：同值视为幂等跳过，不产生新版本、不分配序号 |
| 同序列同毫秒异值与当前可见值冲突 → 整批拒收且不升序号 | `Engine.write_samples`：所有校验通过后才分配 `seq/tx_id`、才写 WAL；冲突抛 `409 value_conflict`，`next_seq` 不变，批内其它样本也不落 |
| 按 `=`、`!=` 标签条件 + 闭区间写带序号墓碑 | `POST /api/v1/tombstones`；`matchers:[{key,op,value}]`，另支持 `labels`(=) 与 `labels_ne`(!=) 简写；`from/to` 闭区间（含端点） |
| 墓碑只屏蔽更早序号命中点 | 每个写事务/墓碑共享全局单调 `seq`；判定 `point.seq < tomb.seq` 才屏蔽 |
| 旧快照仍读原值 | 快照固定 `boundary_seq=s`，查询只纳入 `seq<=s` 的点与墓碑；创建于墓碑之前的快照永远看到旧值 |
| 墓碑后同毫秒补写新值可见且不与被删值冲突 | 冲突裁决只认**当前可见值**：旧点被墓碑屏蔽后该毫秒无可见值，补写获得更高 `seq`，越过墓碑序号守卫，直接可见 |
| 开关只读快照 | `POST/GET/DELETE /api/v1/snapshots[/{id}]`；快照是只读边界 + 段文件硬链接 pin |
| 按标签与区间查有序样本和存活序列 | `POST /api/v1/query`（或 `GET /api/v1/series`）：样本按 `(ts, metric, labels)` 排序，返回 `samples` 与 `series`（区间内有可见样本的存活序列及计数/首末时间）。**带 `limit` 走索引化短路路径**：每序列维护升序毫秒时间轴（`bisect` 定位闭区间），明细用跨序列 k 路归并直接取前 N 条，不再物化/全量排序整个区间；`series` 统计在“边界可见性位掩码”上做位运算 |
| 限界查询的 MVCC 边界加速 | 每个 `boundary_seq`（head 或快照 seq）缓存一份“序列时间轴下标 → 可见位”的紧凑 bigint 掩码（5 万位 ≈ 6.7 KiB/序列）；快照创建时预建其边界掩码，查询时区间计数/首末用 `bit_count`/位运算在 C 层完成，跨网关明细归并用同一掩码判可见。时间轴插入新毫秒或新增序列时作废全部掩码并按当前轴惰性重建，位置永不错位 |
| 建快照占盘不随未变段增长 | 建快照先把活动 WAL **改名轮转**为不可变段（移动不复制），再对当前 `segments/*.dat` 逐个 `os.link` 硬链接到 `snapshots/<id>/pin/`；只增加目录项/引用，不复制数据块，快照钉住的段集固定，后续新段不进入快照 |
| 刷盘压实不挡并发读写 | 压实先在状态锁内复制不可变状态引用，临时段写入/`fsync`/原子改名均在锁外；独立 `_compact_lock` 只串行化压实彼此；HTTP 为线程化服务器，写提交仍串行保证序号 |
| 仅当墓碑不晚于最早在用快照才物理清旧点、剔除空序列 | 压实闸门：`tomb.seq <= min(open_snapshot.seq)`（无快照时全部放行）才把该墓碑屏蔽的旧版本从检查点剔除；无保留点的序列从检查点目录剔除 |
| 关快照再压实后删退位段 | 压实产出新 `cp-*.dat` 后，旧段仅当**不被任何快照清单/pin 硬链接引用**才删除；快照在则保留为 `kept_pinned_segments`；`DELETE` 快照删除 pin 目录，再次 `POST /compact` 即删除退位段（含上一代检查点） |
| 内置交错未提交/乱序提交/WAL 尾截断/压实临时段的可重复异常盘面 | `python -m tsstore.cli fixture --out DIR`（固定种子与字节布局，附 `FIXTURE.json` 期望清单） |
| 恢复报截断偏移与丢弃事务、清残件、保留已提交样本与墓碑、重复恢复一致 | `python -m tsstore.cli recover --data-dir DIR [--json]`；`meta/recovery-report.json`；截断到首个坏帧偏移、删除 `*.tmp/*.part/tmp-*` 与 `segments/tmp/` 内容、按 tx 重组、按 seq 排序重放 |
| Docker Compose 启动 | 仓库根 `Dockerfile` + `docker-compose.yml`，`docker compose up -d` 即起服务 |

---

## 2. 快速开始

### 2.1 直接用 Python（无需安装任何依赖，Python ≥ 3.11）

```bash
# 启动服务（默认数据目录 ./data，端口 8080）
python3 -m tsstore.cli serve --data-dir ./data --host 0.0.0.0 --port 8080

# 或用环境变量
TSSTORE_DATA_DIR=/data TSSTORE_PORT=8080 python3 -m tsstore.cli serve
```

### 2.2 Docker Compose

```bash
docker compose up -d --build
curl -s http://127.0.0.1:8080/healthz
docker compose logs -f tsstore
docker compose down          # 数据保留在命名卷 tsstore-data
```

可选的异常盘面演练 profile：

```bash
docker compose --profile tools run --rm fixture           # 生成异常盘面到卷 tsstore-fixture
docker compose --profile tools run --rm recover-fixture    # 恢复并打印 JSON 报告
```

---

## 3. HTTP API

所有请求/响应均为 JSON（`Content-Type: application/json`）。错误响应形如
`{"error": "value_conflict", "message": "...", "details": {...}}`，状态码：
`400` 参数错误、`404` 快照/路径不存在、`409` 同毫秒值冲突。

### 3.1 健康与元信息

```bash
GET /healthz
GET /                       # 端点清单
GET /api/v1/stats           # 序号、序列/版本/墓碑/快照计数、段文件与盘占用、最近恢复报告
GET /api/v1/recovery-report
```

### 3.2 单批原子写

`POST /api/v1/write`

```json
{
  "samples": [
    {"metric": "gw.latency",
     "labels": {"gateway": "g1", "route": "/api/x", "debug": ""},
     "ts": 1700000000000, "value": 12.5},
    {"metric": "gw.latency",
     "labels": {"gateway": "g2"},
     "ts": 1700000000000, "value": 8.0}
  ]
}
```

成功：

```json
{"ok": true, "accepted": 2, "duplicates": 0, "idempotent": false,
 "tx_id": 7, "seq": 3, "head_seq": 3}
```

- 标签中的空值（`""`/`null`/纯空白）自动剔除；键顺序无关。
- 重复提交相同内容：`accepted=0, idempotent=true, seq=null`，序号不增。
- 冲突（同序列同毫秒、对当前可见值异值）返回 `409`，`details.conflicts` 给出每处冲突，
  `details.seq_bumped=false`，整批不生效。

也接受单样本简写：请求体直接放 `{metric,labels,ts,value}`；`PUT /api/v1/write` 同为写别名。

### 3.3 写序号墓碑（标签条件 + 闭区间）

`POST /api/v1/tombstones`

```json
{
  "metric": "gw.latency",
  "matchers": [
    {"key": "gateway", "op": "=",  "value": "g1"},
    {"key": "env",     "op": "!=", "value": "prod"}
  ],
  "labels": {"route": "/api/x"},
  "labels_ne": {"host": "old"},
  "from": 1700000000000,
  "to":   1700000005000
}
```

- `op` 仅支持 `=`/`==` 与 `!=`/`ne`；多个条件 AND；`metric` 可选；
  `labels` 等价于若干 `=`，`labels_ne` 等价于若干 `!=`。
- `!=` 对缺失标签成立（缺失按空串处理），与常见标签选择器语义一致。
- `from`/`to` 均为毫秒且**闭区间**（端点命中）；均可省略表示无限端。
- 响应含墓碑 `id="T<seq>"`、`seq`、`matched_versions`（命中的全部历史版本数）、
  `visible_hidden`（本次新屏蔽的当前可见点数）。

### 3.4 查询有序样本与存活序列

`POST /api/v1/query`

```json
{
  "metric": "gw.latency",
  "matchers": [{"key": "gateway", "op": "=", "value": "g1"}],
  "labels": {"env": "prod"},
  "from": 1700000000000,
  "to":   1700000010000,
  "snapshot_id": "snap-xxxxxxxxxxxx",
  "order": "asc",
  "limit": 1000
}
```

响应：

```json
{
  "ok": true, "head_seq": 9, "boundary_seq": 9,
  "range": {"from": 1700000000000, "to": 1700000010000, "closed": true},
  "count": 3,
  "samples": [
    {"metric": "gw.latency", "labels": {"env": "prod", "gateway": "g1"},
     "series_id": "895ca6488956c95ec63594b87f5268b7",
     "ts": 1700000000000, "value": 12.5, "seq": 3}
  ],
  "series": [
    {"series_id": "...", "metric": "gw.latency",
     "labels": {"env": "prod", "gateway": "g1"},
     "visible_samples": 3, "first_ts": "...", "last_ts": "..."}
  ],
  "alive_series": 1
}
```

- 不传 `snapshot_id` 查当前头视图（墓碑已生效）；传入则读该快照边界视图。
- `GET /api/v1/series?metric=...&from=...&to=...&snapshot_id=...&labels=<URL编码JSON>`
  提供等价的 GET 形式（`labels`/`labels_ne`/`matchers` 为 JSON 字符串）。
- `limit` 为正整数；不传则返回区间内全部可见样本（仍按全局序归并输出）。
  带 `limit` 的查询只对“前 N 条候选”做版本裁决与字典构造；`series` 的
  `visible_samples/first_ts/last_ts` 始终按同一 `boundary_seq` 覆盖**整个**
  请求闭区间统计，与被截断的 `samples` 无关。

### 3.5 快照开关

```bash
POST   /api/v1/snapshots          # 可选 {"name": "..."} -> {id, seq, pinned_files, ...}
GET    /api/v1/snapshots          # 列表
GET    /api/v1/snapshots/<id>     # 详情
DELETE /api/v1/snapshots/<id>     # 关闭：删除清单与 pin 硬链接目录
```

快照创建时会轮转 WAL 并硬链接全部当前不可变段；快照 `seq` 即其只读视图边界。
快照清单持久化在 `snapshots/<id>/snapshot.json`，服务重启后仍可按 id 查询
（压实闸门保证所需旧版本要么仍在检查点中、要么已被所有快照边界包含的墓碑逻辑屏蔽）。

### 3.6 刷盘 / 压实

```bash
POST /api/v1/flush    # 仅把活动 WAL 轮转成 segments/seg-*.dat，不裁剪
POST /api/v1/compact  # 压实：写 segments/cp-*.dat 检查点（临时段 -> 原子改名），
                      # 按闸门物理清旧点/剔空序列，删除无 pin 的退位段
```

压实响应字段：`checkpoint`、`seq`、`oldest_snapshot_seq`、`pruned_versions`、
`removed_empty_series`、`checkpoint_series/points/tombstones`、
`deleted_segments`、`kept_pinned_segments`、`wal_truncated`、
`concurrent_commit_during_compaction`。

典型“先快照、后删除、再压实”的物理清理时序（测试 `test_compaction_gate_and_segment_retirement`）：

1. 写 `v1@t`（seq1）→ 开快照 S（seq1，pin `seg-000001`）；
2. 写墓碑 T（seq2，命中该点）；
3. 第一次 `compact`：`T.seq(2) <= S.seq(1)` 不成立 → `pruned_versions=0`，
   `seg-000001` 出现在 `kept_pinned_segments`，旧段保留；S 查询仍读 `v1`；
4. `DELETE /snapshots/S`；
5. 第二次 `compact`：无在用快照 → 物理剔除旧版本与空序列，
   `deleted_segments` 包含 `seg-000001` 与上一代 `cp-*`。

---

## 4. 磁盘布局与崩溃恢复

```
<data-dir>/
  lock                         # fcntl 排他锁，防止双进程同盘
  meta/
    state.json                 # next_seq / next_tx_id / file_gen（日志为准，启动对账）
    recovery-report.json       # 最近一次恢复报告（公开字段）
    state.json.tmp             # 半写 meta 残件（恢复清理）
  wal/
    wal.log                    # 活动事务帧流（BEGIN/SAMPLE/TOMBSTONE/COMMIT，CRC32）
  segments/
    seg-000001-<uuid>.dat      # 由 WAL 改名轮转的不可变事务段
    cp-000002-<uuid>.dat       # 压实检查点（CP_BEGIN/SERIES/POINT/TOMB/END）
    tmp/
      compact-<uuid>.dat.tmp   # 压实临时段（崩溃残件，恢复清理）
    compact-residual-*.tmp     # 其它 *.tmp / *.part / tmp-* 残件
  snapshots/<snap-id>/
    snapshot.json              # {id, seq, files:[...]}
    pin/<segment-basename>     # 指向 segments 内文件的硬链接
```

帧格式：`MAGIC "TS1F" | LEN u32 | TYPE u8 | PAYLOAD | CRC32 u32`（CRC 覆盖类型+载荷）。
扫描器在短头/坏魔数/畸形长度/帧截断/CRC 不符处给出**截断偏移**（即良好前缀长度），
恢复时把 WAL 截断到该偏移；事务按 `tx_id` 重组，交错记录互不干扰；
只有出现 `COMMIT` 的事务被接受；`COMMIT` 携带的 `seq` 允许文件内乱序，
装载时一律按 `seq` 升序重放。

### 4.1 内置异常盘面（可重复）

仓库自带一份生成好的原始异常盘面 `fixtures/abnormal-disk/`（说明见
`fixtures/README.md`，含 `FIXTURE.json` 期望清单）；也可用命令重新生成：

```bash
# 生成（固定内容；加 --force 覆盖非空目录）
python3 -m tsstore.cli fixture --out ./fixture-disk
# 恢复（人类可读报告；--json 输出完整机器报告）
python3 -m tsstore.cli recover --data-dir ./fixture-disk --json
# 直接打开恢复后的盘面查看状态
python3 -m tsstore.cli state --data-dir ./fixture-disk
# 或对恢复后的目录启动服务验证
python3 -m tsstore.cli serve --data-dir ./fixture-disk --port 8081
```

夹具包含的异常与确定性期望（详见生成目录下 `FIXTURE.json`）：

- WAL 尾半写 SAMPLE 帧 + 杂散字节：截断偏移 `1337`，截除 51 字节；
- 交错未提交事务 `tx=10`（2 条记录）与 `tx=21`（1 条记录），以及尾截断的 `tx=20`；
  恢复报告丢弃事务 `{10,20,21}`（脏值 999/888/777/42 永不可见）；
- 乱序提交：WAL 内 commit seq 顺序为 `1,2,4,3`（`tx=12` 的墓碑 seq=3 晚于 `tx=11` seq=4），
  恢复按 seq 排序，墓碑语义正确；
- 压实残件 3 个：`segments/tmp/compact-deadbeef.dat.tmp`、
  `segments/compact-residual-000002.tmp`、`meta/state.json.tmp`；
- 合法已封段 `segments/seg-000001-fixture.dat`（seq=6 样本、seq=7 墓碑）须合并保留；
- 恢复后头视图恰好 6 条可见样本、3 个存活序列；`next_seq=8`；
- 再跑一次 `recover`：不再截断/清残，丢弃与保留集合完全一致（重复恢复一致）。

---

## 5. 测试与自检

```bash
# 单元/集成测试（19 个用例，含 HTTP、并发压实、夹具恢复、重启一致性、
# 限界查询索引/随机差分/并发删除补写）
python3 -m unittest discover -s tests -v

# 子进程级端到端冒烟（真实 CLI 服务 + HTTP 全场景 + 夹具恢复后起服务）
python3 scripts/e2e_smoke.py

# 一键全部
bash scripts/run_tests.sh
```

测试覆盖：标签归一/身份、批原子性、幂等与冲突不升序号、墓碑序号守卫与同毫秒补写、
`=`/`!=` 与闭区间边界、快照隔离、压实闸门与退位段删除、检查点+快照跨重启、
8 写线程 + 3 读线程 + 并发压实、夹具恢复两次一致性、HTTP 全流程与错误码，
以及 4 网关 × 毫秒网格 × 32 次校正快照的限界查询次序/series 统计、
掩码下标对齐回归、随机 MVCC 差分（新索引路径 vs 暴力参考实现）与并发区间删除/补写。

### 5.1 限界查询性能/内存闸门（题目场景复现）

`scripts/bench_gate.py` 以**真实子进程 + HTTP** 复现值班场景（4 网关每毫秒 1 点、
32 个点逐个“建快照→精确墓碑→同毫秒补写”、33 个起点各异且覆盖整段 3/4 的
闭区间、asc/desc 交替、`limit=10`），并自动校验题目给出的量化闸门：

```bash
# 同机分别跑 每台 5000 点 与 每台 50000 点，比较中位耗时倍率、
# 采样服务进程 /proc/<pid>/status VmRSS 的窗口增量，
# 并在 20 万点规模做 压实 -> SIGKILL 强停 -> 重启 的 33 组结果逐字节比对
python3 scripts/bench_gate.py --all --reps 9

# 单规模（可加 --keep-dir 保留盘面）
python3 scripts/bench_gate.py --n 50000 --reps 9
```

本机（8 核、Python 3.11、无第三方依赖）实测参考结果：

| 指标 | 每台 5000（2 万点） | 每台 50000（20 万点） | 闸门 |
| --- | --- | --- | --- |
| head `limit=10` 中位耗时（HTTP） | ≈ 0.8 ms | ≈ 0.85 ms（倍率 ≈ 1.1×） | ≤ 3× |
| 32 快照查询中位耗时（HTTP，288 样本） | ≈ 0.82 ms | ≈ 0.83 ms（倍率 ≈ 1.0×） | ≤ 3× |
| 首次建快照→查遍 32 快照的服务进程 RSS 增量 | ≈ 0.14 MiB | ≈ 0.10 MiB | ≤ 8 MiB |
| 压实 + SIGKILL + 重启后 33 组查询一致性 | 完全一致 | 完全一致 | 必须一致 |

另有开发用的进程内微基准 `scripts/bench_limit.py --n 50000 [--http]`
（输出 load/校正耗时、head/snapshot 分位延迟与 RSS）。

---

## 6. 设计边界与说明

- 面向网关本地单机规模（千~百万级样本、少量序列）；全量 MVCC 状态驻留内存，
  磁盘日志/检查点负责持久化与恢复；数值以 float64 存储。
- 不内置鉴权/多租户；绑定 `0.0.0.0` 时请在可信网络或前置网关后使用
  （compose 默认仅映射到宿主机 `${TSSTORE_PORT:-8080}`）。
- 进程内快照注册表在重启后由 `snapshots/<id>/snapshot.json` 重建；
  运行中服务通过 `flock` 保证同一数据目录只有一个写者进程。
