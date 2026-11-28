# 日志归档服务（双执行器 · 切段 gzip · 乱序/补做安全拼接）

一个 Flask 网页服务：上传一份日志，按 **64 KiB 固定切段**（最后一段可不足），
由**两个本地执行器线程并行 gzip 压缩，每段生成一个独立 gzip 成员**，
再按原段序拼接成单个 `.gz` 归档。支持在页面上**暂扣某段的完成回报、
让另一个执行器补做、再放行旧回报**；已接收的段不再派工，迟到结果不会
覆盖或重复写入。解压后与原日志逐字节一致。

## 目录结构

```
app/
  model.py      # 核心状态机：作业/段/执行器/暂扣/补做/拼接（不依赖 Flask）
  web.py        # Flask 路由：上传、状态 JSON、暂扣/补做/放行、下载
  templates/    # index.html（上传+作业列表）、job.html（实时监控+人工干预）
tests/
  test_e2e.py   # 6 组端到端实测（纯标准库 + Flask test client）
  live_smoke.py # 针对真实 HTTP 服务的冒烟脚本
Dockerfile
docker-compose.yml
requirements.txt
```

## 一键启动（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 容器内 gunicorn 单进程 + 多线程：两个执行器是**进程内线程**，
  必须共享同一进程内的作业状态，因此 worker 数固定为 1。
- 作业数据（切段、各 attempt 的 gzip 成员、最终归档）放在命名卷
  `archive-data`（容器内 `/data`），容器重启不丢。
- 健康检查：`GET /healthz`。上传上限默认 64 MiB，可用
  `MAX_UPLOAD_BYTES` 调整。

本地无 Docker 时的运行方式：

```bash
python3 -m venv --without-pip .venv && . .venv/bin/activate
# 若 venv 内没有 pip：python get-pip.py
pip install -r requirements.txt
DATA_DIR=./data python -m app.web        # 开发服务器
# 或生产方式：
gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 app.web:app
```

## 实现说明

### 1. 切段与压缩

- 上传后立即落盘并切成 `chunks/chunk_XXXXXX.raw`，前 N-1 段严格
  65536 字节，末段可不足；空文件记 0 段并直接产出空归档。
- 每个作业启动两个守护线程 `worker-0/1`，循环调用 `claim_work()` 领段，
  在**锁外**用 `gzip.GzipFile(mtime=0)` 把该段压成独立成员
  `parts/part_XXXXXX_aNNN.gz`（文件名带 attempt 号，天然隔离新旧结果）。

### 2. 派工、暂存上限（最多 2 段）

段状态机：`PENDING → RUNNING → DONE（暂存等前段）→ ASSEMBLED（已入归档）`。

`claim_work()` 的候选段必须满足：段号等于 `next_to_write`（挡住拼接的
头段），**或**当前暂存段数 `< 2`。因此：

- 乱序到达时，最多只有 2 个已接收段在暂存区等待；更远的段不会被提前派工；
- 暂存占满时，**头段始终可派**，空闲执行器可以补做挡住拼接的段，
  拼接不会被“暂存满 + 头段卡住”双向堵死。

### 3. attempt 版本号：迟到结果不覆盖、不重复写

- 每次派工分配全局单调递增的 `attempt_id`，回报
  `submit_report(idx, attempt, ...)` 时在锁内校验：
  - attempt 与当前不符 → 拒绝并删除迟到的成员文件（事件 `stale`）；
  - 段已是 `DONE/ASSEMBLED` → 拒绝重复回报（事件 `duplicate`）。
- `DONE/ASSEMBLED` 的段对暂扣/补做接口一律返回 409：**已接收的段不再派工**。
- 拼接只从 `next_to_write` 开始消费连续 `DONE` 段，按序 `append` 进
  `archive.gz` 并 `fsync`；任何迟到/丢弃路径都不触碰归档文件。

### 4. 暂扣 → 补做 → 放行旧回报

- `hold`：对该段“下一次回报”设占位卡。执行器回报时
  `park_report_if_held()` 把结果挂到暂扣区，段不进入 DONE，拼接被挡住。
- `redo`：当前 attempt 作废（旧暂扣记录标 `superseded`），段回到
  PENDING。补做段只允许 **`last_worker` 之外的另一个执行器**领取
  （两个执行器时必然存在另一个空闲执行器）。
- `release`：放行被扣的旧回报时若该段已被新 attempt 接收/拼接，
  旧结果直接丢弃（`applied=false`，事件 `stale`），归档保持不变；
  仅当它仍是当前有效 attempt 时才正常接收。

### 5. gzip 多成员与逐字节还原

每个 part 都是带完整 gzip 头/尾的独立成员，归档即成员的顺序字节拼接。
gzip 格式天然支持多成员流：`gzip -dc archive.gz`、Python `gzip` 模块、
`zlib.decompressobj(31)` 链式解压都能按序还原，测试中用 zlib 校验
**成员数 == 段数**，并逐字节比对解压内容。

### 6. 页面

- 首页：上传表单（含 `slow=段号:秒` 测试钩子，用来稳定制造乱序）、作业列表。
- 作业页：1 秒轮询 `/api/jobs/<id>`，展示拼接进度百分比/字节数、
  **暂存段数（x/2，达上限高亮）**、下一个待拼接段号、每个段的
  状态/attempt/执行器，以及「暂扣 / 补做 / 放行」按钮和实时事件流；
  归档未全部拼好时下载按钮禁用（接口同样以 409 门控）。

## 实测结果

执行：`python -I tests/test_e2e.py`（6 组、38 项断言全部 PASS），
另对真实 HTTP 服务跑 `tests/live_smoke.py` 通过。

| # | 场景 | 关键校验点 | 结果 |
|---|------|-----------|------|
| 1 | 基础流程（7 段） | 双执行器都参与；gzip 成员数=7=段数；解压逐字节一致 | PASS |
| 2 | 乱序到达（段 0/1 加慢） | 暂存峰值=2 且永不超过上限；拼接事件段号严格递增；还原一致 | PASS |
| 3 | 暂扣→补做→放行 | 补做由执行器 0→1 换人；放行旧回报 `applied=false` 被丢弃；归档 mtime/内容不变 | PASS |
| 4 | 暂存占满 2 段 + 头段卡住 | 头段在暂存满时仍被另一执行器补做并推进拼接；事后放行旧回报安全丢弃 | PASS |
| 5 | HTTP 接口守卫 | 完成前下载 409、完成后 200；已拼接段暂扣/补做 409；未知作业 404 | PASS |
| 6 | 切段边界 | 前 3 段各 65536 字节、末段 12345 字节；二进制内容逐字节还原 | PASS |
| 附 | 真实 HTTP 冒烟 | 上传→暂扣→补做→放行→下载，5 个 gzip 成员，`gzip -dc | cmp` 一致 | PASS |
| 附 | 边界 | 空文件直接产出空归档；单段文件完成态守卫拒绝再派工 | PASS |

## 待完成项 / 已知限制

1. **本机环境无 Docker 二进制**，`Dockerfile`/`docker-compose.yml` 已写好但
   未在本机实际构建运行；本地以 Flask/gunicorn 等价方式完成了全部实测，
   需在有 Docker 的环境执行 `docker compose up --build` 复验。
2. 作业注册表保存在**进程内存**，服务重启后历史作业不可见（数据卷里的
   切段/归档文件仍在）。多作业持久化与重启恢复未实现。
3. gunicorn 固定单进程：执行器是进程内线程，水平扩容需要把任务队列/
   状态搬到 Redis 之类的外部组件，当前不在范围内。
4. 没有鉴权与多用户隔离，默认按单机内网工具设计；上传上限 64 MiB。
5. “卡住”目前由人工在页面点「补做」判定；未实现基于超时的自动故障转移。
6. 测试钩子 `slow` 与 `/slow` 接口仅为演示/验证乱序用，生产部署可移除。
