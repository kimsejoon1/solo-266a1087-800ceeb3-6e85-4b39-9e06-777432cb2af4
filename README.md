# Differential Disk API

单机差分盘服务：在**只读模板镜像**之上提供 4 KiB 定长块的读写与丢弃（TRIM）能力，
数据全部落在本地磁盘，并支持对已丢弃块产生的差分空间进行**在线回收（GC）**。
FastAPI 实现，Docker Compose 一键启动。

## 语义约定

- 定址单位为 **4 KiB 块**，块号从 0 开始，块数由模板镜像大小决定（末尾不足 4 KiB
  的部分按零填充读出）。
- 一个块有三种状态：
  - `template`：从未写过、也未丢弃 → 读模板镜像内容；
  - `data`：已写入 → 读差分数据中的最新内容；
  - `discarded`：已丢弃 → 在被重写之前**始终读零**，该状态持久化，重启不变。
- 重写一个 `discarded` 块会使其恢复为 `data`，读到新内容。
- 回收（GC）释放“发起回收时”已丢弃块 / 被覆盖旧版本所占用的差分数据空间。

## 存储与回收模型

```
<data_dir>/
├── meta.sqlite          # 块映射、chunk 索引、GC 运行记录（SQLite WAL）
└── chunks/
    └── chunk-<gen>.bin  # 只追加的差分数据 chunk，按“代”管理
```

- 每次写都把 4 KiB 数据**追加**到当前 active chunk（先 `fsync` 落盘，再提交元数据），
  块表通过 UPSERT 指向最新位置；旧版本自然成为垃圾。
- 丢弃只改块状态，不占用数据空间，旧数据引用同时变为垃圾。
- 回收采用**标记-清扫式压缩**：
  1. 启动时封存当前 active chunk（sealed），创建新一代作为写入目标——因此回收
     开始后的所有写入都进新文件，永远不碰正在清扫的旧文件；
  2. 分批把仍指向旧代的有效块搬到新一代，搬迁用**条件 UPDATE**
     （`state/gen/offset` 全匹配才改），并发的重写/丢弃天然优先，不会被搬迁覆盖；
  3. 确认旧代无任何引用后删除其 chunk 文件，磁盘空间立即归还；
  4. 全程后台线程执行，分批之间释放锁，读写请求不会等整轮回收结束。
- 崩溃安全：数据先落盘后提交元数据；进程在回收中途退出只会留下 sealed chunk，
  重启后该次运行标记为 `failed`，可调用 retry 续跑（已搬迁的部分不重复、不回滚），
  已确认的写入和丢弃始终生效。
- 写盘错误：搬迁/写入过程中的 I/O 失败不会留下悬空引用。追加位置始终取元数据里
  记录的 chunk 长度；失败批次在事务回滚后把文件截回该长度，孤儿尾部不会跨越重启
  存活。启动恢复以**最后被引用块的结束位置**为准校准 chunk 长度：文件里完整存在
  的已引用块全部保留，只有未被引用的尾部被截掉（含旧版本遗留的越界引用与失败搬迁
  的残留）。因此回收失败后仍可正常读写/丢弃，重试完成后重启读到的是每块最后一次
  确认的内容，最后一次操作为丢弃的块读零。
- `/v1/stats` 的 `differential_bytes` 按 `chunks/` 下实际文件长度求和，回收报完成
  时与磁盘一致；`garbage_bytes = differential_bytes - live_bytes`。

## 快速开始

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，交互式文档在 /docs
```

默认会在数据卷里自动创建一个 64 MiB 的稀疏零模板（`AUTO_CREATE_TEMPLATE=true`，
仅用于演示）。生产环境请挂载自己的只读模板镜像，例如：

```yaml
environment:
  AUTO_CREATE_TEMPLATE: "false"
volumes:
  - ./template.img:/data/template.img:ro
  - diff-disk-data:/data
```

也可直接本地运行：

```bash
pip install -r requirements.txt
export DIFF_DISK_DATA=./data DIFF_DISK_TEMPLATE=./template.img
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 环境变量

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DIFF_DISK_DATA` | `/data` | 元数据与 chunk 的数据目录 |
| `DIFF_DISK_TEMPLATE` | `/data/template.img` | 只读模板镜像路径 |
| `DIFF_DISK_GC_BATCH` | `256` | 回收单批搬迁的块数 |
| `DIFF_DISK_MAX_BODY_BYTES` | `16384` | 单次请求体大小上限 |
| `AUTO_CREATE_TEMPLATE` | `false` | 模板缺失时是否自动创建（演示用） |
| `TEMPLATE_SIZE` | `64M` | 自动创建模板的大小 |

## HTTP API

### 块操作（原始字节，4 KiB）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/v1/blocks/{index}` | 读一个块，返回 `application/octet-stream`，响应头 `X-Block-State` 为 `template`/`data`/`discarded` |
| `PUT` | `/v1/blocks/{index}` | 写一个块，请求体必须恰好 4096 字节 |
| `POST` | `/v1/blocks/{index}/discard` | 丢弃一个块（重写前读零） |
| `GET` | `/v1/blocks/{index}/status` | 只查块状态 |
| `GET` | `/v1/blocks/{index}/data` | JSON 形式读块（base64） |
| `POST` | `/v1/blocks/batch` | 批量写/丢弃，见下 |
| `POST` | `/v1/blocks/discard` | 批量丢弃，请求体 `{"indices":[...]}` |

批量写/丢弃请求体：

```json
{
  "actions": [
    {"index": 20, "data": "<base64，解码后恰好 4096 字节>"},
    {"index": 22, "discard": true}
  ]
}
```

### 回收操作

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/v1/gc/start` | 发起一次回收，立即返回运行记录（后台执行）；已有运行时返回 409 |
| `GET` | `/v1/gc/runs` | 回收运行历史 |
| `GET` | `/v1/gc/runs/{id}` | 查询单次回收状态：`running`/`done`/`failed` |
| `POST` | `/v1/gc/runs/{id}/retry` | 重试失败的回收，已确认的写入/丢弃不受影响 |

### 元信息

- `GET /health`：健康检查（含块数、块大小、GC 是否运行中）
- `GET /v1/stats`：块状态计数、各 chunk 占用、`live_bytes`/`garbage_bytes`

### curl 示例

```bash
# 读模板块
curl -s http://localhost:8000/v1/blocks/10 -o block10.bin -D -

# 写块（恰好 4096 字节）
head -c 4096 /dev/urandom > blk.bin
curl -s -X PUT --data-binary @blk.bin \
  -H 'Content-Type: application/octet-stream' \
  http://localhost:8000/v1/blocks/5 -o /dev/null

# 丢弃 -> 读零
curl -s -X POST http://localhost:8000/v1/blocks/5/discard
curl -s http://localhost:8000/v1/blocks/5 | xxd | head -2

# 发起回收并轮询
RID=$(curl -s -X POST http://localhost:8000/v1/gc/start | python3 -c 'import sys,json;print(json.load(sys.stdin)["run_id"])')
watch -n1 "curl -s http://localhost:8000/v1/gc/runs/$RID"

# 失败后重试
curl -s -X POST http://localhost:8000/v1/gc/runs/$RID/retry
```

## 测试

```bash
pip install -r requirements.txt pytest httpx
PYTHONPATH=. python3 -m pytest tests/ -q
```

测试覆盖：模板读取与零填充、写/丢弃/重写生命周期、重启持久化、回收空间释放、
回收期间并发重写/丢弃的正确性、失败重试、模拟崩溃后续跑，以及全部 HTTP 接口。
