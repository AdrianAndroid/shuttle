# 017 · 设计细节

## 数据结构

```go
type Job struct {
    ID          string            // ULID，落盘文件名与去重键
    Kind        string            // otel.trace | json.<source>
    Source      string            // new-api | doubao | anonymous
    Path        string            // 原始请求路径
    ContentType string
    Body        []byte            // 原始字节，不重序列化
    ReceivedAt  time.Time
    Meta        map[string]string // 预留给下一轮路由匹配
}

type Exporter interface {
    Name() string
    Export(ctx context.Context, j *Job) error
}
```

`Export` 从值改成指针：队列里只放指针，字节只存一份。

## 每路泳道

```go
type lane struct {
    name    string
    q       chan *Job
    workers int
    stop    chan struct{}
    wg      sync.WaitGroup
}
```

- `Enqueue` 对每个 lane 做一次非阻塞写；某路满只影响该路
- 该路满 → spool 或 `Dropped++`，返回给上游的仍是 200
- `Shutdown` 逐路排空，总预算 `LATTICE_SHUTDOWN_GRACE`

## spool 格式

```
spool/<lane>/<unixnano>-<jobid>.job
  {"id":"...","kind":"...","source":"...","path":"...","content_type":"...",
   "received_at":"...","bytes":1234}
  \n
  <原始 body 字节>
```

- 写入用 `O_CREATE|O_EXCL`，写 `.tmp` 再 `rename`，避免半截文件
- 重放：按文件名排序（天然按时间），逐条 Export，成功 `os.Remove`
- 清理：目录总大小 > `SpoolMaxBytes` 或文件年龄 > `SpoolTTL` 时删最老

## archive 格式

```
archive/<YYYY>/<MM>/<DD>/<source>-<kind>-<HHMMSS>-<id>.json.gz
```

- gzip 内容 = header JSON 行 + `\n` + 原始 body
- 一天一个目录，方便按日期回放：`replay --since 2026-12-01`
- 文件级写入，不追加共享文件：并发安全，删除/迁移都简单

## 配置项（全部有默认值）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `LATTICE_QUEUE_SIZE` | 32768 | 每路队列深度 |
| `LATTICE_WORKERS` | 2 | 默认并发（兼容旧配置） |
| `LATTICE_WORKERS_LANGFUSE` | 8 | langfuse 路并发 |
| `LATTICE_WORKERS_OPENVIKING` | 2 | openviking 路并发 |
| `LATTICE_WORKERS_ARCHIVE` | 2 | archive 路并发 |
| `LATTICE_SPOOL_ON_FULL` | true | 队满落盘 |
| `LATTICE_SPOOL_DIR` | `<data>/spool` | 落盘目录 |
| `LATTICE_SPOOL_MAX_BYTES` | 2GiB | 单路上限 |
| `LATTICE_SPOOL_TTL` | 168h | 保留时长 |
| `LATTICE_ARCHIVE_ENABLED` | true | 全量存档 |
| `LATTICE_ARCHIVE_DIR` | `<data>/archive` | 存档目录 |
| `LATTICE_ARCHIVE_MAX_BYTES` | 200GiB | 告警阈值，不删 |
| `LATTICE_AUTH_ENFORCED` | false | 鉴权开关 |
| `LATTICE_AUTH_SOURCES` | 空 | `src=tok,src2=tok2` |

## 指标增量

- `shuttle_lane_depth{lane="langfuse"}`（每路水位）
- `shuttle_lane_dropped_total{lane=...}`（每路丢弃）
- `shuttle_spool_bytes{lane=...}`、`shuttle_archive_bytes_total`
- 保留原有 `shuttle_*` 全部指标不变

## 风险

- 磁盘：archive 是唯一会持续增长的目录，按 4KB/条估算一年 <150MB；200G 告警线足够
- 内存：32768 × 4KB ≈ 130MB 共享 payload，可接受
- spool 重投可能造成下游重复数据：Langfuse traceId 幂等，OpenViking 按 URI 覆盖，archive 文件名含 job id 不会撞
