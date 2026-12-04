# 017 · 万能中转站：不丢数据的管道

## 为什么

016 的 `Router` 是「单队列 2048 + 2 worker + 全部下游扇出」。三个后果：

1. 任何一路下游慢（OpenViking 语义处理、Langfuse 写 ClickHouse 抖动），整条队列跟着堵，另一路陪着等。
2. 最坏处理能力只有 2 条 / 上游超时 2s = 1 条/秒。上游一突发就填满，填满即丢。
3. 进程重启，内存队列里的数据直接消失。

用户目标：把自己用 AI 的数据尽量完整留起来，接受冗余、不接受缺失。

## 结论（逐条确认）

| 项 | 决定 |
| --- | --- |
| 队列深度 | 32768 / 每路 |
| 并发 | langfuse 8、openviking 2、archive 2 |
| 队满策略 | 落盘补投（spool），单路上限 2G / 保留 7 天 |
| 全量存档 | 开，原始字节 + 头信息，gzip，永久保留 |
| 鉴权 | 默认关；配置口保留，填 token 才校验 |
| 新入口 | `/ingest/{source}` 通用 JSON |
| 细粒度路由 | 本轮不做，下一轮 |

## 做什么

### 1. 队列按下游拆开

```
改前  [q 2048] ──2 worker──► langfuse / openviking

改后  [q 32768] ──8 worker──► langfuse
      [q 32768] ──2 worker──► openviking
      [q 32768] ──2 worker──► archive
```

每条队列只放 `*Job` 指针，payload 字节全路共享，只存一份。

### 2. 队满落盘

队列满时把 Job 写进 `spool/<lane>/<ts>-<id>.job`（header 行 + 原始 body），
后台每 60 秒扫目录补投，成功即删。超 2G 或超 7 天按最老优先清理。

### 3. 全量存档 sink

每条进 shuttle 的数据原样落一份：

```
/data/shuttle/archive/2026/12/05/new-api-otel.trace-013245-<id>.json.gz
```

- 内容：一行 JSON 头（来源/kind/content-type/时间/字节数）+ 原始 body
- gzip 压缩，按天分目录，永久保留
- 落盘在 worker 里异步做，不在请求路径
- 200G 时面板告警，不自动删

### 4. 通用 JSON 入口

`POST /ingest/{source}`，任何 Content-Type、任何 JSON 都收：

- kind = `json.<source>`，Source 取路径段
- 立即 200，入队分发
- 用于以后接脚本、第三方回调、豆包归档

### 5. 鉴权配置口（默认关）

- `LATTICE_AUTH_ENFORCED=false`（默认）
- `LATTICE_AUTH_SOURCES="new-api=tok1,doubao=tok2"`，空 token 的来源不校验
- 支持 `Authorization: Bearer` 与 `X-Shuttle-Token`，来源可用 `X-Shuttle-Source` 覆写

## 不破坏什么

- `/v1/traces` 的接收语义、恒 200、解码失败 400，一字不改
- 面板既有计数器、曲线、到达流水、设置页全部保留
- 不配任何新环境变量时，行为与 016 一致，只是不再因单路慢而丢
