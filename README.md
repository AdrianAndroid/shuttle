# shuttle

Lattice 的收集节点。接收 new-api 发来的 OTLP/HTTP，向 Langfuse 与（阶段 3 之后）OpenViking 分发。

它是**旁路**：上游挂了照常回 200，下游挂了只记失败。任何时候都不能让观测把主链路拖死。

## 结构

```
new-api ──OTLP/HTTP──► :8099 /v1/traces ──┐
                                          ├─ 解码校验（不重新序列化）
                                          ├─ 有界队列 2048 ── 2 worker
                                          │      └─ 满 → dropped++，仍回 200
                                          └─► :8099 /health   （恒 200，关闭时 503）

浏览器 ──────────────► :8098 /          面板（计数器 / 队列曲线 / 到达流水 / 下游三态 / 实时日志）
                       :8098 /metrics   Prometheus 文本
                       :8098 /health    同上
```

两个端口不能合并：`/v1/traces` 无鉴权，面板要给人看。合在一起意味着任何为了开面板做的反代，都会顺带把无鉴权写入口暴露出去。

## 本地跑

```bash
go run ./cmd/shuttle            # 默认 :8099 采集、:8098 面板
go run ./cmd/sendspan           # 发一个最小 span
open http://127.0.0.1:8098
```

## 容器

```bash
cd deploy
cp shuttle.env.example shuttle.env     # 按需改
cd compose && docker compose up -d --build
```

- 镜像两个 target：`dev`（golang + `go run`）、`prod`（静态二进制 + alpine + 非 root）。
- 健康检查用 `/usr/local/bin/shuttle healthcheck`，镜像里不需要 curl。
- 构建不依赖代理：`GOPROXY=https://goproxy.cn,direct`，基础镜像走本机 docker 镜像源。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `LATTICE_LISTEN` | `:8099` | 采集监听 |
| `LATTICE_UI_LISTEN` | `:8098` | 面板监听，不得与采集相同 |
| `LATTICE_UI_TOKEN` | 空 | 非空时面板要求 `Authorization: Bearer <token>`，`/health` 豁免 |
| `LANGFUSE_OTLP_URL` | 空 | 空则不注册该路，只收不发 |
| `LANGFUSE_PUBLIC_KEY` / `LANGFUSE_SECRET_KEY` | 空 | 必须同时有或同时无 |
| `OPENVIKING_URL` | 空 | OpenViking 基址，如 `http://192.168.2.2:1933`；空则不注册该路 |
| `OPENVIKING_API_KEY` | 空 | 用户/管理员 key；root key 不能访问数据接口 |
| `OPENVIKING_URI_PREFIX` | `viking://resources/lattice/traces` | 每条 span 落成一份资源的根 |
| `OPENVIKING_PROCESSING_MODE` | `vectors_only` | `vectors_only` 或 `semantic_and_vectors` |
| `OPENVIKING_WAIT` | `false` | 是否同步等 OpenViking 处理完 |
| `LATTICE_UPSTREAM_TIMEOUT` | `2s` | 单次导出超时 |
| `LATTICE_QUEUE_SIZE` | `2048` | 队列容量，对齐 OTel SDK 默认 |
| `LATTICE_WORKERS` | `2` | 并发导出数 |
| `LATTICE_SHUTDOWN_GRACE` | `5s` | 退出时冲刷在途批次的上限 |
| `LATTICE_MAX_BODY_BYTES` | `16777216` | 单请求体上限 |
| `LATTICE_DATA_DIR` | `data` | 运行期策略目录（`settings.json` / `audit.jsonl`），容器里为 `/data` |

> 上面这些是**部署事实**。下游地址、密钥、OpenViking 写入参数与排除规则可以在面板「⚙ 设置」里改，保存即生效、不用重启，见 **[docs/settings.md](docs/settings.md)**。设置页的写接口要求额外的 `X-Write-Token`。

## 契约测试

```bash
go test ./...
```

覆盖：405/415/400/200 分支、队列满仍 200、入队不阻塞、关闭时排空不丢、Langfuse 三个头部与 body 逐字节一致、超时生效、健康状态防抖。

## 面板上的三条曲线

- **队列深度 · 最近 5 分钟**：每秒问一次 `len(queue)`。健康时恒为 0——worker 一取就走，**0 是好事**，别当成没流量。
- **消息大小 · 最近 1000 条**：按消息追加，一根柱 = 一批到达，柱高是 body 字节数。x 轴是消息序号，不是时间轴。
- **到达间隔 · 距上一条**：这条距上一条多少秒。低而平 = 来得密；突然下坠 = 来了一波；一直很高 = 真的没流量。

两张卡都支持**鼠标悬停查看单条详情**：时间（毫秒）、字节数（含精确 B）、到达时队列深度、**消息体摘要**（JSON 按字段提炼：`service.name=… · gen_ai.request.model=… · span=…`；protobuf 取可打印连续段）；间隔卡额外给「距上一条」的秒数。

后两张共用一个 1000 条的定长环形（约 24KB 内存，满了覆盖最老的，不落盘，重启清零），所以卡上常驻「已填充 x/1000」与「覆盖多久」——刚启动左侧空白是没攒满，不是故障。设计取舍见 `openspec/changes/010-arrival-trace/proposal.md`。

## 设置页

面板右上角「⚙ 设置」提供两个独立面板（OpenViking / Langfuse）：地址、密钥、写入模式、排除规则。配置存在 `data/settings.json`（0600，明文密钥，不入库），改完原子热生效。详见 **[docs/settings.md](docs/settings.md)**。

## 排障

线上出问题先看 **[docs/troubleshooting.md](docs/troubleshooting.md)**，里面是 30 秒健康巡检、症状→方向对照表、排查决策树，以及 2026-12-02 那次 **OpenViking 自激回路（embedding 回环）** 的完整复盘：怎么在 30 秒内判定、根因、已实施的修复与实测验证、以及还没堵上的失效边界。

标签页图标为 `internal/dashboard/web/favicon.svg`（深色圆角底 + 蓝色梭形 + 引线），由 `embed web` 直接服务，改图标只需替换该文件。
