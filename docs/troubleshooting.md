# shuttle 排障手册

这份文档的用途：**下次链路出问题，先看这里，不要从代码开始猜。**

shuttle 是 Lattice 的采集网关：new-api 把 OTLP span 打到 `:8099/v1/traces`，shuttle 再分发给两路下游 —— Langfuse（原始透传）和 OpenViking（每条 span 落一份 Markdown 资源）。任何"数据不对/量不对/服务卡住"的问题，都可以用下面的顺序在几分钟内定位到是哪一段。

---

## 1. 30 秒健康巡检

三条命令，从外到内：

```bash
# ① 隧道是否活着（台式机侧 frpc → 阿里云 frps）
ssh root@<ecs> 'ss -lntp | grep 50004 || echo "隧道未建立"'

# ② shuttle 是否活着 + 两路下游的计数
curl -s -u "$SHUTTLE_BASIC" https://shuttle.zhaojian.xin/api/snapshot | jq '{exporters, counters}'

# ③ OpenViking 是否活着（数据接口，用 user key，不要用 root key）
curl -s -H "Authorization: Bearer $OV_USER_KEY" \
  "$OV_HOST/api/v1/fs/ls?uri=viking://resources/lattice/traces/$(date -u +%F)" | head -c 200
```

判读：

| 现象 | 含义 | 下一步 |
|---|---|---|
| `50004` 无监听 | 台式机没开机 / frpc 没起 / 网络不通 | 查台式机 `docker ps`、`frpc` 日志 |
| `/api/snapshot` 502 或 000 | nginx→frp→shuttle 链路断了 | 先确认①，再看 nginx upstream |
| `exporters` 里某路 `failed` 持续增长 | 该下游不可用 | 看 shuttle 日志 `logFailure` 那一行 |
| 某路 `ok` 停涨但 `received` 在涨 | 该路在报错或被跳过 | 注意 `ErrSkip` 是"跳过"，不计 ok 也不计 failed |
| `dropped > 0` | 队列 1024 满，属 fail-open 设计内 | 说明下游慢或挂了，短期可接受，长期要扩容 |

> `ErrSkip` 的语义很重要：**跳过 = 这批 span 跟本路无关**（例如 OpenViking 路遇到纯 embedding 调用）。它既不是成功也不是失败，不会污染下游健康判断。看到 `received` 涨而 `openviking.ok` 不涨时，先想想是不是被 skip 了。

---

## 2. 症状 → 方向对照

| 症状 | 大概率原因 | 具体排查 |
|---|---|---|
| OpenViking 资源数**指数增长**（分钟级翻倍） | **自激回路**，见第 3 节 | 看资源文件名里的模型名 |
| 资源数正常但搜不到内容 | `processing_mode` / `wait` 配置 | 先看面板「⚙ 设置」的 OpenViking 卡片（面板值覆盖 env），再对 `deploy/shuttle.env` |
| Langfuse 有、OpenViking 没有 | OpenViking 报错被吞 | `exporters.openviking.failed` 与容器日志 |
| 两边都没有 | 上游没打过来 | new-api 容器 env `LATTICE_TRACE_ENDPOINT` |
| 请求变慢 | 一般不是 shuttle（发送在独立 goroutine、3s 超时） | 先对比 `use_time_seconds` 与 `elapsed_ms` |
| 定时任务/夜里丢数据 | 台式机关机，队列满丢弃 | 属预期，恢复后**不补发** |

---

## 3. 案例一：OpenViking 自激回路（embedding 回环）

**这是目前唯一一次真实的严重故障，2026-12-02 发生并当天修复。**

### 3.1 现象

- OpenViking 资源数在无人使用的情况下疯涨：**1 分钟内 3 → 87**，50 秒观察窗还在涨。
- `exporters.openviking.ok` 同步飙升，`failed` 为 0，`dropped` 为 0 —— 看起来"一切正常"，只是量不对。
- 资源文件名全部是 `...-embeddings-<模型名>.md` 这类形态。

### 3.2 怎么在 30 秒内判定（照做）

```bash
# a. 看资源数是否在涨（两次采样间隔 30s）
for i in 1 2; do curl -s -H "Authorization: Bearer $OV_USER_KEY" \
  "$OV_HOST/api/v1/fs/ls?uri=viking://resources/lattice/traces/$(date -u +%F)" \
  | jq 'length'; sleep 30; done

# b. 看新资源的文件名，模型名里有没有 embedding
curl -s -H "Authorization: Bearer $OV_USER_KEY" \
  "$OV_HOST/api/v1/fs/ls?uri=viking://resources/lattice/traces/$(date -u +%F)" \
  | jq -r '.[].uri' | tail -5

# c. 看单个资源正文里的 gen_ai.request.model
curl -s -H "Authorization: Bearer $OV_USER_KEY" \
  "$OV_HOST/api/v1/content/read?uri=<上一步的uri>" | head -c 400
```

**判定标准**：资源在涨 **且** 新资源正文里 `gen_ai.request.model` 是 embedding 类模型 → 就是这条回路。

### 3.3 根因（一条链）

```
new-api 产生 span ──► shuttle ──► 写一条 OpenViking 资源
                                        │
                                        ▼
                       OpenViking(vectors_only) 要向量化这段正文
                                        │
                                        ▼
                       embedding 请求打到 newapi.zhaojian.xin/v1
                                        │
                                        ▼
                            又产生一条 embedding span ──┐
                                        ▲               │
                                        └───────────────┘
```

**关键点：回路的"边"是 OpenViking 用 new-api 做 embedding 这一件事。** 只要这条 span 被写成资源，就会自我复制。所以修复点不在 OpenViking，而在"要不要把 embedding 这条 span 写成资源"。

### 3.4 已实施的修复

代码：`internal/export/openviking.go`

```go
// Export 循环里：
if isEmbedding(sp) { continue }        // 逐条跳过
...
if written == 0 { return route.ErrSkip } // 整批都是 embedding → 哨兵

// 判定：
func isEmbedding(sp spanInfo) bool {
    m := strings.ToLower(sp.Attrs["gen_ai.request.model"])
    return strings.Contains(m, "embedding") || strings.Contains(m, "embed")
}
```

配套：`internal/route/router.go` 增加哨兵 `ErrSkip`；`dispatch` 里 `errors.Is(err, ErrSkip)` 就 `continue`，**不计成功、不计失败、不动健康状态**。否则每跳过一次就把下游健康度污染一次。

同时把修复前写进去的 86 个 embedding 噪声资源 + 1 个探针文件删掉（`DELETE /api/v1/resources?uri=`）。

### 3.5 修复验证记录（可复现）

2026-12-03 06:5x 实测：向生产 `/v1/embeddings` 打 10 次真实请求。

| 观测点 | 结果 |
|---|---|
| 10 次 embedding 响应 | 10/10 `200` |
| `exporters.langfuse` | 779 → 789（+10，正常上报） |
| `exporters.openviking` | 319 → 319（**+0，被跳过**） |
| 资源数（T0 / T+20s / T+60s） | 304 / 304 / 304（**无增长**） |

结论：回路被彻底斩断；embedding 调用照常在 Langfuse 里可见，只是不进 OpenViking。

复现这套验证的方法就照 3.2 的命令做，再发 10 次 embedding 即可。

### 3.6 残留风险（重要，别以为万事大吉）

修复是**按模型名启发式判断**，不是结构性隔离。以下情况会让回路复活：

1. 接入名字里不含 `embed` 的向量模型：`bge-m3`、`text2vec-large`、`gte-large`、`voyage-3`…
2. 做模型别名/映射：对外模型名不含 embed，实际路由到 embedding 渠道。
3. 未来把过滤逻辑改坏（比如有人"优化"成只匹配 `text-embedding`）。

**加固方向**（尚未实施，优先级从高到低）：

- 与模型名无关的判据：span 名以 `embeddings` 开头，或 span 属性里 `http.route` / `url.path` 为 `/v1/embeddings` 时同样 skip。
- 熔断兜底：同一 trace 内 OpenViking 写入次数超阈值即停写并告警（防止任何未知回路放大）。
- 根治方案：让嵌入这一路**根本不产生被采集的 span**（例如 OpenViking 的 embedding 指向一个不埋点的内网入口）。做到这一点，上面所有判断都可以删掉。

### 3.7 事故清理 SOP

如果回路又发生了（比如新接了 bge 类模型）：

1. **先止血**：优先在面板「⚙ 设置」→ OpenViking 卡片把地址清空并保存（立即生效，无需重启）；无效再退回环境变量：`deploy/shuttle.env` 去掉 `OPENVIKING_URL` 后 `docker compose up -d`。
2. **确认止血**：资源数在 30 秒内不再增长。
3. **定位**：按 3.2 找出模型名，补进过滤规则（或按 3.6 加 route 级判据）。
4. **清理噪声**：按资源前缀批量 `DELETE /api/v1/resources?uri=`，删除前先 `fs/ls` 统计条数并抽样确认都是 embedding 噪声。
5. **恢复 + 验证**：重新开启下游，跑 3.5 那套验证，观察窗 ≥ 60 秒资源数持平。

---

## 4. 排查顺序总图

```
问题：数据不对？
   │
   ├─ 上游有没有发？ → new-api env LATTICE_TRACE_ENDPOINT / 容器日志
   │      └─ 没有 → 改 new-api 侧
   │
   ├─ shuttle 收到没有？ → /api/snapshot 的 counters.received
   │      ├─ received 不动 → 网络/端口 8099/nginx
   │      └─ received 在涨 →
   │            ├─ dropped>0     → 队列满，下游慢
   │            ├─ 某路 failed↑  → 该下游挂了，看 logFailure
   │            └─ 某路 ok 不涨  → 可能被 ErrSkip（先看是不是 embedding）
   │
   └─ 下游写得对不对？
          ├─ Langfuse：看 Trace 列表有没有对应 traceId
          └─ OpenViking：fs/ls 看资源数是否**稳定**（涨太快 → 第 3 节）
```

---

## 5. 命令速查

```bash
# 台式机上重启 shuttle（代码在 ~/code/lattice/shuttle）
cd ~/code/lattice/shuttle/deploy/compose && docker compose up -d --build

# 看 shuttle 分下游统计
curl -s -u "$SHUTTLE_BASIC" https://shuttle.zhaojian.xin/api/snapshot | jq '.exporters'

# 看某一路的失败日志
docker logs lattice-shuttle 2>&1 | grep -i "失败\|failed" | tail -20

# 数今天的资源条数
curl -s -H "Authorization: Bearer $OV_USER_KEY" \
  "$OV_HOST/api/v1/fs/ls?uri=viking://resources/lattice/traces/$(date -u +%F)" | jq 'length'

# 注意：OpenViking 的 root key 不能访问数据接口，必须用 account/user 级 key
```

> 凭据不在仓库里：OpenViking user key / Langfuse keys 优先从 `data/settings.json`（容器 `/data`，0600）读，未覆盖时回落环境变量；shuttle 面板口令见各自凭据归档。
>
> 判定当前生效值：`curl -s localhost:8098/api/settings`（密钥只返回「设没设」），或直接看 `docker exec lattice-shuttle cat /data/settings.json`。
