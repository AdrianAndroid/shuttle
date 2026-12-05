# 面板与对外部署

这份文档回答两件事：**面板怎么用域名打开**，以及**把 Shuttle 交给别人部署时要做哪些事**。

---

## 1. 面板是自带的，不需要另建静态站

`internal/dashboard/dashboard.go` 里是：

```go
//go:embed web
var webFS embed.FS
```

`index.html`、`settings.html`、`usage.html`、`favicon.svg` 全部编译进二进制。
**部署一个 Shuttle 容器，面板就在里面**，不需要在另一台机器上再放一套前端。

对外只需要两件外部设施：

1. 一条能打到 Shuttle 主机的通道（公网机器用 frp / 内网穿透 / 端口映射都行）；
2. 一个反向代理，把域名指到面板端口并加上认证。

---

## 2. 端口与职责

| 端口 | 路径 | 鉴权 | 说明 |
|---|---|---|---|
| 8099 | `POST /v1/traces` | 无（靠来源密钥） | OTLP 入口，new-api / 豆包同步都打这里 |
| 8099 | `POST /ingest/{source}` | 无（靠来源密钥） | 非 OTLP 的 JSON 投递，按 `{source}` 归类 |
| 8099 | `GET /health` | 无 | 恒 200，关闭中返回 503 |
| 8098 | `GET /` | Basic Auth（反代层） | 面板首页：计数器、队列曲线、到达流水、下游三态、日志 |
| 8098 | `GET /settings.html` | 同上 | 系统设置：OpenViking / Langfuse / 项目路由 / 写令牌 |
| 8098 | `GET /usage.html` | 同上 | 用量统计 |
| 8098 | `GET /api/snapshot` | 同上 | 面板数据（JSON） |
| 8098 | `GET /api/settings` | 同上 | 当前生效配置视图 |
| 8098 | `PUT /api/settings/langfuse` | 同上 + `X-Write-Token` | 热改 Langfuse 配置与项目路由 |
| 8098 | `GET /metrics` | 同上（若反代保护） | Prometheus 文本 |

两个端口**不能合并**：`/v1/traces` 必须无认证可达，面板必须只对人可见。
合并意味着任何为开面板做的反代，都会顺带把无鉴权写入口暴露出去。

---

## 3. 公网访问：frp + nginx 反代（参考实现）

### 3.1 内网主机（跑 Shuttle 的机器）上的 frpc

```toml
# 面板
[[proxies]]
name = "lattice-shuttle-ui"
type = "tcp"
localIP = "127.0.0.1"
localPort = 8098
remotePort = 50002

# 采集口
[[proxies]]
name = "lattice-ingest"
type = "tcp"
localIP = "127.0.0.1"
localPort = 8099
remotePort = 50004
```

`remotePort` 只监听云主机本机，公网不直接可达，由 nginx 转发。

### 3.2 云主机上的 nginx

```nginx
server {
    listen 443 ssl http2;
    server_name shuttle.example.com;

    ssl_certificate     /path/fullchain.pem;
    ssl_certificate_key /path/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    client_max_body_size 20m;

    # 数据入口：不套 Basic 认证，否则 new-api 和同步脚本无法推送
    location /v1/ {
        auth_basic off;
        proxy_pass http://127.0.0.1:50004;
        include /path/lattice.proxy.inc;
    }
    location /ingest/ {
        auth_basic off;
        proxy_pass http://127.0.0.1:50004;
        include /path/lattice.proxy.inc;
    }

    # 面板：必须认证
    location / {
        auth_basic "Lattice shuttle";
        auth_basic_user_file /path/.htpasswd-shuttle;
        proxy_pass http://127.0.0.1:50002;
        include /path/lattice.proxy.inc;
    }
}
```

`lattice.proxy.inc` 建议内容：

```nginx
proxy_http_version 1.1;
proxy_set_header Host $host;
proxy_set_header X-Real-IP $remote_addr;
proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
proxy_set_header X-Forwarded-Proto $scheme;
proxy_read_timeout 120s;
proxy_buffering off;
```

### 3.3 生成面板账号

```bash
cd /path/to/conf.d
printf 'admin:%s\n' "$(openssl passwd -apr1 '你的强密码')" > .htpasswd-shuttle
chmod 644 .htpasswd-shuttle
```

nginx 每次请求重新读取该文件，改密码不用 reload。

> **踩过的坑**：`.htpasswd-shuttle` 文件不存在或为空时，nginx 会对所有请求返回 `401`，
> 浏览器只看到「需要认证」，很容易误判成面板没起来。排查第一步就是确认这个文件存在且有一行有效用户。

---

## 4. 认证的两层

| 层 | 位置 | 管什么 |
|---|---|---|
| Basic Auth | nginx | 能不能看到面板页面 |
| `X-Write-Token` | Shuttle 自身 | 能不能修改配置（`PUT /api/settings/*`） |

写令牌存在 `settings.json` 的 `write_token` 里，首次启动自动生成，也可以用 `LATTICE_UI_TOKEN` 固定。
面板在需要时弹窗要求输入，输入一次存在浏览器本地。

若要换令牌：

```bash
curl -X POST http://127.0.0.1:8098/api/settings/write-token \
     -H "X-Write-Token: 旧令牌" -H "Content-Type: application/json" -d '{}'
```

---

## 5. 把 Shuttle 交给别人部署：最小清单

### 5.1 起容器

```bash
docker build -t lattice/shuttle:prod --target prod .
docker run -d --name shuttle \
  -p 8099:8099 -p 8098:8098 \
  -v /srv/shuttle:/data \
  --env-file shuttle.env \
  lattice/shuttle:prod
```

`/data` 必须可写：归档、spool、`settings.json`、`audit.jsonl` 都在里面。

### 5.2 环境变量

**基础**

| 变量 | 默认 | 说明 |
|---|---|---|
| `LATTICE_LISTEN` | `:8099` | 采集监听 |
| `LATTICE_UI_LISTEN` | `:8098` | 面板监听 |
| `LATTICE_UI_TOKEN` | 自动生成 | 面板写令牌，公网部署建议固定 |
| `LATTICE_AUTH_ENFORCED` | `false` | 是否校验来源密钥 |
| `LATTICE_AUTH_SOURCES` | 空 | `source=token`，逗号分隔 |

**队列与并发**

| 变量 | 默认 | 说明 |
|---|---|---|
| `LATTICE_QUEUE_SIZE` | 2048 | 每路泳道队列长度，满了写 spool 不丢 |
| `LATTICE_WORKERS_ARCHIVE` | 2 | 归档并发 |
| `LATTICE_WORKERS_LANGFUSE` | 4 | Langfuse 并发 |
| `LATTICE_WORKERS_OPENVIKING` | 1 | OpenViking 并发（写入有锁，别调高） |
| `LATTICE_UPSTREAM_TIMEOUT` | `2s` | 全局上游超时 |
| `LATTICE_TIMEOUT_LANGFUSE` | 继承全局 | 单路覆盖，下游慢就单独放宽 |

**归档**

| 变量 | 默认 | 说明 |
|---|---|---|
| `LATTICE_ARCHIVE_COMPRESS` | `true` | 设 `false` 落明文 `.json`，便于直接读和 RAG 摄取 |
| `LATTICE_ARCHIVE_MAX_BYTES` | 20G | 单目录容量上限 |

**Langfuse**

| 变量 | 说明 |
|---|---|
| `LANGFUSE_OTLP_URL` | 到 `/api/public/otel/v1/traces` |
| `LANGFUSE_PUBLIC_KEY` / `LANGFUSE_SECRET_KEY` | 默认项目凭证 |
| `LANGFUSE_ROUTES` | 来源路由，`doubao=pk:sk;workbuddy=pk:sk` |
| `LANGFUSE_MODEL_ROUTES` | 模型路由，`embedding=pk:sk`，优先级高于来源 |

> 这两条路由**只是启动兜底**。日常增删请在面板「设置 → Langfuse」里改，保存即热生效，不用重启。
> 详见第 6 节。

**OpenViking**

| 变量 | 说明 |
|---|---|
| `OPENVIKING_URL` | 如 `http://127.0.0.1:1933` |
| `OPENVIKING_API_KEY` | 用户/管理员 key，root key 不行 |
| `OPENVIKING_URI_PREFIX` | 默认 `viking://resources/lattice/traces` |
| `OPENVIKING_PROCESSING_MODE` | `vectors_only` 或 `semantic_and_vectors` |

### 5.3 验证

```bash
curl -s localhost:8099/health                       # status ok
curl -s -H "X-Write-Token: $TOKEN" localhost:8098/api/snapshot | head
```

推一条测试 span：

```bash
curl -X POST localhost:8099/v1/traces \
  -H 'Content-Type: application/json' \
  -H 'X-Shuttle-Source: smoke' \
  -d '{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"smoke"}}]},"scopeSpans":[{"scope":{"name":"smoke"},"spans":[{"traceId":"aa11bb22cc33dd44ee55ff6600112233","spanId":"1111111111111201","name":"smoke","kind":1,"startTimeUnixNano":"1796445000000000000","endTimeUnixNano":"1796445001000000000"}]}]}]}'
```

然后面板首页的到达流水应出现一条，对应泳道 `.ok` +1。

---

## 6. Langfuse 项目路由（面板热配置）

面板 → 设置 → Langfuse：

```
来源 → 独立项目（一行一条）
doubao=pk-lf-xxx:sk-lf-xxx
workbuddy=pk-lf-yyy:sk-lf-yyy

模型 → 独立项目（一行一条，子串不区分大小写）
embedding=pk-lf-zzz:sk-lf-zzz
```

规则：

- Langfuse 的「项目」由 Basic Auth 里的 project key 决定，换 key 就是换项目，Langfuse 侧无需改造；
- 未命中的来源走默认项目；
- 模型规则优先于来源规则，解决「同一来源里 embedding 和 chat 混在一起」的问题；
- 一批里模型不一致时**不拆分**，回落来源规则，避免一个请求被劈成两半；
- 格式错误在保存时直接拒绝，不会写坏 `settings.json`；
- 保存后 `effRoutes()` 立即读新快照，无需重启。

---

## 7. 落盘结构与备份

| 路径（容器内） | 内容 |
|---|---|
| `/data/archive/YYYY/MM/DD/<source>-<kind>-<HHMMSS>-<id>.json` | 原始负载归档（明文） |
| `/data/spool/{langfuse,openviking}/` | 队满或推送失败时的补投文件，后台定时重投 |
| `/data/settings.json` | 面板配置（含 `write_token`） |
| `/data/audit.jsonl` | 配置变更留痕，密钥只记「已设置/已清空」 |

备份只需要 `/data` 一个目录；`settings.json` 含密钥，不要外传。

---

## 8. 故障排查

| 现象 | 先查 |
|---|---|
| 域名打开 401 | 反代目录下 `.htpasswd-shuttle` 是否存在、是否有有效行 |
| 面板 502 | frpc 是否在线、云主机 `curl 127.0.0.1:50002/health` |
| 面板能开但保存提示「写令牌无效」 | 请求头要用 `X-Write-Token`，不是 `Authorization` |
| 推送 401 | `LATTICE_AUTH_ENFORCED=true` 时 `LATTICE_AUTH_SOURCES` 里的来源与 token 是否匹配 |
| Langfuse 有 ok 但项目里看不到 | 数据入库是异步的，等 1–5 分钟；或核对 pk 是否属于目标项目 |
| 某一路 depth 一直涨 | 该路并发或超时不够，看 `LATTICE_TIMEOUT_*` 与面板 detail |
| 磁盘写满 | `LATTICE_ARCHIVE_MAX_BYTES` 与 spool TTL；机械盘建议先做 IO 调优 |
