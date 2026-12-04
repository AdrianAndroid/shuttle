# 017 · 任务清单

## 后端

- [ ] `internal/config`：队列深度、每路并发、spool/archive/auth 配置项与校验
- [ ] `internal/route`：`Job` 加 ID/Kind/Source/Path/Meta；`Exporter.Export` 改指针
- [ ] `internal/route`：按下游拆成多条泳道，各自队列 / worker / 停止信号
- [ ] `internal/route`：队满走 spool，`Dropped` 改为每路计数
- [ ] `internal/spool`：写入（tmp+rename）、扫描重投、配额与 TTL 清理
- [ ] `internal/export/archive.go`：按天目录、gzip、header 行 + 原始 body
- [ ] `internal/export`：langfuse / openviking 适配指针签名
- [ ] `internal/ingest`：抽出公共入队函数，新增 `/ingest/{source}` 通用入口
- [ ] `internal/server`：注册新入口，auth 中间件（默认关）
- [ ] `internal/metrics`：每路水位 / 丢弃 / spool / archive 字节
- [ ] `cmd/shuttle/main.go`：装配 archive sink、每路并发、spool 清理协程

## 前端

- [ ] 面板：每路队列水位条
- [ ] 面板：spool 积压文件数与字节
- [ ] 面板：archive 今日文件数 / 累计字节 / 告警状态

## 验收

- [ ] `go vet ./...`、`go test ./...` 全绿
- [ ] 发一条 OTLP，langfuse + openviking + archive 三路都成功
- [ ] 断开 openviking 地址，langfuse 仍正常、无积压联动
- [ ] 灌 5 万条，观察队列与 spool，不出现 `dropped`
- [ ] `POST /ingest/test` 任意 JSON 能入库并出现在 archive
- [ ] 重启容器，spool 内残留文件能补投
- [ ] 面板展示新指标，旧指标无变化
