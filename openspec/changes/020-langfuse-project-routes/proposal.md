# 020 Langfuse 按来源分项目

## 背景

Shuttle 只持有一套全局 Langfuse 凭证（`LANGFUSE_OTLP_URL/PUBLIC_KEY/SECRET_KEY`），
所有来源的 trace 都落进同一个 Langfuse 项目。豆包、WorkBuddy 等业务希望各自独立成项目，
便于单独看板、单独清理、单独授权。

Langfuse 的项目归属完全由 OTLP 请求 Basic Auth 里的 project key 决定，
因此「按来源分项目」在 Shuttle 侧等价于「按来源换一对 pk/sk」。

## 方案

新增 `LANGFUSE_ROUTES`，形如：

```
LANGFUSE_ROUTES=doubao=pk-lf-a:sk-lf-a;workbuddy=pk-lf-b:sk-lf-b
```

- 分号分隔来源，等号分隔来源与凭证，冒号分隔 pk/sk；
- 可用竖线给单个来源指定独立端点：`doubao=pk:sk|https://host/api/public/otel/v1/traces`；
- 未命中路由的来源继续走全局配置，行为与改造前完全一致；
- 面板 langfuse 泳道的 detail 增加 `routed_sources` 与每条路由的 `ok` 计数，不暴露密钥。

## 影响

- `internal/config`：新增 `LangfuseRoute` 类型与 `parseLangfuseRoutes`，`Config.LangfuseRoutes`；
- `internal/export/langfuse.go`：新增 `LangfuseCred` / `SetRoutes`，`Export` 按 `Job.Source` 选凭证；
- `cmd/shuttle/main.go`：装配时把配置转成导出器路由；
- 其余泳道（archive / openviking）与扇出、spool、重试逻辑不变。

## 验收

1. 配置两个来源后，面板出现 `routed_sources: 2`；
2. 分别向 `/ingest/doubao`、`/ingest/workbuddy` 推一条 span，两个新项目 `totalItems` 各为 1；
3. 未配置的来源仍进默认项目；
4. `go vet ./...`、`go test ./...` 通过。
