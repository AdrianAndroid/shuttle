# 021 Langfuse 项目路由改为面板配置

## 背景

020 用环境变量 `LANGFUSE_ROUTES` 实现了按来源分项目，但每加一个项目都要改 env + 重建容器，
违背「面板能改的就不该重启」。且 embedding 与 chat 混在同一来源，单靠 source 分不开。

## 方案

把两类路由搬进运行期配置（settings.json），面板保存后原子热生效：

- 来源路由：`source=pk:sk`，一行一条；
- 模型路由：`模型子串=pk:sk`，一行一条，匹配 span 名或 `gen_ai.request.model`，优先级高于来源；
- 一批里模型不一致时不拆分，回落到来源/默认，避免请求被劈成两半；
- 非法规则在保存时直接拒绝并提示格式，不会写坏配置；
- 环境变量仍作为初始默认，面板一保存即以面板为准。

## 改动

- `internal/settings`：`Langfuse.Routes/ModelRoutes`、`fileLangfuse.Routes/ModelRoutes`、
  `LangfusePatch` 两个新字段、`ParseLangfuseRoutes/ParseLangfuseModelRoutes`、`LFView` 回显原文；
- `internal/export/langfuse.go`：`effRoutes()` 优先读 Store 快照，`cred/modelCred/Detail` 全部走它；
- `internal/dashboard/web/settings.html`：Langfuse 卡片新增两个 textarea 与保存字段。

## 验收

1. 面板写入 doubao/workbuddy 两条来源规则 + embedding 一条模型规则，保存返回 ok，无需重启；
2. 面板 detail 立即出现 `routed_sources: 2` 与 `model_routes`；
3. 推 embedding span → `embedding` 项目 totalItems +1；推 chat span → 默认项目；
4. `go vet` / `go test` 通过。
