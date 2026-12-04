# 016 · 任务清单

## 后端

- [x] `internal/usage/store.go`：日文件读写、缓冲队列、丢弃计数
- [x] `internal/usage/record.go`：span 属性 → Record 的解析
- [x] `internal/usage/query.go`：区间读取与按渠道/模型/组合聚合，非 chat 分类
- [x] `internal/usage/sync.go`：导出接口客户端、游标分页、去重写入
- [x] `internal/usage/scheduler.go`：每天 03:10 同步前一天
- [x] `internal/ingest/handler.go`：收到 span 时调用 `usage.Record`
- [x] `internal/dashboard/dashboard.go`：`/api/usage`、`/api/usage/sync`、`/api/usage/status`
- [x] `internal/config`：同步令牌、导出地址

## 前端

- [x] `internal/dashboard/web/usage.html`：月份区间、概览、两栏排行、明细表、折叠非 chat
- [x] 导航入口：首页与设置页都能进 `/usage`
- [x] 设置页显示同步状态与「立即同步」

## 验证

- [x] 单测：解析、去重、聚合、非 chat 分类
- [x] 实机：页面数字与 new-api 日志页对账
- [x] 重启后数据不丢
- [x] 手动同步能补齐实时链路遗漏的请求
- [ ] `internal/usage/store.go`：日文件读写、缓冲队列、丢弃计数
- [ ] `internal/usage/record.go`：span 属性 → Record 的解析
- [ ] `internal/usage/query.go`：区间读取与按渠道/模型/组合聚合，非 chat 分类
- [ ] `internal/usage/sync.go`：导出接口客户端、游标分页、去重写入
- [ ] `internal/usage/scheduler.go`：每天 03:10 同步前一天
- [ ] `internal/ingest/handler.go`：收到 span 时调用 `usage.Record`
- [ ] `internal/dashboard/dashboard.go`：`/api/usage`、`/api/usage/sync`、`/api/usage/status`
- [ ] `internal/config`：同步令牌、导出地址

## 前端

- [ ] `internal/dashboard/web/usage.html`：月份区间、概览、两栏排行、明细表、折叠非 chat
- [ ] 导航入口：首页与设置页都能进 `/usage`
- [ ] 设置页显示同步状态与「立即同步」

## 验证

- [ ] 单测：解析、去重、聚合、非 chat 分类
- [ ] 实机：页面数字与 new-api 日志页对账
- [ ] 重启后数据不丢
- [ ] 手动同步能补齐实时链路遗漏的请求
