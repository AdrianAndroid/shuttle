# 009 · 任务清单

## 后端

- [x] `internal/settings`：文件模型、默认回落、校验、原子写、审计、写令牌
- [x] `internal/settings`：`ProbeOpenViking` / `ProbeLangfuse`（只读）
- [x] `internal/settings`：`MatchExclude`（锁定基线 + 追加，去重小写）
- [x] `export.OpenViking` 改读快照；排除计数、命中模型、可疑模型、写入速率
- [x] `export.Langfuse` 改读快照；未启用返回 `ErrSkip`
- [x] `route.Router` 每路独立 tracker；`ExporterStat.Detail`
- [x] `dashboard`：`GET /api/settings`、两路 `PUT` / `reset`、`preview`、`probe`、`audit`、`write-token`
- [x] `dashboard` 写接口 `X-Write-Token` 校验
- [x] `server`：`/health` 输出按名字的下游 map
- [x] `main`：加载 store、恒定注册两路、SIGHUP 重载
- [x] `config`：`LATTICE_DATA_DIR`

## 前端

- [x] `web/settings.html`：两张 card、写令牌、试算、统计、可疑模型、审计
- [x] 命中率超 80% 二次确认
- [x] 写入速率异常黄条
- [x] `index.html` 右上角齿轮入口；下游展示改为两路

## 部署

- [x] compose 增加 `../data:/data` 卷（根文件系统仍只读）
- [x] `shuttle.env.example` 增加 `LATTICE_DATA_DIR=/data`
- [x] `.gitignore` 排除 `data/`、`deploy/data/`

## 测试

- [x] settings：默认回落、持久化、热生效、规则归一、校验、审计脱敏、令牌轮换、只读探针、恢复默认
- [x] export：追加规则挡 `bge-m3`、统计计数、原有契约测试全绿
- [x] `go vet ./...`、`go test ./...` 全绿
- [ ] 台式机实机：改地址 → 下一批生效
- [ ] 台式机实机：重启容器配置仍在
- [ ] 台式机实机：追加规则后 OpenViking 资源数不再增长
- [ ] 改配置过程压测：new-api p50 不劣化

## 文档

- [x] `docs/settings.md`
- [x] `README.md` 设置页段落与 `LATTICE_DATA_DIR`
- [x] `docs/troubleshooting.md` 判定命令改为「面板值优先」
- [ ] `lattice` 仓库指路条目
