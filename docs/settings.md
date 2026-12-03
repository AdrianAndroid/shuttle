# 设置页：运行期策略

面板右上角「⚙ 设置」（`/settings.html`）用来改**不需要重启容器**的配置：两路下游的地址、密钥，以及 OpenViking 的写入参数和排除规则。

一句话记住边界：**环境变量管「部署事实」，设置页管「运行期策略」**。端口、队列、超时这些改了必须重启的，仍然只在环境变量里。

## 1. 落盘与生效

| 项 | 值 |
| --- | --- |
| 配置文件 | `$LATTICE_DATA_DIR/settings.json`（容器里 `/data/settings.json`） |
| 审计日志 | `$LATTICE_DATA_DIR/audit.jsonl` |
| 权限 | `0600`，启动时若权限过宽会在日志里告警 |
| 生效方式 | 保存即原子换 `atomic.Pointer` 快照；导出器每批读一次 |
| 在途批次 | 用旧配置发完，不重试、不串路 |
| 手工重载 | `kill -HUP <pid>`（重载失败保留旧快照） |
| 回滚 | 面板「恢复默认」回到环境变量；或直接改 `settings.json` 后 SIGHUP |

没写过的字段一律回落环境变量。页面上的「已覆盖 / 默认」标的就是这件事。

`compose` 的根文件系统是只读的，`data/` 是唯一可写卷：

```yaml
volumes:
  - ../data:/data
```

**这个目录里有明文密钥**，备份、打包、`git add` 都必须排除（`.gitignore` 已排除 `data/`、`deploy/data/`）。

## 2. 写令牌

查看面板沿用原有的查看口令（反代 Basic Auth 或 `LATTICE_UI_TOKEN`）。**写配置额外要求 `X-Write-Token`**，所以「只知道查看口令」改不了任何东西。

- 首次启动自动生成，明文只在启动日志里出现一次；页面上「重置令牌」会返回一次新令牌。
- 页面把令牌存在 `sessionStorage`，关标签页即失效。
- 令牌比较用常量时间，杜绝时序侧信道。

## 3. 两路面板

### OpenViking

| 字段 | 落盘键 | 说明 |
| --- | --- | --- |
| 服务地址 | `openviking.url` | 基址，不带路径 |
| API Key | `openviking.api_key` | 页面只显示「已设置/未设置」，留空表示保持不变 |
| 资源前缀 | `openviking.prefix` | 必须 `viking://` 开头；**改前缀不迁移旧资源** |
| 写入模式 | `openviking.mode` | `vectors_only` / `semantic_and_vectors` |
| 同步等待 | `openviking.wait` | 打开会拖住 worker，只用于排查 |
| 追加排除规则 | `openviking.exclude` | 每行一个，小写子串匹配 |

**排除规则**：`embed`、`embedding` 是锁定基线，页面上带锁、不可删；下面是可增删的追加项。匹配对象是 `gen_ai.request.model`，不区分大小写。这是为了挡住名字里不含 embed 的向量模型（`bge-m3`、`text2vec` 之类）——那类模型漏网，自激回路就会复活。

页面上还有：

- **试算**：填模型名，立刻告诉你会不会被排除、命中的哪条规则。
- **计数**：已排除条数、已写入条数、近 1 分钟写入、主要命中模型。
- **可疑模型**：没被挡住、但「只有 prompt token、没有 completion token」的模型频次榜，可一键加入排除。这是启发式，不自动加规则。
- **回路自检**：近 1 分钟写入量远超请求到达量时，页面顶部出黄条告警（只告警，不回滚）。

### Langfuse

只填域名即可，保存时自动补 `/api/public/otel/v1/traces`。Public/Secret Key 同为「留空保持不变」，页面只显示是否已设置。

## 4. 测试连接是只读的

- OpenViking：依次 GET `/api/v1/health` → `/health` → `/`，**绝不写入**。上次探针在真实资源目录留下 86 条噪声，不能再犯。
- Langfuse：GET `{origin}/api/public/health`。

返回 `401/403` 也算「可达」，会明确写「地址可达，鉴权未通过」。

## 5. 审计

每次保存记一条：时间、对象、动作、**变更的字段名**、备注。密钥只记字段名，不记值。保留最近 1000 条（内存 + `audit.jsonl`），面板显示 20 条。

## 6. 这不是「回路开关」

回路真正的根在 **OpenViking 自己的 embedding 上游**：如果它被指到 new-api，回路照样能起，跟本页规则无关。本页只管「shuttle 要不要把 embedding span 写进 OpenViking」。排障时按 [troubleshooting.md](troubleshooting.md) §回路的判定命令走一遍，别只看这里的规则表。

## 7. 常见问题

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| 保存返回 401 | 没填写令牌或令牌过期 | 页面顶部填令牌；忘了就从启动日志找，或改 `settings.json` 重启 |
| 保存返回 400 且提「有地址就必须配 API Key」 | 只填了地址 | 一起填密钥，或把地址清空来表示停用该路 |
| 保存后仍是旧地址 | 看的是在途批次 | 等几秒；确认 `settings.json` 已变 |
| 改了前缀后历史搜不到 | 旧资源留在旧路径 | 正常，前缀不迁移；要迁移得手工搬 |
| 重启后配置没了 | `data/` 没挂卷 | 检查 compose 的 `volumes` 与 `LATTICE_DATA_DIR` |
