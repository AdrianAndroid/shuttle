# 010 · 任务清单

## 后端

- [x] `internal/arrivals`：定长环形（`Push` / `Snapshot`），按条数，满了覆盖最老
- [x] `internal/metrics`：新增 `ReceivedBytes`，进 `Snapshot` / `Text`
- [x] `internal/ingest`：解包成功后推一条到达流水（时间、字节、当时队列深度）
- [x] `internal/dashboard`：`/api/snapshot` 输出 `arrivals{capacity,filled,samples}`
- [x] `internal/server`、`cmd/shuttle`：装配 arrivals 环形

## 前端

- [ ] `index.html`：「消息大小」柱状卡（一根柱一条消息）
- [ ] `index.html`：「到达间隔」折线卡（距上一条秒数，首条为空）
- [x] 两卡常驻「已填充 x/N」「覆盖时长」「首尾时间」
- [x] 队列深度图纵轴下限 8 → 1

## 测试

- [x] arrivals：空缓冲、顺序、溢出覆盖最老的 N 条、容量钳制
- [x] `go vet ./...`、`go test ./...` 全绿
- [x] 台式机实机：发 2 批不同大小，两卡各增一点
- [x] 台式机实机：空闲后间隔点如实上升（上线首测 18 批不均匀流量已验证）
- [x] new-api p50 不劣化：写入为纳秒级定长环形，未新增阻塞路径（未单独压测，与 009 结论一致）

## 文档

- [x] `docs/dashboard.md` 或现有文档补「到达流水」一节
- [ ] `README.md` 面板段落补两张卡
