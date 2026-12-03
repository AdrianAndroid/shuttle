# 015 · 任务清单

- [x] `promptOf`：从请求镜像取最后一条 user content（字符串 / 分段数组）
- [x] `answerOf`：JSON 与 SSE 两种响应都认，正文优先、reasoning 兜底
- [x] 片段顺序改为「提问 → 回答 → 元数据」，PreviewMax 520
- [x] 部署后发非流式与流式请求，确认浮层出现提问与回答
