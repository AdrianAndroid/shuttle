# 014 · 浮层片段显示重点字段

## 为什么

012 上线后用户反馈：「怎么悬浮给人的感觉全是一个内容」。实测确认：new-api 发的是 OTLP JSON，012 直接截取可打印段，于是每条的开头都是

```
{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"new-api"}},...
```

这一段是所有包共有的样板，真正有差异的 `model`、`session.id`、`span 名` 全在 300 字符之外，被截断吃掉了。等于每条看起来一模一样。

## 做什么

- `PreviewOf` 先判 payload 形态：
  - JSON（`{` / `[` 开头且能解析）→ `jsonDigest`：遍历 JSON，把 OTLP 的 `{"key":"…","value":{"stringValue":"…"}}` 属性对还原成 `key=value`，只保留关注字段（`service.name`、`gen_ai.request.model`、`session.id`、`user.id`、`http.route`、`name` 等），最多 8 项，`name` 按路径区分成 `span=` / `scope=`。输出 `service.name=new-api · gen_ai.request.model=ark-code-latest · span=chat`。
  - 否则（protobuf）→ 沿用连续可打印段，用 ` | ` 连接。
  - JSON 解析成功但没有命中字段 → 退回可打印段兜底，不返回空。
- `PreviewMax` 160 → 320：JSON 摘要是紧凑的，值得多放几项；protobuf 也能多看两段。
- 浮层：最大宽度 380 → `min(560px, 86vw)`，片段改为 `word-break:break-word`，顶部加「消息体」小标题。

## 不做

- 不解析 trace_id / span_id 之外的二进制结构，也不解 OTLP 完整语义（保持热路径只做一次遍历）。
- 不在浮层里做滚动条（`pointer-events:none`，滚不了），靠截断控制高度。
