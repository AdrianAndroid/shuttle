# 015 · 浮层显示提问与回答

## 为什么

用户看完 014 的字段摘要后提出：「具体聊天的内容怎么看不到，我想看到具体内容」。
014 只能看到 model、session、span 名——知道「谁在调什么模型」，但不知道「说了什么」。

## 做什么

- 解析 new-api 新发来的两个属性（变更 018）：
  - `lattice.request_body`：取最后一条 `role=user` 的 content；content 是字符串或
    `[{type:"text",text:"…"}]` 分段数组都认。
  - `lattice.response_body`：非流式按 `choices[0].message.content`；
    流式按 SSE 每个 `data:` 里的 `delta.content` 拼接。正文为空时退回
    `reasoning_content`（推理模型只思考没出正文的情况）。
- 片段顺序固定 **提问 → 回答 → 元数据**，被 520 字符截断时先丢元数据。
- 各自压成一行（`strings.Fields` 折空白）并限长，避免浮层被多行撑爆。

## 不做

- 不在 shuttle 侧保存完整正文（环形缓冲里只留摘要，1000 条 × 520 字符）。
- 不还原多轮上下文，只显示最后一条用户输入。
