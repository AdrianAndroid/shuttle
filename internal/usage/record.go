// Package usage 把每次转发留下的一条用量事实落成按天切分的 JSONL，
// 供面板按渠道 / 模型 / 渠道×模型聚合（openspec 016）。
//
// 设计边界：
//
//	不阻塞采集   → 写队列满就丢，计数不反压
//	不做金额换算 → 只存 new-api 的 quota 原值
//	不估缺失值   → 上游没回 usage 就记 0，页面标「未知」
//	不读数据库   → 只读自己目录下的日文件
package usage

import (
	"strings"
	"time"
)

// Record 是一行用量的最小事实集。
type Record struct {
	T   int64  `json:"t"`             // UTC 秒
	Rid string `json:"rid,omitempty"` // request_id，去重键
	Ch  int    `json:"ch,omitempty"`
	Chn string `json:"chn,omitempty"`
	M   string `json:"m,omitempty"`  // 请求模型名
	UM  string `json:"um,omitempty"` // 上游模型名（映射后）
	PT  int    `json:"pt,omitempty"`
	CT  int    `json:"ct,omitempty"`
	Q   int    `json:"q,omitempty"`
	ST  bool   `json:"st,omitempty"`
	MS  int    `json:"ms,omitempty"`
	OK  bool   `json:"ok"`
	Src string `json:"src,omitempty"`
}

// Day 返回记录所属的自然日（固定 UTC+8，和用户看到的日期一致）。
func (r Record) Day() string {
	return DayOf(r.T)
}

// cst 是统计用的固定时区：日切按北京时间，不受容器本地时区影响。
var cst = time.FixedZone("CST", 8*3600)

// DayOf 把 UTC 秒换成北京时间下的 YYYY-MM-DD。
func DayOf(ts int64) string {
	return time.Unix(ts, 0).In(cst).Format("2006-01-02")
}

// MonthOf 把 UTC 秒换成北京时间下的 YYYY-MM。
func MonthOf(ts int64) string {
	return time.Unix(ts, 0).In(cst).Format("2006-01")
}

// nonChatMarkers 是「不是对话 token」的模型名特征。命中即归到单独视图，
// 不参与 chat 排行（用户确认：默认折叠）。
var nonChatMarkers = []string{
	"embed", "rerank", "reranker",
	"seedream", "seedance", "seededit", "kolors",
	"tts", "whisper", "audio", "speech",
	"image", "video",
}

// IsNonChat 判断一条记录是否属于非对话类（向量、重排、图像、视频、语音）。
func IsNonChat(model string) bool {
	m := strings.ToLower(model)
	for _, k := range nonChatMarkers {
		if strings.Contains(m, k) {
			return true
		}
	}
	return false
}

// IsAutoRoute 标记火山 Coding Plan 这类「一个名字背后换模型」的自动路由。
func IsAutoRoute(model string) bool {
	return strings.Contains(strings.ToLower(model), "ark-code-latest")
}
