package dashboard

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// handleUsage 返回区间内的渠道×模型用量。
//
// 参数二选一：
//   - from=YYYY-MM&to=YYYY-MM（自然月，闭区间；跨月就是起止不同）
//   - from_ts=&to_ts=（UTC 秒，给自定义区间留的口子）
//
// 缺省时按「本月」。
func (s *Server) handleUsage(w http.ResponseWriter, r *http.Request) {
	if s.usage == nil {
		writeErr(w, http.StatusServiceUnavailable, "用量统计未启用")
		return
	}
	q := r.URL.Query()
	from, to, err := parseUsageRange(q.Get("from"), q.Get("to"), q.Get("from_ts"), q.Get("to_ts"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	res, err := s.usage.Query(from, to)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, res)
}

// handleUsageStatus 返回同步状态与写入侧计数。
func (s *Server) handleUsageStatus(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"enabled": s.usage != nil}
	if s.usage != nil {
		out["store"] = s.usage.Stats()
	}
	if s.syncer != nil {
		out["sync"] = s.syncer.Status()
	}
	writeJSON(w, out)
}

// handleUsageSync 触发一次手动同步。放到后台跑，接口立刻返回。
func (s *Server) handleUsageSync(w http.ResponseWriter, r *http.Request) {
	if !s.requireWrite(w, r) {
		return
	}
	if s.syncer == nil {
		writeErr(w, http.StatusServiceUnavailable, "同步未配置")
		return
	}
	from := int64(0)
	if v := r.URL.Query().Get("from_ts"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			from = n
		}
	}
	if from == 0 {
		// 默认从「上次同步点」往后；没有记录就从头（接口会告诉最早一条是什么时候）。
		from = s.syncer.Status().LastTo
	}
	to := time.Now().Unix()
	if v := r.URL.Query().Get("to_ts"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			to = n
		}
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		if err := s.syncer.Run(ctx, from, to); err != nil {
			// 状态里已经记了 last_error，页面会显示。
			return
		}
	}()

	writeJSON(w, map[string]any{"ok": true, "started": true, "from_ts": from, "to_ts": to})
}

// parseUsageRange 把月份或时间戳解析成 UTC 秒闭区间。
func parseUsageRange(from, to, fromTS, toTS string) (int64, int64, error) {
	if fromTS != "" || toTS != "" {
		var f, t int64
		var err error
		if fromTS != "" {
			if f, err = strconv.ParseInt(fromTS, 10, 64); err != nil {
				return 0, 0, err
			}
		}
		if toTS != "" {
			if t, err = strconv.ParseInt(toTS, 10, 64); err != nil {
				return 0, 0, err
			}
		}
		if t == 0 {
			t = time.Now().Unix()
		}
		return f, t, nil
	}

	loc := time.FixedZone("CST", 8*3600)
	now := time.Now().In(loc)
	if strings.TrimSpace(from) == "" {
		from = now.Format("2006-01")
	}
	if strings.TrimSpace(to) == "" {
		to = from
	}
	start, err := time.ParseInLocation("2006-01", from, loc)
	if err != nil {
		return 0, 0, err
	}
	endMonth, err := time.ParseInLocation("2006-01", to, loc)
	if err != nil {
		return 0, 0, err
	}
	end := endMonth.AddDate(0, 1, 0).Add(-time.Second)
	return start.Unix(), end.Unix(), nil
}
