package usage

import (
	"context"
	"log/slog"
	"time"
)

// Scheduler 每天 03:10（北京时间）同步前一天的日志。
// 只是兜底：实时埋点正常时它不会补进任何新行（去重后自然为空）。
type Scheduler struct {
	Syncer *Syncer
	Log    *slog.Logger
}

// Start 启动后台循环，随进程退出。
func (s *Scheduler) Start(ctx context.Context) {
	if s.Syncer == nil {
		return
	}
	go func() {
		for {
			wait := untilNext(3, 10)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}

			now := time.Now().In(cst)
			yesterday := now.AddDate(0, 0, -1)
			from := time.Date(yesterday.Year(), yesterday.Month(), yesterday.Day(), 0, 0, 0, 0, cst).Unix()
			to := from + 86400 - 1
			if err := s.Syncer.Run(ctx, from, to); err != nil {
				s.Log.Warn("每日用量同步失败", "from", from, "to", to, "err", err)
				continue
			}
			s.Log.Info("每日用量同步完成", "from", from, "to", to, "added", s.Syncer.added.Load())
		}
	}()
}

// untilNext 计算距离下一次 hour:minute 的等待时长。
func untilNext(hour, minute int) time.Duration {
	now := time.Now().In(cst)
	next := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, cst)
	if !next.After(now) {
		next = next.AddDate(0, 0, 1)
	}
	return next.Sub(now)
}
