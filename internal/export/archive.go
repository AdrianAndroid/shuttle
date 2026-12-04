// Package export 实现各路下游。archive 是本地的兜底：进来的每一条都留一份原始字节。
package export

import (
	"compress/gzip"
	"context"
	"io"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adrianandroid/lattice/shuttle/internal/route"
)

// Archive 把每条进站数据原样写到本地磁盘，永久保留。
//
// 它不解析、不转换、不筛选：body 原样落盘，加一行头信息。
// 用途：① 任何时候都能回答「某天的数据还在不在」
//      ② 以后接新的分析服务，可以按日期重放历史
type Archive struct {
	Dir      string
	Enabled  bool
	Compress bool
	MaxBytes int64

	bytesTotal atomic.Int64
	warned     atomic.Bool

	mu     sync.Mutex
	files  int64
	day    string
	dayNum int64
}

// NewArchive 构造存档 sink。maxBytes 只用于告警，不触发删除。
func NewArchive(dir string, enabled, compress bool, maxBytes int64) *Archive {
	a := &Archive{Dir: dir, Enabled: enabled, Compress: compress, MaxBytes: maxBytes}
	if enabled {
		a.bytesTotal.Store(scanSize(dir))
	}
	return a
}

// Name 实现 route.Exporter。
func (a *Archive) Name() string { return "archive" }

// Export 落一份原始数据：<dir>/YYYY/MM/DD/<source>-<kind>-<HHMMSS>-<id>.json.gz
func (a *Archive) Export(_ context.Context, j *route.Job) error {
	if !a.Enabled {
		return route.ErrSkip
	}
	at := j.ReceivedAt
	if at.IsZero() {
		at = time.Now()
	}
	dir := filepath.Join(a.Dir, at.Format("2006"), at.Format("01"), at.Format("02"))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	ext := ".json.gz"
	if !a.Compress {
		ext = ".json"
	}
	name := fmt.Sprintf("%s-%s-%s-%s%s",
		safe(j.Source), safe(j.Kind), at.Format("150405"), safe(j.ID), ext)
	path := filepath.Join(dir, name)

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	var w io.Writer = f
	var zw *gzip.Writer
	if a.Compress {
		zw = gzip.NewWriter(f)
		w = zw
	}
	closeW := func() error {
		if zw != nil {
			return zw.Close()
		}
		return nil
	}
	head := map[string]any{
		"id":           j.ID,
		"kind":         j.Kind,
		"source":       j.Source,
		"path":         j.Path,
		"content_type": j.ContentType,
		"received_at":  at.Format(time.RFC3339Nano),
		"bytes":        len(j.Body),
	}
	enc := json.NewEncoder(w)
	if err := enc.Encode(head); err != nil {
		closeW()
		f.Close()
		os.Remove(path)
		return err
	}
	if _, err := w.Write(j.Body); err != nil {
		closeW()
		f.Close()
		os.Remove(path)
		return err
	}
	if err := closeW(); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}

	n := a.bytesTotal.Add(int64(len(j.Body)))
	if a.MaxBytes > 0 && n > a.MaxBytes && !a.warned.Swap(true) {
		// 只告警，不删：用户的取向是「不怕冗余怕少」。
		fmt.Fprintf(os.Stderr, "archive 已超过告警线: %d > %d\n", n, a.MaxBytes)
	}
	a.bumpDay(at)
	return nil
}

// Detail 返回面板需要的统计。
func (a *Archive) Detail() map[string]any {
	a.mu.Lock()
	files, day, dayNum := a.files, a.day, a.dayNum
	a.mu.Unlock()
	return map[string]any{
		"enabled":     a.Enabled,
		"dir":         a.Dir,
		"bytes_total": a.bytesTotal.Load(),
		"max_bytes":   a.MaxBytes,
		"over_limit":  a.MaxBytes > 0 && a.bytesTotal.Load() > a.MaxBytes,
		"files_total": files,
		"files_today": dayNum,
		"today":       day,
	}
}

func (a *Archive) bumpDay(at time.Time) {
	day := at.Format("2006-01-02")
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.day != day {
		a.day = day
		a.dayNum = 0
	}
	a.dayNum++
	a.files++
}

func safe(s string) string {
	if s == "" {
		return "unknown"
	}
	r := strings.NewReplacer("/", "_", " ", "_", "\\", "_", ":", "_")
	return r.Replace(s)
}

// scanSize 启动时扫一遍已有存档，让累计值接着上次算。
func scanSize(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}
