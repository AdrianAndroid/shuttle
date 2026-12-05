package route

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// SpoolStat 是一条泳道落盘积压的瞬时值。
type SpoolStat struct {
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

// spoolQueue 把队列装不下的批次写到磁盘，后台补投。
//
// 目录布局：<dir>/<lane>/<unixnano>-<id>.job
// 文件内容：一行 JSON 头 + \n + 原始 body。
// 写盘在独立 goroutine 里做，绝不在接收请求的协程里落磁盘。
type spoolQueue struct {
	dir      string
	lane     string
	maxBytes int64
	ttl      time.Duration
	log      *slog.Logger

	ch     chan *Job
	stopCh chan struct{}
	wg     sync.WaitGroup

	mu     sync.Mutex
	files  int
	bytes  int64
	lastAt time.Time
}

func newSpoolQueue(dir, lane string, maxBytes int64, ttl time.Duration, log *slog.Logger) *spoolQueue {
	q := &spoolQueue{
		dir:      filepath.Join(dir, lane),
		lane:     lane,
		maxBytes: maxBytes,
		ttl:      ttl,
		log:      log,
		ch:       make(chan *Job, 4096),
		stopCh:   make(chan struct{}),
	}
	if err := os.MkdirAll(q.dir, 0o755); err != nil {
		log.Warn("创建 spool 目录失败，本路退化为直接丢弃", "lane", lane, "err", err)
		return nil
	}
	q.refresh()
	return q
}

// save 非阻塞排队写盘。写不进去说明连磁盘都跟不上，只能丢。
func (q *spoolQueue) save(j *Job) {
	if q == nil {
		return
	}
	select {
	case q.ch <- j:
	default:
		q.log.Warn("spool 缓冲已满，丢弃", "lane", q.lane)
	}
}

// start 起写盘 goroutine 与定时补投。
func (q *spoolQueue) start(r *Router, l *lane) {
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		tick := time.NewTicker(60 * time.Second)
		defer tick.Stop()
		for {
			select {
			case j := <-q.ch:
				q.write(j)
			case <-tick.C:
				q.drain(r, l)
				q.prune()
			case <-q.stopCh:
				// 退出前把缓冲写完，剩下的留在磁盘上由下次启动补投。
				for {
					select {
					case j := <-q.ch:
						q.write(j)
					default:
						return
					}
				}
			}
		}
	}()
}

func (q *spoolQueue) stop() {
	if q == nil {
		return
	}
	close(q.stopCh)
	q.wg.Wait()
}

// write 原子落盘：先写 .tmp 再 rename，避免半截文件被补投。
func (q *spoolQueue) write(j *Job) {
	name := fmt.Sprintf("%020d-%s.job", j.ReceivedAt.UnixNano(), j.ID)
	final := filepath.Join(q.dir, name)
	tmp := final + ".tmp"

	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		q.log.Warn("spool 打开失败", "lane", q.lane, "err", err)
		return
	}
	head := jobHeader{
		ID:          j.ID,
		Kind:        j.Kind,
		Source:      j.Source,
		Path:        j.Path,
		ContentType: j.ContentType,
		ReceivedAt:  j.ReceivedAt,
		Bytes:       len(j.Body),
	}
	enc := json.NewEncoder(f)
	if err := enc.Encode(head); err != nil {
		f.Close()
		os.Remove(tmp)
		return
	}
	if _, err := f.Write(j.Body); err != nil {
		f.Close()
		os.Remove(tmp)
		return
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, final); err != nil {
		os.Remove(tmp)
		q.log.Warn("spool 落盘失败", "lane", q.lane, "err", err)
		return
	}
	q.mu.Lock()
	q.files++
	q.bytes += int64(len(j.Body)) + 256
	q.mu.Unlock()
}

type jobHeader struct {
	ID          string    `json:"id"`
	Kind        string    `json:"kind"`
	Source      string    `json:"source"`
	Path        string    `json:"path"`
	ContentType string    `json:"content_type"`
	ReceivedAt  time.Time `json:"received_at"`
	Bytes       int       `json:"bytes"`
}

// isBusy 判断错误是否为「资源正被写入」的瞬时冲突，可安全重试。
func isBusy(err error) bool {
	s := err.Error()
	return strings.Contains(s, "CONFLICT") || strings.Contains(s, "path_busy")
}

// drain 按时间顺序补投。一条失败就停，避免下游还挂着时把 spool 读空。
func (q *spoolQueue) drain(r *Router, l *lane) {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".job") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	for _, name := range names {
		j, err := q.read(filepath.Join(q.dir, name))
		if err != nil {
			q.log.Warn("spool 文件损坏，删除", "file", name, "err", err)
			os.Remove(filepath.Join(q.dir, name))
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), l.timeout)
		err = l.exporter.Export(ctx, j)
		cancel()
		if err != nil {
			// 资源忙（409 CONFLICT）是并发写同一 URI 造成的瞬时冲突，
			// 跳过本文件继续补投后续项，下一轮再重试，避免一个热点把整条队列堵住。
			if isBusy(err) {
				q.log.Warn("spool 补投遇资源忙，跳过待下轮", "lane", q.lane, "file", name, "err", err)
				continue
			}
			q.log.Warn("spool 补投失败，保留待下次", "lane", q.lane, "file", name, "err", err)
			return
		}
		os.Remove(filepath.Join(q.dir, name))
	}
	q.refresh()
}

func (q *spoolQueue) read(path string) (*Job, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReader(f)
	var head jobHeader
	line, err := br.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(line, &head); err != nil {
		return nil, err
	}
	body, err := io.ReadAll(br)
	if err != nil {
		return nil, err
	}
	j := &Job{
		ID:          head.ID,
		Kind:        head.Kind,
		Source:      head.Source,
		Path:        head.Path,
		ContentType: head.ContentType,
		ReceivedAt:  head.ReceivedAt,
		Body:        body,
	}
	if j.ReceivedAt.IsZero() {
		j.ReceivedAt = time.Now()
	}
	return j, nil
}

// prune 按容量与时间清理最老的文件。用户要求「不怕冗余怕少」，
// 所以这里的上限给得很宽，只在真的写爆时才动。
func (q *spoolQueue) prune() {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return
	}
	type item struct {
		name string
		size int64
		mod  time.Time
	}
	var items []item
	var total int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".job") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		items = append(items, item{e.Name(), info.Size(), info.ModTime()})
		total += info.Size()
	}
	sort.Slice(items, func(i, j int) bool { return items[i].name < items[j].name })
	now := time.Now()
	for _, it := range items {
		expired := q.ttl > 0 && now.Sub(it.mod) > q.ttl
		over := q.maxBytes > 0 && total > q.maxBytes
		if !expired && !over {
			break
		}
		os.Remove(filepath.Join(q.dir, it.name))
		total -= it.size
	}
	q.refresh()
}

func (q *spoolQueue) refresh() {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return
	}
	var files int
	var bytes int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".job") {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		files++
		bytes += info.Size()
	}
	q.mu.Lock()
	q.files, q.bytes = files, bytes
	q.mu.Unlock()
}

func (q *spoolQueue) stat() SpoolStat {
	q.mu.Lock()
	defer q.mu.Unlock()
	return SpoolStat{Files: q.files, Bytes: q.bytes}
}
