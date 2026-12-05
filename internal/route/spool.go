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
	Dead  int   `json:"dead"`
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
	dead   int
	fails  map[string]int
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
		fails:    make(map[string]int),
	}
	if err := os.MkdirAll(q.dir, 0o755); err != nil {
		log.Warn("创建 spool 目录失败，本路退化为直接丢弃", "lane", lane, "err", err)
		return nil
	}
	q.refresh()
	return q
}

// save 非阻塞排队写盘。写不进去说明连磁盘都跟不上，只能丢。
func (q *spoolQueue) save(j *Job) bool {
	if q == nil {
		return false
	}
	select {
	case q.ch <- j:
		return true
	default:
		q.log.Warn("spool 缓冲已满，丢弃", "lane", q.lane)
		return false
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

	sent := 0
	poisons := 0
	for _, name := range names {
		if sent >= maxDrainPerRound {
			q.log.Info("spool 本轮补投达到上限，剩余留待下轮", "lane", q.lane, "sent", sent)
			break
		}
		if poisons >= maxPoisonPerRound {
			q.log.Warn("单轮毒丸过多，疑似下游配置问题，本轮停止", "lane", q.lane, "poisons", poisons)
			break
		}
		path := filepath.Join(q.dir, name)
		j, err := q.read(path)
		if err != nil {
			q.log.Warn("spool 文件损坏，删除", "file", name, "err", err)
			os.Remove(path)
			delete(q.fails, name)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), l.timeout)
		err = l.exporter.Export(ctx, j)
		cancel()

		if err == nil {
			os.Remove(path)
			delete(q.fails, name)
			sent++
			continue
		}
		if isBusy(err) {
			delete(q.fails, name)
			q.log.Warn("spool 补投遇资源忙，跳过待下轮", "lane", q.lane, "file", name, "err", err)
			continue
		}
		if !isPoison(err) {
			q.log.Warn("spool 补投失败，保留待下次", "lane", q.lane, "file", name, "err", err)
			break
		}
		poisons++
		q.fails[name]++
		if q.fails[name] >= maxPoisonFails {
			q.quarantine(name, err)
			delete(q.fails, name)
			continue
		}
		q.log.Warn("spool 补投遇单条错误，累计失败", "lane", q.lane, "file", name, "fails", q.fails[name], "err", err)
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
	q.pruneDead()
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
	var dead int
	if de, err := os.ReadDir(filepath.Join(q.dir, "dead")); err == nil {
		for _, e := range de {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".job") {
				dead++
			}
		}
	}
	q.mu.Lock()
	q.files, q.bytes, q.dead = files, bytes, dead
	q.mu.Unlock()
}

func (q *spoolQueue) stat() SpoolStat {
	q.mu.Lock()
	defer q.mu.Unlock()
	return SpoolStat{Files: q.files, Bytes: q.bytes, Dead: q.dead}
}

// 补投策略：单轮上限、毒丸阈值、单轮毒丸上限。
const (
	maxDrainPerRound  = 50
	maxPoisonFails    = 5
	maxPoisonPerRound = 10
)

// isPoison 判断错误是否属于「这一份数据本身有问题」，重试也不会好。
// 只认明确的单文件错误；401/403、5xx、网络错误、409 都不算，
// 否则下游整体宕机时会把整堆积压误判成坏数据。
func isPoison(err error) bool {
	s := err.Error()
	for _, code := range []string{"返回 400", "返回 404", "返回 413", "返回 415", "返回 422"} {
		if strings.Contains(s, code) {
			return true
		}
	}
	return strings.Contains(s, "解码") || strings.Contains(s, "构造写入体失败") || strings.Contains(s, "构造请求失败")
}

// quarantine 把确认有问题的文件移入 dead/，不阻塞后续补投。
func (q *spoolQueue) quarantine(name string, err error) {
	deadDir := filepath.Join(q.dir, "dead")
	if mkErr := os.MkdirAll(deadDir, 0o755); mkErr != nil {
		q.log.Warn("毒丸隔离目录创建失败，删除该文件", "lane", q.lane, "file", name, "err", mkErr)
		os.Remove(filepath.Join(q.dir, name))
		return
	}
	if mvErr := os.Rename(filepath.Join(q.dir, name), filepath.Join(deadDir, name)); mvErr != nil {
		q.log.Warn("毒丸移入 dead 失败，删除该文件", "lane", q.lane, "file", name, "err", mvErr)
		os.Remove(filepath.Join(q.dir, name))
		return
	}
	q.mu.Lock()
	q.dead++
	q.mu.Unlock()
	q.log.Warn("毒丸已隔离", "lane", q.lane, "file", name, "err", err, "threshold", maxPoisonFails)
}

// pruneDead 清理隔离目录里超过 ttl 的文件，避免无限增长。
func (q *spoolQueue) pruneDead() {
	if q.ttl <= 0 {
		return
	}
	entries, err := os.ReadDir(filepath.Join(q.dir, "dead"))
	if err != nil {
		return
	}
	now := time.Now()
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		if now.Sub(info.ModTime()) > q.ttl {
			os.Remove(filepath.Join(q.dir, "dead", e.Name()))
		}
	}
}
