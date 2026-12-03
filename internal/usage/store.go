package usage

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// queueSize 是写队列容量。满了就丢并计数，绝不反压采集路径。
	queueSize = 4096
	// flushEvery / flushBatch 控制落盘节奏：1 秒或攒够 512 行。
	flushEvery = time.Second
	flushBatch = 512
	// seenTTL 是去重表保留窗口：超过这个时长的 rid 会被清掉。
	seenTTL = 72 * time.Hour
	// seenCap 是去重表上限，防止意外时无限增长。
	seenCap = 400000
)

// Store 负责把 Record 追加到按天切分的 JSONL，并按 request_id 去重。
type Store struct {
	dir string
	log *slog.Logger

	q       chan Record
	stop    chan struct{}
	done    chan struct{}
	closer  sync.Once
	dropped atomic.Int64
	written atomic.Int64

	mu   sync.Mutex
	seen map[string]int64 // rid -> 首次看到的时间戳（UTC 秒）
}

// New 创建存储。目录不存在时自动建。
func New(dir string, log *slog.Logger) (*Store, error) {
	path := filepath.Join(dir, "usage")
	if err := os.MkdirAll(path, 0o755); err != nil {
		return nil, fmt.Errorf("创建用量目录失败: %w", err)
	}
	s := &Store{
		dir:  path,
		log:  log,
		q:    make(chan Record, queueSize),
		stop: make(chan struct{}),
		done: make(chan struct{}),
		seen: make(map[string]int64, 4096),
	}
	go s.loop()
	return s, nil
}

// Dir 返回按天文件所在目录。
func (s *Store) Dir() string { return s.dir }

// Record 入队一条。非阻塞：队列满直接丢弃并计数。
func (s *Store) Record(r Record) {
	if r.T == 0 {
		r.T = time.Now().Unix()
	}
	if r.Src == "" {
		r.Src = "push"
	}
	if r.Rid != "" && !s.claim(r.Rid, r.T) {
		return // 重复的 request_id：同步与实时写同一份数据时的常态
	}
	select {
	case s.q <- r:
	default:
		s.dropped.Add(1)
	}
}

// claim 在去重表里占位。返回 false 表示这条已经写过。
func (s *Store) claim(rid string, ts int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[rid]; ok {
		return false
	}
	if len(s.seen) >= seenCap {
		s.pruneLocked(ts - int64(seenTTL/time.Second))
	}
	s.seen[rid] = ts
	return true
}

func (s *Store) pruneLocked(before int64) {
	for k, v := range s.seen {
		if v < before {
			delete(s.seen, k)
		}
	}
}

func (s *Store) loop() {
	defer close(s.done)
	t := time.NewTicker(flushEvery)
	defer t.Stop()

	buf := make([]Record, 0, flushBatch)
	flush := func() {
		if len(buf) == 0 {
			return
		}
		s.write(buf)
		buf = buf[:0]
	}

	for {
		select {
		case r := <-s.q:
			buf = append(buf, r)
			if len(buf) >= flushBatch {
				flush()
			}
		case <-t.C:
			flush()
		case <-s.stop:
			for {
				select {
				case r := <-s.q:
					buf = append(buf, r)
				default:
					flush()
					return
				}
			}
		}
	}
}

// write 按记录所属自然日分组追加，避免每条都开关文件。
func (s *Store) write(recs []Record) {
	groups := make(map[string][]Record, 2)
	for _, r := range recs {
		groups[r.Day()] = append(groups[r.Day()], r)
	}
	days := make([]string, 0, len(groups))
	for d := range groups {
		days = append(days, d)
	}
	sort.Strings(days)

	for _, day := range days {
		path := filepath.Join(s.dir, day+".jsonl")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			s.dropped.Add(int64(len(groups[day])))
			s.log.Error("打开用量文件失败", "path", path, "err", err)
			continue
		}
		w := bufio.NewWriterSize(f, 64<<10)
		for _, r := range groups[day] {
			b, err := json.Marshal(r)
			if err != nil {
				continue
			}
			if _, err := w.Write(append(b, '\n')); err != nil {
				break
			}
		}
		if err := w.Flush(); err != nil {
			s.log.Error("写入用量文件失败", "path", path, "err", err)
		}
		if err := f.Close(); err != nil {
			s.log.Error("关闭用量文件失败", "path", path, "err", err)
		}
		s.written.Add(int64(len(groups[day])))
	}
}

// Stats 是写入侧的计数。
type Stats struct {
	Written int64 `json:"written"`
	Dropped int64 `json:"dropped"`
	Queued  int   `json:"queued"`
}

// Stats 返回写入计数与队列深度。
func (s *Store) Stats() Stats {
	return Stats{Written: s.written.Load(), Dropped: s.dropped.Load(), Queued: len(s.q)}
}

// Close 冲刷队列后退出。可重复调用。
func (s *Store) Close() {
	s.closer.Do(func() {
		close(s.stop)
		<-s.done
	})
}

// ResetSeen 清空去重表，供「重新同步」时使用（同步本身不会重复写，
// 但极端情况下需要强制重放）。
func (s *Store) ResetSeen() {
	s.mu.Lock()
	s.seen = make(map[string]int64, 4096)
	s.mu.Unlock()
}

// LoadDay 读取某一天的全部记录，供回填核对与聚合使用。
func (s *Store) LoadDay(day string) ([]Record, error) {
	path := filepath.Join(s.dir, strings.TrimSpace(day)+".jsonl")
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	out := make([]Record, 0, 256)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var r Record
		if err := json.Unmarshal(line, &r); err != nil {
			continue // 半行或坏行：跳过，不让一行毁掉一整天
		}
		out = append(out, r)
	}
	return out, sc.Err()
}
