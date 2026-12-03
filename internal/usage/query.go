package usage

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// Bucket 是一组用量汇总。Requests 按 request_id 去重，Calls 是上游调用次数。
type Bucket struct {
	Name         string `json:"name"`
	Requests     int64  `json:"requests"`
	Calls        int64  `json:"calls"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	UnknownOut   int64  `json:"unknown_output"`
	Quota        int64  `json:"quota"`
}

// PairBucket 是「渠道 × 模型」一行。
type PairBucket struct {
	Channel      string `json:"channel"`
	ChannelID    int    `json:"channel_id"`
	Model        string `json:"model"`
	Upstream     string `json:"upstream"`
	AutoRoute    bool   `json:"auto_route"`
	Requests     int64  `json:"requests"`
	Calls        int64  `json:"calls"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	UnknownOut   int64  `json:"unknown_output"`
	Quota        int64  `json:"quota"`

	// upstreams 是同一条「渠道 × 模型」下出现过的上游模型集合（仅内存聚合用）。
	upstreams map[string]struct{}
}

// SeriesPoint 是趋势线上的一天。
type SeriesPoint struct {
	Day     string `json:"day"`
	Input   int64  `json:"input_tokens"`
	Output  int64  `json:"output_tokens"`
	Quota   int64  `json:"quota"`
	Request int64  `json:"requests"`
}

// Result 是一次查询的全部产出。
type Result struct {
	From        string        `json:"from"`
	To          string        `json:"to"`
	Totals      Bucket        `json:"totals"`
	ByChannel   []Bucket      `json:"by_channel"`
	ByModel     []Bucket      `json:"by_model"`
	ByPair      []PairBucket  `json:"by_pair"`
	Series      []SeriesPoint `json:"series"`
	NonChat     []Bucket      `json:"non_chat"`
	NonChatPair []PairBucket  `json:"non_chat_pair"`
	Days        []string      `json:"days"`
	GeneratedAt int64         `json:"generated_at"`
}

// Query 读取 [from, to] 内的日文件并聚合。from/to 为 UTC 秒，含端点。
func (s *Store) Query(from, to int64) (*Result, error) {
	if from <= 0 {
		from = 0
	}
	if to <= 0 {
		to = time.Now().Unix()
	}
	if to < from {
		return nil, fmt.Errorf("结束时间早于开始时间")
	}

	res := &Result{
		From:        DayOf(from),
		To:          DayOf(to),
		GeneratedAt: time.Now().Unix(),
	}
	if from == 0 {
		res.From = ""
	}

	pair := map[string]*PairBucket{}
	chanAgg := map[int]*Bucket{}
	modelAgg := map[string]*Bucket{}
	dayAgg := map[string]*SeriesPoint{}
	seenByPair := map[string]map[string]struct{}{}
	seenGlobal := map[string]struct{}{}

	// 只读区间内实际存在的日文件；不按天穷举，也不扫全量历史。
	days, err := s.daysInRange(from, to)
	if err != nil {
		return nil, err
	}

	for _, day := range days {
		recs, err := s.LoadDay(day)
		if err != nil {
			return nil, err
		}
		if len(recs) == 0 {
			continue
		}
		res.Days = append(res.Days, day)
		for _, r := range recs {
			if r.T < from || r.T > to {
				continue
			}
			nonChat := IsNonChat(r.M)
			chName := r.Chn
			if chName == "" {
				chName = fmt.Sprintf("#%d", r.Ch)
			}

			// 全局去重：同一 rid 只算一次请求
			isNew := true
			if r.Rid != "" {
				if _, ok := seenGlobal[r.Rid]; ok {
					isNew = false
				} else {
					seenGlobal[r.Rid] = struct{}{}
				}
			}

			inc := func(b *Bucket) {
				b.Calls++
				if isNew {
					b.Requests++
				}
				b.InputTokens += int64(r.PT)
				if r.CT > 0 {
					b.OutputTokens += int64(r.CT)
				} else {
					b.UnknownOut++
				}
				b.Quota += int64(r.Q)
			}

			// 全局总量
			inc(&res.Totals)

			// 渠道
			cb := chanAgg[r.Ch]
			if cb == nil {
				cb = &Bucket{Name: chName}
				chanAgg[r.Ch] = cb
			}
			inc(cb)

			// 模型（非 chat 不进主模型排行）
			if !nonChat {
				mb := modelAgg[r.M]
				if mb == nil {
					mb = &Bucket{Name: r.M}
					modelAgg[r.M] = mb
				}
				inc(mb)
			}

			// 渠道 × 模型
			key := fmt.Sprintf("%d\x00%s", r.Ch, r.M)
			pb := pair[key]
			if pb == nil {
				pb = &PairBucket{
					Channel:   chName,
					ChannelID: r.Ch,
					Model:     r.M,
					AutoRoute: IsAutoRoute(r.M),
					upstreams: map[string]struct{}{},
				}
				pair[key] = pb
				seenByPair[key] = map[string]struct{}{}
			}
			if r.UM != "" && r.UM != r.M {
				pb.upstreams[r.UM] = struct{}{}
			}
			pb.Calls++
			if r.Rid != "" {
				if _, ok := seenByPair[key][r.Rid]; !ok {
					seenByPair[key][r.Rid] = struct{}{}
					pb.Requests++
				}
			} else {
				pb.Requests++
			}
			pb.InputTokens += int64(r.PT)
			if r.CT > 0 {
				pb.OutputTokens += int64(r.CT)
			} else {
				pb.UnknownOut++
			}
			pb.Quota += int64(r.Q)

			// 趋势
			sp := dayAgg[day]
			if sp == nil {
				sp = &SeriesPoint{Day: day}
				dayAgg[day] = sp
			}
			sp.Input += int64(r.PT)
			sp.Output += int64(r.CT)
			sp.Quota += int64(r.Q)
			if isNew {
				sp.Request++
			}
		}
	}

	res.ByChannel = bucketList(chanAgg)
	res.ByModel = bucketListByName(modelAgg)

	for _, pb := range pair {
		pb.Upstream = joinUpstreams(pb.upstreams)
		if IsNonChat(pb.Model) {
			res.NonChatPair = append(res.NonChatPair, *pb)
			continue
		}
		res.ByPair = append(res.ByPair, *pb)
	}
	sortPairs(res.ByPair)
	sortPairs(res.NonChatPair)

	for _, pb := range res.NonChatPair {
		res.NonChat = append(res.NonChat, Bucket{
			Name:         pb.Channel + " · " + pb.Model,
			Requests:     pb.Requests,
			Calls:        pb.Calls,
			InputTokens:  pb.InputTokens,
			OutputTokens: pb.OutputTokens,
			UnknownOut:   pb.UnknownOut,
			Quota:        pb.Quota,
		})
	}

	for _, sp := range dayAgg {
		res.Series = append(res.Series, *sp)
	}
	sort.Slice(res.Series, func(i, j int) bool { return res.Series[i].Day < res.Series[j].Day })

	return res, nil
}

func bucketList(m map[int]*Bucket) []Bucket {
	out := make([]Bucket, 0, len(m))
	for _, b := range m {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Quota == out[j].Quota {
			return out[i].InputTokens+out[i].OutputTokens > out[j].InputTokens+out[j].OutputTokens
		}
		return out[i].Quota > out[j].Quota
	})
	return out
}

func bucketListByName(m map[string]*Bucket) []Bucket {
	out := make([]Bucket, 0, len(m))
	for _, b := range m {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Quota == out[j].Quota {
			return out[i].InputTokens+out[i].OutputTokens > out[j].InputTokens+out[j].OutputTokens
		}
		return out[i].Quota > out[j].Quota
	})
	return out
}

// joinUpstreams 把同一「渠道 × 模型」下的上游模型拼成一个展示串，超过 3 个折叠为「等 N 个」。
func joinUpstreams(set map[string]struct{}) string {
	if len(set) == 0 {
		return ""
	}
	list := make([]string, 0, len(set))
	for k := range set {
		list = append(list, k)
	}
	sort.Strings(list)
	if len(list) > 3 {
		return fmt.Sprintf("%s 等 %d 个", strings.Join(list[:3], ", "), len(list))
	}
	return strings.Join(list, ", ")
}

func sortPairs(p []PairBucket) {
	sort.Slice(p, func(i, j int) bool {
		if p[i].Quota == p[j].Quota {
			return p[i].InputTokens+p[i].OutputTokens > p[j].InputTokens+p[j].OutputTokens
		}
		return p[i].Quota > p[j].Quota
	})
}

func firstDay(from int64) string {
	if from <= 0 {
		return "1970-01-01"
	}
	return DayOf(from)
}

func nextDay(day string) string {
	t, err := time.ParseInLocation("2006-01-02", day, cst)
	if err != nil {
		return "9999-12-31"
	}
	return t.AddDate(0, 0, 1).Format("2006-01-02")
}

// daysInRange 列出目录里落在 [from, to] 的日文件名，升序。
func (s *Store) daysInRange(from, to int64) ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	lo, hi := DayOf(from), DayOf(to)
	if from <= 0 {
		lo = ""
	}
	days := make([]string, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		day := strings.TrimSuffix(name, ".jsonl")
		if len(day) != 10 {
			continue
		}
		if lo != "" && day < lo {
			continue
		}
		if day > hi {
			continue
		}
		days = append(days, day)
	}
	sort.Strings(days)
	return days, nil
}
