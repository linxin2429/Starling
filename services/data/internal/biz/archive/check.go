package archive

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Status 与核销接口的四种确定性结论逐项对应。
type Status int32

// Unknown 表示无法完整读取，不能推断未归档。
const (
	Match Status = iota + 1
	Missing
	Conflict
	Unknown
)

// Digest 只包含原主键和当初收到的消息字节摘要。
type Digest struct {
	query.Cursor
	SHA256 string
}

// CheckID 只在本批请求内使用。
type CheckID struct {
	ID uint32
	Digest
}

// DigestRead 对已知的规则、UTC 日与 mid 集合做有界核销。
type DigestRead struct {
	TenantID, RuleID uuid.UUID
	query.Range
	IDs []uuid.UUID
}

func digestValid(v string) bool {
	if len(v) != 64 || strings.ToLower(v) != v {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

func request(tenant, rule uuid.UUID, items []CheckID, now time.Time) (DigestRead, error) {
	if len(items) < 1 || len(items) > 100 || tenant == uuid.Nil || rule == uuid.Nil {
		return DigestRead{}, invalid("无效的核销范围")
	}
	r := DigestRead{TenantID: tenant, RuleID: rule, IDs: make([]uuid.UUID, len(items))}
	day := items[0].TS.UTC().Truncate(24 * time.Hour)
	ids := make(map[uuid.UUID]bool, len(items))
	var checks [101]bool
	for i, x := range items {
		if !validKey(x, checks[:], ids) {
			return DigestRead{}, invalid("核销编号、记录标识或摘要无效")
		}
		if !validTime(x.TS, day, now) {
			return DigestRead{}, invalid("核销必须使用同一 UTC 日的毫秒时间")
		}
		r.IDs[i] = x.MID
		ids[x.MID], checks[x.ID] = true, true
		if i == 0 || x.TS.Before(r.Start) {
			r.Start = x.TS
		}
		if i == 0 || !x.TS.Before(r.End) {
			r.End = x.TS.Add(time.Millisecond)
		}
	}
	return r, nil
}

// Proof 标识 iot_ops.rule_exec 当前可核销的留存下界和非恢复修订。
// 恢复开始和完成均会变更修订，防止把中间时刻的空读取判为缺失。
type Proof struct {
	Revision    int64
	TrustedFrom time.Time
	Recovering  bool
}

func (s Service) proof(ctx context.Context, start time.Time) int64 {
	if s.Proof == nil || start.Before(s.Query.Clock.Now().UTC().Add(-399*24*time.Hour)) {
		return 0
	}
	p, err := s.Proof(ctx)
	if err != nil || p.Revision <= 0 || p.Recovering || p.TrustedFrom.IsZero() || start.Before(p.TrustedFrom) {
		return 0
	}
	return p.Revision
}

// Check 每次重新查询。仅在整批读取完整且留存可信时允许返回 Missing。
func (s Service) Check(ctx context.Context, tenant, rule uuid.UUID, items []CheckID) ([]Status, error) {
	now := s.Query.Clock.Now().UTC()
	r, err := request(tenant, rule, items, now)
	if err != nil {
		return nil, err
	}
	out := make([]Status, len(items))
	revision := s.proof(ctx, r.Start)
	if revision == 0 {
		return s.unknown(ctx, out)
	}
	var rows []Digest
	ctx = query.WithWorkload(ctx, query.ArchiveCheck)
	err = query.FirstError(s.Query.Executor.Run(ctx, tenant, 1,
		func(ctx context.Context, _ int, track query.Pending) error {
			var err error
			rows, err = s.Store.Digests(ctx, r, track)
			return err
		}))
	if errors.Is(err, context.Canceled) || errors.Is(err, biz.ErrRateLimited) {
		return nil, err
	}
	if len(rows) > len(items) || err != nil || s.proof(ctx, r.Start) != revision || !resolveChecks(items, rows, out) {
		return s.unknown(ctx, out)
	}
	if s.Observe != nil {
		names := [...]string{"", "match", "missing", "conflict"}
		for _, v := range out {
			s.Observe(ctx, names[v])
		}
	}
	return out, nil
}

func (s Service) unknown(ctx context.Context, out []Status) ([]Status, error) {
	for i := range out {
		out[i] = Unknown
		if s.Observe != nil {
			s.Observe(ctx, "unknown")
		}
	}
	return out, nil
}

func resolveChecks(items []CheckID, rows []Digest, out []Status) bool {
	index := make(map[uuid.UUID]int, len(items))
	for i, x := range items {
		index[x.MID] = i
		out[i] = Missing
	}
	for _, row := range rows {
		i, ok := index[row.MID]
		if !ok || !digestValid(row.SHA256) {
			return false
		}
		if out[i] != Missing || !row.TS.Equal(items[i].TS) || row.SHA256 != items[i].SHA256 {
			out[i] = Conflict
		} else {
			out[i] = Match
		}
	}
	return true
}

func validTime(at, day, now time.Time) bool {
	return !at.IsZero() && !at.After(now) && at.Nanosecond()%1e6 == 0 && at.UTC().Truncate(24*time.Hour).Equal(day)
}

func validKey(x CheckID, seen []bool, ids map[uuid.UUID]bool) bool {
	return x.ID >= 1 && x.ID <= 100 && !seen[x.ID] && !ids[x.MID] && x.MID.Version() == 7 && digestValid(x.SHA256)
}
