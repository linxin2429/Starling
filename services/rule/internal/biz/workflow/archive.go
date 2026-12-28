package workflow

import (
	"context"
	"errors"
	"slices"
	"time"
)

// 归档核对结果仅描述一个不可变执行修订。
const (
	Match          = "MATCH"
	Missing        = "MISSING"
	DigestConflict = "CONFLICT"
)

// ArchiveRecord 不含归档正文，防止只读查询重建历史记录。
type ArchiveRecord struct {
	TenantID, RuleID, ID, Digest                string
	RecordAt, PublishedAt, ReplayedAt           time.Time
	Lease, RecordBytes                          int64
	StreamEpoch, StreamSequence, ReplaySequence int64
	Previous                                    string
}

// CheckResult 必须与批内偏移一一相等，禁止按不可信编号自行重排结果。
type CheckResult struct {
	ID     uint32
	Status string
}

// Replay 仅供已核准的归档修复，所有通信重试复用同一编号。
type Replay struct {
	ArchiveRecord
	Number, Policy int64
	Subject        string
	Headers, Data  []byte
}

// ArchiveStore 只在受租户约束的短事务内认领、核销和保留独立的补发证据。
type ArchiveStore interface {
	ClaimArchive(ctx context.Context, tenantID string, first bool) ([]ArchiveRecord, error)
	ApplyChecks(ctx context.Context, rows []ArchiveRecord, status []string, allowReplay bool) error
	ClaimReplay(ctx context.Context, tenantID string) (Replay, bool, error)
	DeferReplay(ctx context.Context, r Replay) error
	Sent(ctx context.Context, r Replay, ack time.Time) error
}

// Archive 只核对已经发布的原始记录。Ready 必须能证明目标消费未整体停滞。
type Archive interface {
	Check(ctx context.Context, rows []ArchiveRecord) ([]CheckResult, error)
	Ready(ctx context.Context) (bool, error)
	Absent(ctx context.Context, r Replay) (bool, error)
	Send(ctx context.Context, r *Replay) error
}

// TickArchive 对相同租户、规则和 UTC 日的原修订合批。部分响应和错序使整批退避。
func (e *Engine) TickArchive(ctx context.Context, tenantID string, first bool) (int, error) {
	rows, err := e.Store.ClaimArchive(ctx, tenantID, first)
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	remote, err := e.Archive.Check(ctx, rows)
	status, valid := checkStatuses(rows, remote)
	if err != nil || !valid {
		if err == nil {
			err = unknown("执行归档响应顺序或内容无效")
		}
		for i := range status {
			status[i] = Unknown
		}
	}
	approved := false
	if slices.Contains(status, Missing) && hasMissing(rows, status, e.Clock.Now()) {
		ready, lookupErr := e.Archive.Ready(ctx)
		approved = ready && lookupErr == nil
		err = errors.Join(err, lookupErr)
	}
	if saveErr := e.Store.ApplyChecks(ctx, rows, status, approved); saveErr != nil {
		return len(rows), errors.Join(err, saveErr)
	}
	for _, s := range status {
		e.Metrics.ArchiveCheck(ctx, s)
	}
	return len(rows), err
}

func checkStatuses(rows []ArchiveRecord, res []CheckResult) ([]string, bool) {
	status := make([]string, len(rows))
	if len(rows) == 0 || len(rows) > 100 || len(res) != len(rows) {
		return status, false
	}
	for i, r := range res {
		if int64(r.ID) != int64(i+1) {
			return status, false
		}
		switch r.Status {
		case Match, Missing, DigestConflict, Unknown:
			status[i] = r.Status
		default:
			return status, false
		}
	}
	return status, true
}

func hasMissing(rows []ArchiveRecord, status []string, now time.Time) bool {
	for i := range rows {
		r := rows[i]
		if status[i] == Missing && r.Previous == Missing && r.MayReplay(now) {
			return true
		}
	}
	return false
}

// MayReplay 严格超过最近一次确认的去重窗口，且原记录未超出修复保留期。
func (r ArchiveRecord) MayReplay(now time.Time) bool {
	latest := r.PublishedAt
	if latest.Before(r.ReplayedAt) {
		latest = r.ReplayedAt
	}
	return !r.PublishedAt.IsZero() && now.After(latest.Add(10*time.Minute)) &&
		now.Before(r.RecordAt.Add(30*24*time.Hour))
}

// TickReplay 发送前再核实目标状态，未知 PubAck 时不分配新编号。
func (e *Engine) TickReplay(ctx context.Context, tenantID string) (bool, error) {
	r, ok, err := e.Store.ClaimReplay(ctx, tenantID)
	if err != nil || !ok {
		return false, err
	}
	if !r.MayReplay(e.Clock.Now()) {
		return true, errors.Join(forbidden(), e.deferReplay(ctx, r))
	}
	ready, err := e.Archive.Ready(ctx)
	if err == nil && ready {
		ready, err = e.Archive.Absent(ctx, r)
	}
	if err == nil && ready && !r.MayReplay(e.Clock.Now()) {
		err = forbidden()
	}
	if err != nil || !ready {
		return true, errors.Join(err, e.deferReplay(ctx, r))
	}
	if err = e.Archive.Send(ctx, &r); err != nil {
		e.Metrics.ArchiveRepair(ctx, "error")
		return true, err
	}
	if err := e.Store.Sent(ctx, r, e.Clock.Now()); err != nil {
		return true, err
	}
	e.Metrics.ArchiveRepair(ctx, "ok")
	return true, nil
}

func (e *Engine) deferReplay(ctx context.Context, r Replay) error {
	// 即使探测超时，也应给明确未写出的单键一个有界的释放机会。
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return e.Store.DeferReplay(ctx, r)
}
