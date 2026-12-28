package client

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// Cron 对不确定的写先读主库，同一修订始终带同一个变更请求号。
type Cron struct {
	RPC schedulerv1.InternalServiceClient
}

func (c Cron) get(ctx context.Context, s rollup.Schedule) (*schedulerv1.GetCronResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r, err := c.RPC.GetCron(ctx, &schedulerv1.GetCronRequest{TenantId: s.TenantID.String(), Key: s.ID.String()})
	if err != nil {
		if errorx.IsCode(err, errorx.CodeNotFound) || status.Code(err) == codes.NotFound {
			return nil, nil
		}
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	if r.GetOwner() != "data" || r.GetTenantId() != s.TenantID.String() || r.GetKey() != s.ID.String() ||
		r.CurrentRevision > s.Revision || r.SettledSeq < s.SettledSeq || r.LastSeq < r.SettledSeq {
		return nil, rollup.ErrConflict
	}
	return r, nil
}

func (c Cron) change(ctx context.Context, s rollup.Schedule) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if s.DesiredEnabled {
		r, err := c.RPC.UpsertCron(ctx, &schedulerv1.UpsertCronRequest{
			TenantId: s.TenantID.String(), Key: s.ID.String(), Revision: s.Revision,
			Expression: s.Expression(), TimeZone: "UTC", TzdbVersion: "UTC",
			MisfirePolicy: schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST,
			StartTime:     timestamppb.New(s.StartTime), RequestId: s.RequestID.String(),
		})
		if err != nil {
			return biz.ErrUnavailable.WithCause(err)
		}
		if !r.GetActive() || r.GetCurrentRevision() != s.Revision {
			return rollup.ErrConflict
		}
		return nil
	}
	r, err := c.RPC.DisableCron(ctx, &schedulerv1.DisableCronRequest{
		TenantId: s.TenantID.String(), Key: s.ID.String(),
		MaxRevision: s.Revision, RequestId: s.RequestID.String(),
	})
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	if r.GetActive() || r.GetCurrentRevision() != s.Revision {
		return rollup.ErrConflict
	}
	return nil
}

func validCron(r *schedulerv1.GetCronResponse, s rollup.Schedule) bool {
	if r == nil || r.CurrentRevision != s.Revision || r.Active != s.DesiredEnabled {
		return false
	}
	if !s.DesiredEnabled {
		return r.State == schedulerv1.CronState_CRON_STATE_DISABLED
	}
	return r.State == schedulerv1.CronState_CRON_STATE_ACTIVE && r.Expression == s.Expression() &&
		r.TimeZone == "UTC" &&
		r.TzdbVersion == "UTC" && r.MisfirePolicy == schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST &&
		r.StartTime.IsValid() && r.StartTime.AsTime().Equal(s.StartTime)
}

// Sync 每次读取最多 100 项，向本地提交的只是已逐项校验的一段连续前缀。
// 下一轮直接从已提交的 after_seq 重开快照，不依赖跨事务的短时分页令牌。
func (c Cron) Sync(ctx context.Context, s rollup.Schedule) (rollup.Sync, error) {
	r, err := c.get(ctx, s)
	if err != nil {
		return rollup.Sync{}, err
	}
	if r.GetCurrentRevision() < s.Revision || !s.DesiredEnabled &&
		r.GetState() != schedulerv1.CronState_CRON_STATE_DISABLED {
		if err := c.change(ctx, s); err != nil {
			return rollup.Sync{}, err
		}
		r, err = c.get(ctx, s)
		if err != nil {
			return rollup.Sync{}, err
		}
	}
	if !validCron(r, s) {
		return rollup.Sync{}, rollup.ErrConflict
	}
	// 远端停用只关闭未来计划点，旧待发和停用时确认的缺口仍需核销。
	pending := !s.DesiredEnabled && r.LastSeq > r.SettledSeq
	if r.SettledSeq == s.SettledSeq {
		return rollup.Sync{More: pending || r.SettledSeq < s.WakeSeq}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	page, err := c.RPC.ListCronOccurrences(ctx, &schedulerv1.ListCronOccurrencesRequest{
		TenantId: s.TenantID.String(), Key: s.ID.String(), AfterSeq: s.SettledSeq, PageSize: 100,
	})
	if err != nil {
		return rollup.Sync{}, biz.ErrUnavailable.WithCause(err)
	}
	out, err := readOccurrences(s, page, r.SettledSeq)
	if err != nil {
		return rollup.Sync{}, err
	}
	out.More = out.More || pending
	return out, nil
}

func readOccurrences(s rollup.Schedule, page *schedulerv1.ListCronOccurrencesResponse,
	settled int64,
) (rollup.Sync, error) {
	if !validPage(s, page, settled) {
		return rollup.Sync{}, rollup.ErrConflict
	}
	var out rollup.Sync
	gaps, rows := page.MissingRanges, page.Occurrences
	seq := s.SettledSeq
	for len(rows)+len(gaps) > 0 {
		var o rollup.Occurrence
		if len(gaps) > 0 && gaps[0].GetStartSeq() == seq+1 {
			o.Seq, o.MissingEnd = seq+1, gaps[0].GetEndSeq()
			if o.MissingEnd < o.Seq {
				return rollup.Sync{}, rollup.ErrConflict
			}
			gaps = gaps[1:]
			seq = o.MissingEnd
		} else {
			if len(rows) == 0 || rows[0].GetSeq() != seq+1 {
				return rollup.Sync{}, rollup.ErrConflict
			}
			var err error
			o, err = occurrence(rows[0])
			if err != nil {
				return rollup.Sync{}, err
			}
			rows = rows[1:]
			seq = o.Seq
		}
		out.Occurrences = append(out.Occurrences, o)
	}
	if seq <= s.SettledSeq || seq > page.ThroughSeq || (page.NextPageToken == "") != (seq == page.ThroughSeq) {
		return rollup.Sync{}, rollup.ErrConflict
	}
	out.More = seq < page.ThroughSeq || seq < s.WakeSeq
	return out, nil
}

func occurrence(x *schedulerv1.CronOccurrence) (rollup.Occurrence, error) {
	o := rollup.Occurrence{Seq: x.Seq, Revision: x.CronRevision}
	if x.CronRevision < 1 || x.TzdbVersion != "UTC" || !x.DecidedTime.IsValid() {
		return o, rollup.ErrConflict
	}
	switch x.Kind {
	case schedulerv1.CronOccurrence_KIND_PUBLISHED:
		p := x.GetPublished()
		if !validPublished(p) {
			return o, rollup.ErrConflict
		}
		id, err := idgen.Parse(p.OccurrenceId)
		if err != nil || id == uuid.Nil || id.Version() != 7 || id.String() != p.OccurrenceId {
			return o, rollup.ErrConflict
		}
		o.FireID, o.FireTime = id, p.FireTime.AsTime()
	case schedulerv1.CronOccurrence_KIND_GAP:
		g := x.GetGap()
		if !validGap(g) {
			return o, rollup.ErrConflict
		}
		o.FireTime, o.GapEnd = g.FromTime.AsTime(), g.ToTime.AsTime()
	default:
		return o, rollup.ErrConflict
	}
	return o, nil
}

func validGap(g *schedulerv1.CronGap) bool {
	_, known := schedulerv1.CronGap_Reason_name[int32(g.GetReason())]
	return g != nil && g.FromTime.IsValid() && g.ToTime.IsValid() &&
		known && g.Reason != schedulerv1.CronGap_REASON_UNSPECIFIED
}

func validPage(s rollup.Schedule, page *schedulerv1.ListCronOccurrencesResponse, settled int64) bool {
	return page != nil && page.Owner == "data" && page.TenantId == s.TenantID.String() &&
		page.Key == s.ID.String() && page.ThroughSeq >= settled &&
		page.Truncated == (len(page.MissingRanges) > 0) && len(page.Occurrences) <= 100
}

func validPublished(p *schedulerv1.CronPublished) bool {
	return p != nil && p.FireTime.IsValid() && p.ScheduleTime.IsValid() && p.PublishedTime.IsValid() &&
		p.UtcOffsetSeconds == 0
}
