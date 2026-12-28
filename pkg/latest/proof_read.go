package latest

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// 按单机槽位取同一时刻的普通值与配对证明。超长字段只返回标识，绝不读取或回送其内容。
const projectionScript = `
local values = {"@backfilled","@proof_epoch","@proof_floor","@fill_id"}
local proofs = {"@proof_epoch"}
local indices, data = {}, {}
for i, field in ipairs(ARGV) do
  if redis.call("HSTRLEN",KEYS[1],field)>4608 or redis.call("HSTRLEN",KEYS[2],field)>97 then
    data[i+4] = {"oversized"}
  else
    values[#values+1], proofs[#proofs+1] = field,field
    indices[#indices+1] = i
  end
end
local v = redis.call("HMGET",KEYS[1],unpack(values))
local p = redis.call("HMGET",KEYS[2],unpack(proofs))
data[1], data[2], data[3], data[4] = v[1], v[2], v[3], v[4]
local t=redis.call("TIME")
data[#ARGV+5] = t[1]*1000+math.floor(t[2]/1000)
data[#ARGV+6] = p[1]
for n,i in ipairs(indices) do data[i+4] = {v[n+4],p[n+1]} end
return data
`

type projection struct {
	device uuid.UUID
	keys   []string
	fields []any
	reply  *redis.Cmd
}

func projections(tenant uuid.UUID, byDevice map[uuid.UUID][]string) ([]projection, error) {
	if tenant == uuid.Nil || len(byDevice) == 0 || len(byDevice) > 32 {
		return nil, errorx.InvalidArgument("LATEST_INVALID_PROJECTION", "投影必须指定租户和 1～32 台设备")
	}
	queries := make([]projection, 0, len(byDevice))
	budget := 128
	for device, ids := range byDevice {
		if device == uuid.Nil || len(ids) == 0 {
			return nil, errorx.InvalidArgument("LATEST_INVALID_ID", "设备与属性不能为空")
		}
		q := projection{device: device, keys: []string{Key(tenant, device), ProofKey(tenant, device)}}
		seen := make(map[string]bool, min(budget, len(ids)))
		for _, id := range ids {
			if seen[id] {
				continue
			}
			if id == "" || len(id) > 129 || strings.Contains(id, "@") || budget == 0 {
				return nil, errorx.InvalidArgument("LATEST_INVALID_PROJECTION", "属性标识无效或投影超过 128 项")
			}
			q.fields = append(q.fields, id)
			seen[id] = true
			budget--
		}
		queries = append(queries, q)
	}
	return queries, nil
}

// GetManyFields 按设备原子投影指定属性。缺证值仅报告原因，不可回退到普通历史或旧快照。
func (r *Reader) GetManyFields(ctx context.Context, tenantID uuid.UUID, fieldsByDevice map[uuid.UUID][]string) (
	map[uuid.UUID]Snapshot, error,
) {
	if r.epoch == "" {
		return nil, errorx.FailedPrecondition("LATEST_INVALID_EPOCH", "未启用规则来源证明")
	}
	queries, err := projections(tenantID, fieldsByDevice)
	if err != nil {
		return nil, err
	}
	pipe := r.client.Pipeline()
	for i, q := range queries {
		queries[i].reply = r.projection.EvalShaRO(ctx, pipe, q.keys, q.fields...)
	}
	// 流水线只报告首个异常。保留每个设备自己的命令结果，脚本缓存缺失只重试对应槽。
	_, _ = pipe.Exec(ctx)
	retry := false
	for i, q := range queries {
		if redis.HasErrorPrefix(q.reply.Err(), "NOSCRIPT") {
			queries[i].reply = r.projection.EvalRO(ctx, pipe, q.keys, q.fields...)
			retry = true
		}
	}
	if retry {
		_, _ = pipe.Exec(ctx)
	}
	result := make(map[uuid.UUID]Snapshot, len(queries))
	for _, q := range queries {
		s, err := r.checkedProjection(q)
		if err != nil {
			return nil, err
		}
		result[q.device] = s
	}
	return result, nil
}

func (r *Reader) checkedProjection(q projection) (Snapshot, error) {
	data, err := q.reply.Slice()
	if err != nil {
		return Snapshot{}, cache.MapError(err)
	}
	if len(data) != len(q.fields)+6 {
		return Snapshot{}, errorx.Internal("LATEST_INVALID_REPLY", "证明响应长度非法")
	}
	stamp, ok := data[len(data)-2].(int64)
	filled, _ := data[0].(string)
	ms, parseErr := strconv.ParseInt(filled, 10, 64)
	rollback := data[1] == r.epoch && parseErr == nil && ms > stamp
	if r.clock.blocked.Load() || !ok || rollback || r.clock.Since(time.UnixMilli(stamp)).Abs() > 2*time.Second {
		r.clock.blocked.Store(true)
		return Snapshot{}, errorx.Unavailable("LATEST_CLOCK_UNTRUSTED", "证明时钟不可核实，须换代重建")
	}
	return q.decode(r.epoch, data), nil
}

func proofFloor(epoch string, data []any) (int64, string) {
	if data[1] != epoch || data[len(data)-1] != epoch {
		return 0, "epoch"
	}
	if data[3] != nil {
		return 0, "backfill"
	}
	f, ok := data[0].(string)
	h, valid := data[2].(string)
	if !ok || !valid {
		return 0, "backfill"
	}
	fill, err := strconv.ParseInt(f, 10, 64)
	floor, e := strconv.ParseInt(h, 10, 64)
	if err != nil || e != nil || fill < 0 || floor < fill || floor > 253402300799999 ||
		(floor-fill != 2000 && floor-fill != 302000) {
		return 0, "floor"
	}
	return floor, ""
}

func (q projection) decode(epoch string, data []any) Snapshot {
	floor, reason := proofFloor(epoch, data)
	s := Snapshot{
		Values: make(map[string]Value), Proofs: make(map[string]RuleProof), Missing: make(map[string]string),
		Complete: reason == "",
	}
	for i, v := range q.fields {
		field, _ := v.(string)
		if reason != "" {
			s.Missing[field] = reason
			continue
		}
		s.addField(epoch, q.keys[0], field, floor, data[i+4])
	}
	return s
}

func (s *Snapshot) addField(epoch, key, field string, floor int64, pair any) {
	entries, ok := pair.([]any)
	if !ok || len(entries) != 2 {
		s.Missing[field] = "oversized"
		return
	}
	value, hasValue := entries[0].(string)
	raw, hasProof := entries[1].(string)
	switch {
	case !hasValue && !hasProof:
		s.Missing[field] = "absent"
		return
	case !hasProof:
		s.Missing[field] = "ineligible"
		return
	}
	proof, valid := decodeProof(epoch, key, field, value, raw)
	point, err := decodeValue(value)
	if !valid || err != nil || proof.SampleTime.UnixMilli() != point.SampleTime.UnixMilli() {
		s.Missing[field] = "corrupt"
		return
	}
	if point.SampleTime.UnixMilli() <= floor {
		s.Missing[field] = "floor"
		return
	}
	s.Values[field] = point
	s.Proofs[field] = proof
}
