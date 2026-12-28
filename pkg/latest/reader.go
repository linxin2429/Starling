package latest

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Value 是属性的最新取值与采样时间。
type Value struct {
	SampleTime time.Time
	Value      *eventv1.PropertyValue
}

// Snapshot 是一台设备的快照。Complete 为假表示键缺失或还没有成功回填，不能据此认定缺失的属性没有数据。
type Snapshot struct {
	Values   map[string]Value
	Complete bool
	Proofs   map[string]RuleProof
	Missing  map[string]string
}

// Reader 只提供最新值查询。读取不续期，缺失时由上层决定是否补查 TDengine。
type Reader struct {
	clock      *proofClock
	client     *cache.Client
	epoch      string
	projection *redis.Script
}

// NewReader 构造只读查询器。连接由调用方持有并关闭。
func NewReader(c *cache.Client) *Reader { return &Reader{client: c} }

// Get 返回指定属性的快照，propertyIDs 为空时读取全部属性。
func (r *Reader) Get(ctx context.Context, tenantID, deviceID uuid.UUID, propertyIDs []string) (Snapshot, error) {
	if err := validateIDs(tenantID, deviceID); err != nil {
		return Snapshot{}, err
	}
	key := Key(tenantID, deviceID)
	if len(propertyIDs) == 0 {
		fields, err := r.client.HGetAll(ctx, key).Result()
		if err != nil {
			return Snapshot{}, cache.MapError(err)
		}
		return decodeSnapshot(fields)
	}
	ids := append([]string{marker}, propertyIDs...)
	result, err := r.client.HMGet(ctx, key, ids...).Result()
	if err != nil {
		return Snapshot{}, cache.MapError(err)
	}
	fields := make(map[string]string, len(result))
	for i, raw := range result {
		if v, ok := raw.(string); ok {
			fields[ids[i]] = v
		}
	}
	return decodeSnapshot(fields)
}

// GetMany 通过流水线分别读取每台设备的完整哈希，兼容 Cluster 跨 slot。缺失的设备也会返回快照。
func (r *Reader) GetMany(
	ctx context.Context, tenantID uuid.UUID, deviceIDs []uuid.UUID,
) (map[uuid.UUID]Snapshot, error) {
	if tenantID == uuid.Nil {
		return nil, errorx.InvalidArgument("LATEST_INVALID_ID", "租户 ID 不能为空")
	}
	cmds := make(map[uuid.UUID]*redis.MapStringStringCmd, len(deviceIDs))
	pipe := r.client.Pipeline()
	for _, id := range deviceIDs {
		if err := validateIDs(tenantID, id); err != nil {
			return nil, err
		}
		if cmds[id] == nil {
			cmds[id] = pipe.HGetAll(ctx, Key(tenantID, id))
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, cache.MapError(err)
	}
	snapshots := make(map[uuid.UUID]Snapshot, len(cmds))
	for id, cmd := range cmds {
		snapshot, err := decodeSnapshot(cmd.Val())
		if err != nil {
			return nil, err
		}
		snapshots[id] = snapshot
	}
	return snapshots, nil
}

func decodeSnapshot(fields map[string]string) (Snapshot, error) {
	snapshot := Snapshot{Values: make(map[string]Value, len(fields))}
	for id, raw := range fields {
		switch {
		case id == marker:
			_, err := strconv.ParseUint(raw, 10, 63)
			snapshot.Complete = err == nil
		case strings.HasPrefix(id, "@"):
			continue
		default:
			value, err := decodeValue(raw)
			if err != nil {
				return Snapshot{}, errorx.Internal("LATEST_CORRUPT_VALUE", "最新值解码失败").WithCause(err)
			}
			snapshot.Values[id] = value
		}
	}
	return snapshot, nil
}

func decodeValue(raw string) (Value, error) {
	text, payload, ok := strings.Cut(raw, ":")
	ms, err := strconv.ParseInt(text, 10, 64)
	t := time.UnixMilli(ms).UTC()
	if !ok || err != nil || !timestamppb.New(t).IsValid() {
		return Value{}, errors.New("无效的属性采样时间")
	}
	value := new(eventv1.PropertyValue)
	if err := proto.Unmarshal([]byte(payload), value); err != nil {
		return Value{}, err
	}
	if value.GetValue() == nil {
		return Value{}, errors.New("缺少属性取值")
	}
	return Value{SampleTime: t, Value: value}, nil
}
