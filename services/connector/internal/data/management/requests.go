package management

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

const (
	pendingTTL = time.Minute
	resultTTL  = 24 * time.Hour
)

// 只有本次占位的拥有者能释放或完成请求。完成后重发同一脚本不延长首次结果的存活期。
const finishScript = `
local current = redis.call('GET', KEYS[1])
if current ~= ARGV[1] then
    if (not current and ARGV[2] == '') or current == ARGV[2] then return 1 end
    return 0
end
if ARGV[2] == '' then
    redis.call('DEL', KEYS[1])
else
    redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
end
return 1
`

type requestRecord struct {
	Owner  uuid.UUID     `json:"owner"`
	Digest string        `json:"digest"`
	Result *admin.Result `json:"result,omitzero"`
}

func requestKey(r admin.Request) string {
	return "iot:sess:req:" + idgen.Compact(r.TenantID) + ":DisconnectDeviceSession:" + r.RequestID.String()
}

func pendingRecord(r admin.Request) requestRecord {
	// 除 request_id 外，唯一的请求字段是会话资源名。
	digest := sha256.Sum256([]byte("deviceSessions/" + r.DeviceID.String()))
	return requestRecord{Owner: r.Owner, Digest: hex.EncodeToString(digest[:])}
}

type reservationCommand struct{ *redis.StringCmd }

// NoRetry 禁止单机和 Cluster 在收不到应答时自动重复占位。
func (reservationCommand) NoRetry() bool { return true }

// Start 以 SET NX GET 原子占位或返回原记录。redis.Nil 表示设置前没有旧值，本次请求取得占位。
func (s *Store) Start(ctx context.Context, r admin.Request) (*admin.Result, error) {
	record := pendingRecord(r)
	value, err := json.Marshal(record)
	if err != nil {
		return nil, admin.ErrUnavailable.WithCause(err)
	}
	cmd := reservationCommand{redis.NewStringCmd(ctx, "set", requestKey(r), value, "NX", "GET", "EX",
		int(pendingTTL/time.Second))}
	cmd.SetFirstKeyPos(1)
	if err = s.client.Process(ctx, cmd); cache.IsNil(err) {
		return nil, nil
	} else if err != nil {
		return nil, admin.ErrUnavailable.WithCause(cache.MapError(err))
	}
	return decodeRequest(cmd.Val(), record.Digest, r)
}

func decodeRequest(value, digest string, r admin.Request) (*admin.Result, error) {
	var record requestRecord
	if err := json.Unmarshal([]byte(value), &record); err != nil || record.Owner == uuid.Nil || record.Digest == "" {
		return nil, admin.ErrUnavailable.WithCause(err)
	}
	if record.Digest != digest {
		return nil, errorx.InvalidField("request_id", "同一请求 ID 已用于其他会话")
	}
	if record.Result == nil {
		return nil, errorx.Aborted(errorx.ReasonConflict, "正在处理相同请求")
	}
	if record.Result.Reason == "" {
		s := record.Result.Session
		if s.TenantID != r.TenantID || s.DeviceID != r.DeviceID || s.Epoch <= 0 || s.ConnectionID == "" {
			return nil, admin.ErrUnavailable
		}
	}
	return record.Result, nil
}

// Finish 仅在占位仍属于本请求时释放或记录首次结果。
func (s *Store) Finish(ctx context.Context, r admin.Request, result *admin.Result) error {
	record := pendingRecord(r)
	before, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("会话请求占位编码: %w", err)
	}
	var after []byte
	if result != nil {
		record.Result = result
		after, err = json.Marshal(record)
		if err != nil {
			return fmt.Errorf("会话请求结果编码: %w", err)
		}
	}
	changed, err := s.client.Eval(ctx, finishScript, []string{requestKey(r)}, before, string(after),
		int(resultTTL/time.Second)).Int()
	if err != nil {
		return fmt.Errorf("会话请求结果写入: %w", cache.MapError(err))
	}
	if changed != 1 {
		return errors.New("会话请求占位已过期或变更")
	}
	return nil
}
