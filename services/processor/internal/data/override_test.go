package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type overrideRPC struct {
	productv1.InternalServiceClient
	request *productv1.ProductRef
	config  *productv1.ProductConfig
	err     error
}

func (r *overrideRPC) ResolveProductConfig(ctx context.Context, req *productv1.ResolveProductConfigRequest,
	_ ...grpc.CallOption,
) (*productv1.ProductConfig, error) {
	if _, ok := principal.Token(ctx); ok {
		return nil, errors.New("向 product 透传了用户令牌")
	}
	r.request = req.GetProduct()
	return r.config, r.err
}

func TestOverrideProductVersion(t *testing.T) {
	t.Parallel()
	key := biz.OverrideKey{TenantID: idgen.New(), ProductID: idgen.New()}
	tid, pid := key.TenantID.String(), key.ProductID.String()
	remote := errors.New("服务不可用")
	const missing = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND
	notFound := grpcx.ToStatus(errorx.FromReason(missing, "产品已删除"), "product.iot", nil, nil).Err()
	for _, tt := range []struct {
		name            string
		tenant, product string
		version         int64
		rpcErr, want    error
	}{
		{"正常", tid, pid, 7, nil, nil},
		{"未发布", tid, pid, 0, nil, nil},
		{"其他租户", idgen.New().String(), pid, 7, nil, biz.ErrOverrideProductNotFound},
		{"其他产品", tid, idgen.New().String(), 7, nil, biz.ErrOverrideProductNotFound},
		{"不存在", tid, pid, 0, notFound, biz.ErrOverrideProductNotFound},
		{"其他故障", tid, pid, 0, remote, remote},
		{"损坏配置", tid, pid, -1, nil, biz.ErrProductCorrupted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rpc := &overrideRPC{config: &productv1.ProductConfig{
				TenantId: tt.tenant, ProductId: tt.product, ScriptVersion: tt.version,
			}, err: tt.rpcErr}
			version, err := NewOverrideProducts(rpc).ScriptVersion(principal.WithToken(t.Context(), "caller"), key)
			require.ErrorIs(t, err, tt.want)
			assert.Equal(t, tid, rpc.request.GetTenantId())
			assert.Equal(t, pid, rpc.request.GetProductId())
			if err == nil {
				assert.Equal(t, tt.version, version)
			} else {
				assert.Zero(t, version)
			}
		})
	}
}

func validOverride() biz.Override {
	return biz.Override{
		TenantID: idgen.New(), ProductID: idgen.New(), UserID: idgen.New(), Action: biz.OverrideOpen,
		ScriptVersion: math.MaxInt64, Sequence: 1_790_000_000_012, UpdateTime: time.UnixMilli(1_790_000_000_011).UTC(),
	}
}

func TestOverrideCodec(t *testing.T) {
	t.Parallel()
	row := validOverride()
	field, value := overrideField(row.OverrideKey), overrideValue(row)
	key, err := parseOverrideField(field)
	require.NoError(t, err)
	assert.Equal(t, row.OverrideKey, key)
	got, err := parseOverride(key, value)
	require.NoError(t, err)
	assert.Equal(t, row, got)
	for _, invalid := range []string{"", field + "x", strings.ToUpper(field), strings.Repeat("0", 32) + field[32:]} {
		_, err := parseOverrideField(invalid)
		assert.ErrorIs(t, err, errControlEntry, invalid)
	}
	who := idgen.Compact(row.UserID)
	for _, invalid := range []string{
		"", "1:open:2", "1:close:2:" + who + ":1", "1:reset:0:" + who + ":1", "1:reset:1:invalid:1",
		"1:open:2:" + strings.Repeat("0", 32) + ":1", "01:open:2:" + who + ":1", "1:open:2:" + who + ":0",
		"9007199254740992:open:2:" + who + ":1", "1:open:2:" + who + ":253402300800000",
		"1:reset:9223372036854775808:" + who + ":1",
	} {
		_, err := parseOverride(key, invalid)
		assert.ErrorIs(t, err, errControlEntry, invalid)
	}
}

func FuzzOverrideCodec(f *testing.F) {
	row := validOverride()
	f.Add(overrideField(row.OverrideKey), overrideValue(row))
	row.Action = biz.OverrideReset
	f.Add(overrideField(row.OverrideKey), overrideValue(row))
	f.Add("invalid", "1:open:0:x:1")
	f.Fuzz(func(t *testing.T, field, raw string) {
		key, err := parseOverrideField(field)
		if err == nil && overrideField(key) != field {
			t.Fatal("非标准字段名")
		}
		row, err := parseOverride(key, raw)
		if err == nil && (overrideValue(row) != raw || row.UpdateTime.Year() > 9999 || row.Sequence <= 0) {
			t.Fatal("非标准干预记录")
		}
	})
}

func TestOverrideWriteErrors(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		cause, want error
	}{
		{redis.ErrNoScript, biz.ErrOverrideUnavailable},
		{redis.ErrClosed, biz.ErrOverrideUnavailable},
		{redis.ErrPoolTimeout, biz.ErrOverrideUnavailable},
		{redis.ErrPoolExhausted, biz.ErrOverrideUnavailable},
		{&net.OpError{Op: "dial", Err: io.EOF}, biz.ErrOverrideUnavailable},
		{&net.OpError{Op: "read", Err: io.EOF}, biz.ErrOverrideUnknown},
		{io.EOF, biz.ErrOverrideUnknown},
		{context.DeadlineExceeded, biz.ErrOverrideUnknown},
	} {
		got := classifyControlWrite(fmt.Errorf("执行命令: %w", tt.cause))
		assert.ErrorIs(t, got, tt.want)
		assert.ErrorIs(t, got, tt.cause)
	}
	store := NewOverrideStore(nil)
	_, err := store.Write(t.Context(), biz.Override{})
	assert.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = store.Write(ctx, validOverride())
	assert.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	_, err = store.Prune(t.Context(), []biz.Override{{Action: biz.OverrideReset}})
	assert.ErrorIs(t, err, errControlEntry)
}

func TestOverrideAuditSetup(t *testing.T) {
	t.Parallel()
	_, err := NewOverrideAudit(nil, clock.Real(), nil)
	require.Error(t, err)
	_, err = NewOverrideAudit(nil, clock.Real(), func(biz.Override) *processorv1.ProcessorScriptCircuit { return nil })
	require.Error(t, err)
}

// malformedControlReply 模拟失配的脚本返回值，应拒绝解析并按读写阶段区分结果未知。
type malformedControlReply struct {
	redis.UniversalClient
	reply any
}

func (m malformedControlReply) Eval(context.Context, string, []string, ...any) *redis.Cmd {
	return redis.NewCmdResult(m.reply, nil)
}

func TestOverrideMalformedReply(t *testing.T) {
	t.Parallel()
	row := validOverride()
	for _, bad := range []any{[]any{"only-one"}, []any{"", "negative"}, []any{"", "-1"}} {
		store := NewOverrideStore(malformedControlReply{reply: bad})
		_, _, err := store.Lookup(t.Context(), row.OverrideKey)
		assert.ErrorIs(t, err, errControlEntry)
	}
	store := NewOverrideStore(malformedControlReply{reply: "malformed"})
	_, err := store.Write(t.Context(), row)
	assert.ErrorIs(t, err, biz.ErrOverrideUnknown)
}
