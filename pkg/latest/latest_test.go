package latest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil/redistest"
)

func testClient(t *testing.T, addr, user, password string) *cache.Client {
	t.Helper()
	cfg := cache.DefaultConfig("latest-test")
	cfg.Addrs = []string{addr}
	cfg.Username, cfg.Password, cfg.MaxRetries = user, password, -1
	c, err := cache.Open(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

func point(id string, ms int64, text string) *eventv1.PropertyPoint {
	return &eventv1.PropertyPoint{
		PropertyId: id, SampleTime: timestamppb.New(time.UnixMilli(ms)),
		Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_StringValue{StringValue: text}},
	}
}

func applyOne(
	ctx context.Context, w *Writer, tenant, device uuid.UUID, points ...*eventv1.PropertyPoint,
) (bool, error) {
	r := w.Apply(ctx, []Update{{TenantID: tenant, DeviceID: device, Points: points}})[0]
	return r.Complete, r.Err
}

func TestApplyBatch(t *testing.T) {
	server := miniredis.RunT(t)
	c := testClient(t, server.Addr(), "", "")
	w, r := NewWriter(c), NewReader(c)
	ctx := t.Context()
	require.Empty(t, w.Apply(ctx, nil))
	tenant, other := idgen.New(), idgen.New()
	fresh, filled, broken := idgen.New(), idgen.New(), idgen.New()
	require.NoError(t, w.MarkBackfilled(ctx, tenant, filled, nil))
	require.NoError(t, c.Set(ctx, Key(tenant, broken), "bad", 0).Err())
	update := func(tenant, device uuid.UUID, at int64, text string) Update {
		return Update{TenantID: tenant, DeviceID: device, Points: []*eventv1.PropertyPoint{point("A", at, text)}}
	}
	updates := []Update{
		update(tenant, fresh, 5, "先到"),
		update(tenant, uuid.Nil, 1, "无效设备"),
		update(tenant, broken, 1, "类型错误"),
		update(tenant, filled, 1, "已回填"),
		update(tenant, fresh, 9, "后到"),
		update(tenant, fresh, 7, "迟到"),
		update(other, fresh, 1, "其他租户"),
		update(tenant, filled, 253402300800000, "时间越界"),
	}
	// 首轮命中脚本缓存。清空缓存后的次轮由服务端返回 NOSCRIPT，须得到相同结果。
	for range 2 {
		results := w.Apply(ctx, updates)
		require.Len(t, results, len(updates))
		for i, complete := range map[int]bool{0: false, 3: true, 4: false, 5: false, 6: false} {
			require.NoError(t, results[i].Err, i)
			require.Equal(t, complete, results[i].Complete, i)
		}
		require.ErrorContains(t, results[2].Err, "WRONGTYPE")
		for _, i := range []int{1, 2, 7} {
			require.Error(t, results[i].Err, i)
			require.NotErrorIs(t, results[i].Err, ErrUnavailable, i)
		}
		got, err := r.GetMany(ctx, tenant, []uuid.UUID{fresh, filled})
		require.NoError(t, err)
		require.Equal(t, "后到", got[fresh].Values["A"].Value.GetStringValue())
		require.Equal(t, "已回填", got[filled].Values["A"].Value.GetStringValue())
		isolated, err := r.Get(ctx, other, fresh, nil)
		require.NoError(t, err)
		require.Equal(t, "其他租户", isolated.Values["A"].Value.GetStringValue())
		require.NoError(t, c.ScriptFlush(ctx).Err())
	}
	redistest.Disconnect(server)
	for i, result := range w.Apply(ctx, updates) {
		require.Error(t, result.Err)
		require.Equal(t, i != 1 && i != 7, errors.Is(result.Err, ErrUnavailable), i)
	}
}

func TestMergeMatchesReference(t *testing.T) {
	server := miniredis.RunT(t)
	verifyMerge(t, testClient(t, server.Addr(), "", ""), 400)
}

// verifyMerge 随机生成乱序、重复、部分属性的上报与回填，每一步的结果须与逐个属性比较的参考实现一致。
func verifyMerge(t *testing.T, c *cache.Client, steps int) {
	t.Helper()
	w, r := NewWriter(c), NewReader(c)
	ctx := t.Context()
	random := rand.New(rand.NewPCG(1, 2)) // 固定种子，失败时可以重现
	tenant, device := idgen.New(), idgen.New()
	key := Key(tenant, device)
	expected := make(map[string]Value)
	for step := range steps {
		switch random.IntN(20) {
		case 0:
			// 没有最大采样时间的键由已有属性推算。
			require.NoError(t, c.HDel(ctx, key, "@newest").Err())
		case 1:
			// 已损坏的取值不参与比较，下一次上报直接覆盖。
			if _, ok := expected["B"]; ok {
				require.NoError(t, c.HSet(ctx, key, "B", "corrupt").Err())
				delete(expected, "B")
			}
		}
		points := make([]*eventv1.PropertyPoint, random.IntN(5))
		for i := range points {
			id := string(rune('A' + random.IntN(4)))
			at := int64(step/4 + random.IntN(40) - 20)
			points[i] = point(id, at, fmt.Sprintf("%d-%d", step, i))
			if old, ok := expected[id]; !ok || at >= old.SampleTime.UnixMilli() {
				expected[id] = Value{SampleTime: points[i].GetSampleTime().AsTime(), Value: points[i].GetValue()}
			}
		}
		if random.IntN(10) == 0 {
			require.NoError(t, w.MarkBackfilled(ctx, tenant, device, points))
		} else {
			_, err := applyOne(ctx, w, tenant, device, points...)
			require.NoError(t, err)
		}
		if c.HGet(ctx, key, "B").Val() == "corrupt" {
			continue
		}
		got, err := r.Get(ctx, tenant, device, nil)
		require.NoError(t, err)
		require.Len(t, got.Values, len(expected), step)
		for id, want := range expected {
			require.Equal(t, want.SampleTime, got.Values[id].SampleTime, "第 %d 步 %s", step, id)
			require.Equal(t, want.Value.GetStringValue(), got.Values[id].Value.GetStringValue(), "第 %d 步 %s", step, id)
		}
	}
}

func TestLatestPerProperty(t *testing.T) {
	server := miniredis.RunT(t)
	now := time.UnixMilli(1798128000123)
	server.SetTime(now)
	c := testClient(t, server.Addr(), "", "")
	w, r := NewWriter(c), NewReader(c)
	ctx := t.Context()
	tenant, device := idgen.New(), idgen.New()
	key := Key(tenant, device)
	suffix := idgen.Compact(tenant) + ":{" + idgen.Compact(device) + "}"
	require.Equal(t, "iot:dp:"+suffix, key)
	s, err := r.Get(ctx, tenant, device, nil)
	require.NoError(t, err)
	require.False(t, s.Complete)
	require.Empty(t, s.Values)

	const payload = "新值:\x00\n"
	for _, tt := range []struct {
		name   string
		points []*eventv1.PropertyPoint
	}{
		{"首批同属性取最新值", []*eventv1.PropertyPoint{
			point("A", 10, payload), point("mod:B", 0, "b"), point("A", 2, "回放"),
		}},
		{"相同时间最后写入者覆盖", []*eventv1.PropertyPoint{point("A", 10, "覆盖"), point("A", 10, payload)}},
		{"重复与乱序", []*eventv1.PropertyPoint{point("mod:B", -1, "早于纪元"), point("A", 10, payload)}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			complete, err := applyOne(ctx, w, tenant, device, tt.points...)
			require.NoError(t, err)
			require.False(t, complete)
			require.False(t, c.HExists(ctx, key, "@backfilled").Val())
			s, err := r.Get(ctx, tenant, device, nil)
			require.NoError(t, err)
			require.False(t, s.Complete)
			require.Len(t, s.Values, 2)
			require.Equal(t, payload, s.Values["A"].Value.GetStringValue())
			require.Equal(t, int64(10), s.Values["A"].SampleTime.UnixMilli())
			require.Equal(t, "b", s.Values["mod:B"].Value.GetStringValue())
		})
	}
	server.FastForward(24 * time.Hour)
	require.NoError(t, w.Probe(ctx, tenant, device))
	require.Equal(t, 10*time.Second, server.TTL("iot:dp:probe:"+suffix))
	require.Equal(t, 29*24*time.Hour, server.TTL(key))
	require.NoError(t, w.MarkBackfilled(ctx, tenant, device, []*eventv1.PropertyPoint{
		point("A", 5, "历史"), point("mod:B", 10, "新B"), point("C", 5, "历史C"),
	}))
	require.Equal(t, 30*24*time.Hour, server.TTL(key))
	require.Equal(t, strconv.FormatInt(now.UnixMilli(), 10), server.HGet(key, "@backfilled"))
	server.FastForward(2 * time.Hour)
	complete, err := applyOne(ctx, w, tenant, device, point("A", 10, "替换"))
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, 30*24*time.Hour, server.TTL(key))
	server.HSet(key, "@future", "opaque")
	s, err = r.Get(ctx, tenant, device, []string{"A", "missing", "A", "@future", "@backfilled"})
	require.NoError(t, err)
	require.True(t, s.Complete)
	require.Len(t, s.Values, 1)
	require.Equal(t, "替换", s.Values["A"].Value.GetStringValue())

	empty, missing := idgen.New(), idgen.New()
	require.NoError(t, w.MarkBackfilled(ctx, tenant, empty, nil))
	all, err := r.GetMany(ctx, tenant, []uuid.UUID{device, empty, missing, device})
	require.NoError(t, err)
	require.Len(t, all, 3)
	require.True(t, all[device].Complete)
	require.Len(t, all[device].Values, 3)
	require.Equal(t, "新B", all[device].Values["mod:B"].Value.GetStringValue())
	require.Equal(t, "历史C", all[device].Values["C"].Value.GetStringValue())
	require.True(t, all[empty].Complete)
	require.Empty(t, all[empty].Values)
	require.False(t, all[missing].Complete)
	require.Empty(t, all[missing].Values)
	s, err = r.Get(ctx, idgen.New(), device, nil)
	require.NoError(t, err)
	require.False(t, s.Complete)
	require.Empty(t, s.Values)
	server.FastForward(30 * 24 * time.Hour)
	s, err = r.Get(ctx, tenant, device, nil)
	require.NoError(t, err)
	require.False(t, s.Complete)
	require.Empty(t, s.Values)
}

func TestInvalidInputNeverWrites(t *testing.T) {
	server := miniredis.RunT(t)
	c := testClient(t, server.Addr(), "", "")
	w, r := NewWriter(c), NewReader(c)
	tenant, device := idgen.New(), idgen.New()
	ctx := t.Context()
	for _, invalid := range []*eventv1.PropertyPoint{
		nil, point("", 0, ""), point("@backfilled", 0, "spoof"),
		point("A", 0, "\xff"), point("A", 253402300800000, ""),
		{PropertyId: "A", SampleTime: timestamppb.New(time.Unix(1, 0)), Value: &eventv1.PropertyValue{}},
	} {
		err := w.MarkBackfilled(ctx, tenant, device, []*eventv1.PropertyPoint{point("ok", 1, "v"), invalid})
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrUnavailable)
	}
	_, err := applyOne(ctx, w, tenant, uuid.Nil)
	require.Error(t, err)
	require.Error(t, w.Probe(ctx, uuid.Nil, device))
	_, err = r.Get(ctx, tenant, uuid.Nil, nil)
	require.Error(t, err)
	_, err = r.GetMany(ctx, uuid.Nil, nil)
	require.Error(t, err)
	_, err = r.GetMany(ctx, tenant, []uuid.UUID{device, uuid.Nil})
	require.Error(t, err)
	require.Empty(t, server.Keys())
}

func TestCorruptOrWrongType(t *testing.T) {
	server := miniredis.RunT(t)
	c := testClient(t, server.Addr(), "", "")
	w, r := NewWriter(c), NewReader(c)
	ctx := t.Context()
	tenant, device := idgen.New(), idgen.New()
	key := Key(tenant, device)
	server.HSet(key, "@backfilled", "bad")
	server.HSet(key, "A", "corrupt")
	_, err := r.GetMany(ctx, tenant, []uuid.UUID{device})
	require.Error(t, err)
	complete, err := applyOne(ctx, w, tenant, device, point("A", 1, "修复"))
	require.NoError(t, err)
	require.False(t, complete)
	got, err := r.Get(ctx, tenant, device, nil)
	require.NoError(t, err)
	require.False(t, got.Complete)
	require.Equal(t, "修复", got.Values["A"].Value.GetStringValue())
	require.NoError(t, c.Set(ctx, key, "bad", 0).Err())
	_, err = applyOne(ctx, w, tenant, device, point("A", 1, ""))
	require.ErrorContains(t, err, "WRONGTYPE")
	require.NotErrorIs(t, err, ErrUnavailable)
	for _, ids := range [][]string{nil, {"A"}} {
		_, err = r.Get(ctx, tenant, device, ids)
		require.Error(t, err)
	}
	_, err = r.GetMany(ctx, tenant, []uuid.UUID{device})
	require.Error(t, err)
}

type redisReply string

func (e redisReply) Error() string { return string(e) }
func (redisReply) RedisError()     {}

func TestWriteError(t *testing.T) {
	for _, cause := range []error{
		io.EOF, context.DeadlineExceeded, redis.ErrClosed, redis.ErrPoolExhausted, redis.ErrPoolTimeout,
		redisReply("OOM max memory"), redisReply("READONLY"), redisReply("LOADING"), redisReply("MISCONF"),
		redisReply("MASTERDOWN"), redisReply("CLUSTERDOWN"), redisReply("NOREPLICAS"),
		redisReply("ERR NOAUTH missing"), redisReply("WRONGPASS"), redisReply("NOPERM"),
		redisReply("ERR ACL failure in script"),
	} {
		err := writeError(fmt.Errorf("cmd: %w", cause))
		require.ErrorIs(t, err, ErrUnavailable)
		require.ErrorIs(t, err, cause)
	}
	for _, cause := range []error{context.Canceled, redisReply("WRONGTYPE"), redisReply("ERR script"), redis.ErrCrossSlot} {
		require.True(t, errors.Is(writeError(cause), cause))
		require.NotErrorIs(t, writeError(cause), ErrUnavailable)
	}
}

func FuzzDecodeValue(f *testing.F) {
	for _, seed := range []string{"", "abc", "1:", "\x00", "1:\xff", "2:\x08\x01", "-1:\x22\x03a:b", "253402300800000:x"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		v, err := decodeValue(raw)
		if err != nil {
			return
		}
		require.True(t, timestamppb.New(v.SampleTime).IsValid())
		require.NotNil(t, v.Value.GetValue())
		data, err := proto.Marshal(v.Value)
		require.NoError(t, err)
		again, err := decodeValue(strconv.FormatInt(v.SampleTime.UnixMilli(), 10) + ":" + string(data))
		require.NoError(t, err)
		require.True(t, proto.Equal(v.Value, again.Value))
		require.Equal(t, v.SampleTime, again.SampleTime)
	})
}
