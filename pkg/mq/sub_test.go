package mq

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestSubGet(t *testing.T) {
	t.Parallel()
	c := newEnv(t).conn
	ctx := t.Context()
	_, err := c.SubCreated(ctx)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	cfg := SubStream(StreamOptions{})
	cfg.MaxMsgsPerSubject = 1
	st, err := c.js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	created, err := c.SubCreated(ctx)
	require.NoError(t, err)
	require.True(t, created.Equal(st.CachedInfo().Created))

	publish := func() SubReference {
		ref := SubReference{Tenant: tenantA, Subscription: productA, Action: idgen.New(), Created: created}
		m := nats.NewMsg(SubSubject(ref.Tenant, ref.Subscription))
		m.Data = []byte("encrypted")
		m.Header.Set(HeaderTenant, ref.Tenant.String())
		m.Header.Set(HeaderID, ref.Action.String())
		ack, err := c.js.PublishMsg(ctx, m)
		require.NoError(t, err)
		ref.Sequence = ack.Sequence
		return ref
	}
	ref := publish()
	got, err := c.SubGet(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, []byte("encrypted"), got.Data)
	require.False(t, got.PublishedAt.IsZero())
	for _, tc := range []struct {
		name string
		edit func(*SubReference)
		want error
	}{
		{"断代", func(r *SubReference) { r.Created = r.Created.Add(time.Nanosecond) }, ErrSubGeneration},
		{"倒退", func(r *SubReference) { r.Sequence++ }, ErrSubGeneration},
		{"非法", func(r *SubReference) { r.Sequence = 0 }, ErrSubIdentity},
		{"租户", func(r *SubReference) { r.Tenant = idgen.New() }, ErrSubIdentity},
		{"订阅", func(r *SubReference) { r.Subscription = idgen.New() }, ErrSubIdentity},
		{"动作", func(r *SubReference) { r.Action = idgen.New() }, ErrSubIdentity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copyRef := ref
			tc.edit(&copyRef)
			m, err := c.SubGet(ctx, copyRef)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, m)
		})
	}
	// 物理淘汰前后同一引用，不能误取下一条。
	next := publish()
	got, err = c.SubGet(ctx, ref)
	require.Nil(t, got)
	require.ErrorIs(t, err, ErrSubMissing)
	_, err = c.SubGet(ctx, next)
	require.NoError(t, err)
	checkSubEvidence(t, c, ref, next)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = c.SubGet(canceled, next)
	require.ErrorIs(t, err, context.Canceled)
	cfg.AllowDirect = true
	_, err = c.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	_, err = c.SubCreated(ctx)
	require.ErrorIs(t, err, ErrSubUnavailable)
	_, err = c.SubGet(ctx, next)
	require.ErrorIs(t, err, ErrSubUnavailable)
	require.NoError(t, c.js.DeleteStream(ctx, StreamSub))
	_, err = c.SubGet(ctx, next)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	cfg.AllowDirect = false
	_, err = c.js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	publish()
	_, err = c.SubGet(ctx, ref)
	require.ErrorIs(t, err, ErrSubGeneration)
}

func TestSubLeader(t *testing.T) {
	t.Parallel()
	info := &jetstream.StreamInfo{Config: SubStream(StreamOptions{Replicas: 3}), Created: time.Unix(10, 0)}
	_, err := subLeader(info)
	require.ErrorIs(t, err, ErrSubUnavailable)
	info.Cluster = &jetstream.ClusterInfo{}
	_, err = subLeader(info)
	require.ErrorIs(t, err, ErrSubUnavailable)
	info.Cluster.Leader = "n1"
	leader, err := subLeader(info)
	require.NoError(t, err)
	require.Equal(t, "n1", leader)
	info.State.Lost = &jetstream.LostStreamData{}
	_, err = subLeader(info)
	require.ErrorIs(t, err, ErrSubUnavailable)
}

// 保留真实 JetStream 原序号读取，仅在读后复核时注入丢失或恢复期间的流尾变动。
type subEvidenceStream struct {
	jetstream.Stream
	states []jetstream.StreamState
}

func (s *subEvidenceStream) Info(ctx context.Context, opts ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	info, err := s.Stream.Info(ctx, opts...)
	if err != nil || len(s.states) == 0 {
		return info, err
	}
	copyInfo := *info
	copyInfo.State, s.states = s.states[0], s.states[1:]
	return &copyInfo, nil
}

func checkSubEvidence(t *testing.T, c *Conn, missing, present SubReference) {
	t.Helper()
	tail := jetstream.StreamState{LastSeq: present.Sequence}
	lost := jetstream.StreamState{LastSeq: present.Sequence, Lost: &jetstream.LostStreamData{}}
	cases := []struct {
		name   string
		ref    SubReference
		states []jetstream.StreamState
		want   error
	}{
		{"有原文但存储丢失", present, []jetstream.StreamState{lost}, ErrSubUnavailable},
		{"第二次复核报告丢失", missing, []jetstream.StreamState{tail, lost}, ErrSubUnavailable},
		{"流尾回退到目标", missing, []jetstream.StreamState{{LastSeq: missing.Sequence}}, ErrSubGeneration},
		{"第二次复核回退", missing, []jetstream.StreamState{{LastSeq: present.Sequence + 1}, tail}, ErrSubGeneration},
		{"缺失期间流尾前进", missing, []jetstream.StreamState{tail, {LastSeq: present.Sequence + 1}}, ErrSubMissing},
	}
	for i := range cases {
		tc := &cases[i]
		t.Run(tc.name, func(t *testing.T) {
			stream, err := c.js.Stream(t.Context(), StreamSub)
			require.NoError(t, err)
			s := &subEvidenceStream{Stream: stream, states: tc.states}
			record, err := tc.ref.read(t.Context(), s)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, record)
			require.Empty(t, s.states)
		})
	}
}
