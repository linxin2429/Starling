package ingest

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
)

func TestRetryAndReplaySource(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"decode", "reply"} {
		r := RetrySource{Epoch: epochID, Partition: 0, Sequence: math.MaxInt64, Phase: phase, Digest: sha256.Sum256([]byte("action"))}
		h, err := r.Header()
		require.NoError(t, err)
		require.Len(t, h, 5)
		require.Equal(t, "0", h.Get(HeaderSourcePartition))
		require.Equal(t, strconv.FormatInt(r.Sequence, 10), h.Get(HeaderSourceSequence))
		require.True(t, HasSourceHeaders(h))
		h.Set(mq.HeaderID, epochID)
		got, err := ParseRetrySource(h)
		require.NoError(t, err)
		require.Equal(t, r, got)
		_, err = ParseReplaySource(h)
		require.ErrorIs(t, err, ErrInvalid)
		_, err = r.ReplayHeader()
		require.ErrorIs(t, err, ErrInvalid)

		r.Phase = ""
		r.Digest = [sha256.Size]byte{}
		h, err = r.ReplayHeader()
		require.NoError(t, err)
		require.Len(t, h, 3)
		got, err = ParseReplaySource(h)
		require.NoError(t, err)
		require.Equal(t, r, got)
		_, err = ParseRetrySource(h)
		require.ErrorIs(t, err, ErrInvalid)
	}
	require.False(t, HasSourceHeaders(nats.Header{mq.HeaderID: {"mid"}}))
	require.True(t, HasSourceHeaders(nats.Header{"iot-PLAN-id": {""}}))
}

func TestRejectSourceHeaders(t *testing.T) {
	t.Parallel()
	d := sha256.Sum256([]byte("ingress"))
	r := RetrySource{Epoch: epochID, Partition: 1, Sequence: 8, Phase: "decode", Digest: d}
	for _, bad := range []struct{ key, value string }{
		{HeaderSourceEpoch, ""},
		{HeaderSourceEpoch, strings.ToUpper(epochID)},
		{HeaderSourceEpoch, "019f0000-0000-4000-8000-000000000001"},
		{HeaderSourcePartition, "01"},
		{HeaderSourcePartition, "-1"},
		{HeaderSourcePartition, "+"},
		{HeaderSourcePartition, "1024"},
		{HeaderSourcePartition, "+0"},
		{HeaderSourceSequence, "0"},
		{HeaderSourceSequence, "-2"},
		{HeaderSourceSequence, "09"},
		{HeaderSourceSequence, "9223372036854775808"},
		{HeaderSourceSequence, "2 "},
		{HeaderPlanPhase, "ingress"},
		{HeaderPlanPhase, "other"},
		{HeaderPlanDigest, "a"},
		{HeaderPlanDigest, strings.Repeat("0", 64)},
		{HeaderPlanDigest, strings.Repeat("x", 64)},
		{HeaderPlanDigest, strings.ToUpper(hex.EncodeToString(d[:]))},
		{"iot-source-epoch", epochID},
		{"Iot-Plan-Secret", ""},
	} {
		t.Run(bad.key+"_"+bad.value, func(t *testing.T) {
			h, err := r.Header()
			require.NoError(t, err)
			h.Set(bad.key, bad.value)
			_, err = ParseRetrySource(h)
			require.ErrorIs(t, err, ErrInvalid)
		})
	}
	base, err := r.Header()
	require.NoError(t, err)
	for k := range base {
		h, err := r.Header()
		require.NoError(t, err)
		h.Add(k, base.Get(k))
		_, err = ParseRetrySource(h)
		require.ErrorIs(t, err, ErrInvalid)
		delete(h, k)
		_, err = ParseRetrySource(h)
		require.ErrorIs(t, err, ErrInvalid)
	}
}

func FuzzRetrySource(f *testing.F) {
	seed := sha256.Sum256([]byte("action"))
	f.Add(epochID, "0", "1", "reply", hex.EncodeToString(seed[:]))
	f.Add("", "01", "-1", "", "")
	f.Fuzz(func(t *testing.T, epoch, partition, sequence, phase, digest string) {
		h := nats.Header{
			HeaderSourceEpoch: {epoch}, HeaderSourcePartition: {partition}, HeaderSourceSequence: {sequence},
			HeaderPlanPhase: {phase}, HeaderPlanDigest: {digest},
		}
		r, err := ParseRetrySource(h)
		if err == nil {
			canonical, err := r.Header()
			require.NoError(t, err)
			require.Equal(t, h, canonical)
		}
		delete(h, HeaderPlanPhase)
		delete(h, HeaderPlanDigest)
		r, err = ParseReplaySource(h)
		if err == nil {
			canonical, err := r.ReplayHeader()
			require.NoError(t, err)
			require.Equal(t, h, canonical)
		}
	})
}
