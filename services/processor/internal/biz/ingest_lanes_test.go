package biz

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

type waitingIngest struct {
	*ingestDouble
	stage  string
	resume chan struct{}
}

func (h *waitingIngest) OpenPartition(_ context.Context, _ int) OpenPlan {
	return func(e Envelope) (PlanSession, *Decision, error) {
		s, d, err := h.open(e)
		if e.Delivery.Sequence != 1 {
			return s, d, err
		}
		if h.stage == "open" {
			<-h.resume
			return s, d, err
		}
		return waitingSession{s, h.resume}, d, err
	}
}

type waitingSession struct {
	PlanSession
	resume chan struct{}
}

func (s waitingSession) Select(ctx context.Context, d Decision, reply bool) (*Decision, error) {
	<-s.resume
	return s.PlanSession.Select(ctx, d, reply)
}

func TestIndependentIngestProgress(t *testing.T) {
	for _, stage := range []string{"open", "select"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := &waitingIngest{newIngestDouble(t), stage, make(chan struct{})}
				h.pipe.Ingest = h
				first := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
				next := h.at(sampleEnv(h.p, "thing/property/post", postBody), 2)
				repeated := h.at(first, 3)
				repeated.MID = idgen.New()
				done := make(chan []Result, 1)
				go func() { done <- h.pipe.HandleBatch(t.Context(), []Envelope{first, next, repeated}) }()
				synctest.Wait()
				before := append([]Completion(nil), h.proofs...)
				close(h.resume)
				results := <-done
				require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}, {Label: "duplicate"}}, results)
				require.Len(t, before, 1)
				require.Equal(t, *next.Delivery, before[0].Position)
				require.Len(t, h.events, 2)
				require.Len(t, h.proofs, 3)
				require.Equal(t, 3, h.released)
			})
		})
	}
}

func TestIngestAdmissionCancellation(t *testing.T) {
	h := newIngestDouble(t)
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, h.pipe.reports.Acquire(ctx, UplinkPending))
	first := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
	cancel()
	result := h.pipe.HandleBatch(ctx, []Envelope{first})
	require.ErrorIs(t, result[0].Err, context.Canceled)
	require.Empty(t, h.proofs)
	require.Empty(t, h.events)
	h.pipe.reports.Release(UplinkPending)
	require.NoError(t, h.run(t, first)[0].Err)
	require.True(t, h.pipe.reports.TryAcquire(UplinkPending))
	h.pipe.reports.Release(UplinkPending)
}

func TestReleasedLaneDropsPlanReferences(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &waitingIngest{newIngestDouble(t), "open", make(chan struct{})}
		h.pipe.Ingest = h
		first := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
		second := h.at(sampleEnv(h.p, "thing/property/post", postBody), 2)
		h.selections[2] = []Decision{{Kind: Decided, Events: []Event{{Frozen: &FrozenEvent{Body: []byte{1}}}}}}
		jobs := []*work{{e: first}, {e: second}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.pipe.ingestLanes(t.Context(), jobs, false)
		}()
		synctest.Wait()
		released := h.released
		retained := jobs[1].session != nil || jobs[1].selected != nil || len(jobs[1].out.events) != 0
		close(h.resume)
		<-done
		require.Equal(t, 1, released)
		require.False(t, retained)
		require.Equal(t, Result{Label: "ok"}, jobs[1].result())
	})
}
