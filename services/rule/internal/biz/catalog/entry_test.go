package catalog

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestInputReason(t *testing.T) {
	d := stop(ruleengine.Webhook)
	d.Reads = []ruleengine.Read{
		{Kind: ruleengine.Point, Path: "temperature", Type: ruleengine.Int},
		{Kind: ruleengine.Latest},
	}
	require.NoError(t, validateInput([]byte(`{"temperature":1}`), d))
	for _, body := range []string{
		"", "null", "{}", "[1]", `{"temperature":[] }`, `{"temperature":"1"}`, `{"tenant_id":"forged"}`,
		`{"temperature":3,"tenant_id":"forged"}`, `{"temperature":1,"temperature":2}`, strings.Repeat(" ", 65537),
	} {
		err := validateInput([]byte(body), d)
		require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
	for _, reserved := range []string{"tenant_id", "target", "actor", "grant_ref", "device_id", "receive_time", "principal"} {
		d.Reads[0].Path = reserved
		err := validateInput([]byte(`{"`+reserved+`":1}`), d)
		require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	}
}

func TestWebhookEntry(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	app := idgen.NewString()
	r, b := f.save(t, stop(ruleengine.Webhook), Selector{Apps: []string{app}})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	in := Trigger{Change: f.change(), RuleID: r.ID, SourceEventID: uuid.NewV4().String(), Body: []byte("{}")}
	_, err = f.Run(ctx, in)
	require.ErrorIs(t, err, ErrDenied)
	in.Type, in.ID, in.AccessKey, in.AppRevision = "APP", idgen.NewString(), "ref", 1
	_, err = f.Run(ctx, in)
	require.ErrorIs(t, err, ErrMissing)
	in.ID = app
	in.Body = []byte(`{"tenant_id":"forged"}`)
	_, err = f.Run(ctx, in)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	require.Empty(t, f.store.executions)
	in.Body = []byte("{}")
	out, err := f.Run(ctx, in)
	require.NoError(t, err)
	require.Equal(t, "SUCCEEDED", out.Status)
	again, err := f.Run(ctx, in)
	require.NoError(t, err)
	require.Equal(t, out.ID, again.ID)
	in.AppRevision++
	_, err = f.Run(ctx, in)
	require.ErrorIs(t, err, ErrDenied)
	in.SourceEventID = ""
	_, err = f.Run(ctx, in)
	require.ErrorIs(t, err, ErrDenied)
}

func TestWebhookBurst(t *testing.T) {
	var q quotas
	now := time.Unix(1, 0)
	for range 40 {
		require.True(t, q.webhook("one", now))
	}
	require.False(t, q.webhook("one", now))
	require.True(t, q.webhook("two", now))
	for range 20 {
		require.True(t, q.webhook("one", now.Add(time.Second)))
	}
	require.False(t, q.webhook("one", now.Add(time.Second)))
}
