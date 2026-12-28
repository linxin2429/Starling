package subscription

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func contract() Subscription {
	s := Subscription{
		DisplayName: "温控", Sources: []Source{{Kind: "PROPERTY", Product: idgen.NewString()}},
		Fields: []Field{
			{OutputName: "temperature", SourcePath: "dp.temp", Type: "DOUBLE", Precision: new(int32(2))},
			{OutputName: "number", SourcePath: "seq", Type: "INT64", SkipMissing: true},
			{OutputName: "ok", SourcePath: "active", Type: "BOOL", SkipMissing: true},
			{OutputName: "title", SourcePath: "text", Type: "STRING", SkipMissing: true},
		},
	}
	s.Defaults()
	return s
}

func TestContract(t *testing.T) {
	t.Parallel()
	s := contract()
	source := s.Sources[0]
	require.NoError(t, s.Validate())
	require.Equal(t, int32(300_000), s.Retention.Count)
	require.Equal(t, MaxAge, s.Retention.Duration)
	for _, body := range []string{
		`{"temperature":5}`, `{"temperature":1e-2,"number":9223372036854775807,"ok":false,"title":"良好"}`,
		`{"temperature":3.250000,"number":-10}`, `{"temperature":100e-4}`, `{"temperature":0e-12}`,
	} {
		require.NoError(t, s.Accept(source, "application/json", []byte(body)), body)
	}
	for _, body := range []string{
		"", `{}`, `[]`, `null`, `{"temperature":null}`, `{"temperature":1.234}`, `{"temperature":100e-5}`,
		`{"temperature":1.2345678901234567e-200}`, `{"temperature":1e999}`, `{"temperature":5.2,"ok":1}`,
		`{"temperature":5,"number":9223372036854775808}`, `{"temperature":3,"number":4.1}`,
		`{"temperature":5,"secret":"forbidden"}`, `{"temperature":4,"temperature":5}`,
		`{"temperature":"5"}`, `{"temperature":true}`, `{"temperature":7,"title":{"nested":1}}`,
	} {
		require.ErrorIs(t, s.Accept(source, "application/json", []byte(body)), ErrInvalid, body)
	}
	require.ErrorIs(t, s.Accept(source, "text/plain", []byte("hi")), ErrInvalid)
	require.ErrorIs(t, s.Accept(Source{}, "application/json", []byte("{}")), ErrInvalid)
	raw := Source{Kind: "RAW", Product: source.Product, TopicClass: "upload/ts"}
	s.Sources = []Source{raw}
	require.ErrorIs(t, s.Validate(), ErrInvalid)
	s.Fields = nil
	require.NoError(t, s.Validate())
	require.NoError(t, s.Accept(raw, "application/octet-stream", []byte{1, 2, 3}))
	require.ErrorIs(t, s.Accept(raw, "application/json", []byte("{}")), ErrInvalid)
	require.ErrorIs(t, s.Accept(raw, "application/octet-stream", make([]byte, MaxPayload+1)), ErrInvalid)
}

func TestSourceAndFieldBoundaries(t *testing.T) {
	t.Parallel()
	for _, change := range []func(*Subscription){
		func(s *Subscription) { s.DisplayName = " " }, func(s *Subscription) { s.Schema = -1 },
		func(s *Subscription) { s.Sources = nil }, func(s *Subscription) { s.Sources = append(s.Sources, s.Sources[0]) },
		func(s *Subscription) { s.Sources[0].Kind = "unknown" }, func(s *Subscription) { s.Sources[0].Product = "" },
		func(s *Subscription) { s.Sources[0].TopicClass = "upload" },
		func(s *Subscription) { s.Fields[0].OutputName = "tenant_id" }, func(s *Subscription) { s.Fields[0].SourcePath = "headers.sk" },
		func(s *Subscription) { s.Fields[1].Precision = new(int32(1)) }, func(s *Subscription) { s.Fields[0].Type = "ARRAY" },
		func(s *Subscription) { s.Fields[0].OutputName = "ok" }, func(s *Subscription) { s.Fields[0].SourcePath = "a..b" },
		func(s *Subscription) { s.Fields[0].OutputName = "payloadDigest" },
		func(s *Subscription) { s.Fields[0].OutputName = "1temperature" },
		func(s *Subscription) { s.Fields[0].SourcePath = "dp.{id}" },
		func(s *Subscription) { s.Fields[0].SourcePath = "dp.access_key_ref" },
		func(s *Subscription) { s.Retention.Duration = time.Minute }, func(s *Subscription) { s.Retention.Count = MaxPositions + 1 },
	} {
		s := contract()
		change(&s)
		require.ErrorIs(t, s.Validate(), ErrInvalid)
	}
	s := contract()
	s.Sources = append(s.Sources, Source{Kind: "ALARM"}, Source{Kind: "RAW", Product: s.Sources[0].Product, TopicClass: "x"})
	require.ErrorIs(t, s.Validate(), ErrInvalid)
	for _, kind := range []string{"STATUS", "COMMAND", "EVENT"} {
		s.Sources = append(s.Sources, Source{Kind: kind, Product: s.Sources[0].Product})
	}
	require.ElementsMatch(t, []string{
		"pull", "data:property:read", "data:messageLog:read", "alarm:alarm:read",
		"alarm:security:read", "data:eventLog:read", "data:statusLog:read", "device:device:read", "command:command:read",
		"product:thingModel:read", "product:topicClass:read",
	}, s.Permissions("pull"))
	id := idgen.NewString()
	for _, apps := range [][]string{nil, {id, id}, {"invalid"}} {
		g := Group{Apps: apps, DisplayName: "name", Start: "LATEST"}
		require.ErrorIs(t, g.Initialize(Head{}, time.Time{}), ErrInvalid)
	}
	g := Group{Apps: []string{id}, DisplayName: "name", Start: "LATEST", Window: 129}
	require.ErrorIs(t, g.Initialize(Head{}, time.Time{}), ErrInvalid)
}

func FuzzProjection(f *testing.F) {
	f.Add([]byte(`{"temperature":1.25}`))
	f.Add([]byte(`{"temperature":-12e-999999999}`))
	s := contract()
	f.Fuzz(func(t *testing.T, b []byte) {
		if s.Accept(s.Sources[0], "application/json", b) == nil {
			require.LessOrEqual(t, len(b), MaxPayload)
		}
	})
}
