package service

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

const (
	trialTenant        = "019bbd03-5400-7000-8000-000000000001"
	trialUser          = "019bbd03-5400-7000-8000-000000000002"
	trialRule          = "019bbd03-5400-7000-8000-000000000003"
	trialBase          = "019bbd03-5400-7000-8000-000000000004"
	trialCandidate     = "019bbd03-5400-7000-8000-000000000005"
	trialDevice        = "019bbd03-5400-7000-8000-000000000006"
	trialResource      = "rules/" + trialRule
	trialVersionPrefix = trialResource + "/versions/"
)

type trialStore struct {
	catalog.Store
	audits []catalog.Change
	reject bool
}

func (s *trialStore) Audit(_ context.Context, ch catalog.Change, id string) error {
	if ch.TenantID != trialTenant || ch.ID != trialUser || id != trialRule || ch.Digest == [32]byte{} {
		return catalog.ErrDenied
	}
	s.audits = append(s.audits, ch)
	if s.reject {
		return catalog.ErrDenied
	}
	return nil
}

func trialDraft(hot bool) catalog.Draft {
	threshold := "obs.t >= 10.0"
	if hot {
		threshold = "obs.t >= 8.0"
	}
	return catalog.Draft{Definition: re.Definition{
		FormatVersion: 1, EntryID: "choose", Trigger: re.Trigger{Kind: re.Property, Fields: []string{"temperature"}},
		Reads: []re.Read{{Alias: "t", Kind: re.Point, Path: "temperature", Type: re.Double, Unit: "℃"}},
		Nodes: []re.Node{
			{ID: "choose", Version: 1, Branch: &re.Branch{
				Mode: "FIRST", Cases: []re.Case{{ID: "hot", When: threshold, Next: "high"}}, Otherwise: "low",
			}},
			{ID: "high", Version: 1, Stop: &re.Stop{Reason: "above"}},
			{ID: "low", Version: 1, Stop: &re.Stop{Reason: "below"}},
		},
	}}
}

func (*trialStore) Rules(_ context.Context, q catalog.Query) ([]catalog.Rule, error) {
	if q.TenantID != trialTenant || q.ID != trialRule {
		return nil, catalog.ErrMissing
	}
	return []catalog.Rule{{
		Stamp: catalog.Stamp{ID: trialRule, Creator: trialUser, Revision: 1}, Kind: "SCENE", Draft: trialDraft(true),
	}}, nil
}

func (*trialStore) Versions(_ context.Context, q catalog.Query) ([]catalog.Version, error) {
	if q.TenantID != trialTenant || q.RuleID != trialRule || q.ID != trialBase && q.ID != trialCandidate {
		return nil, catalog.ErrMissing
	}
	return []catalog.Version{{
		Stamp: catalog.Stamp{ID: q.ID}, RuleID: trialRule,
		Spec: catalog.Spec{Draft: trialDraft(q.ID == trialCandidate), SourceFields: map[string]re.Field{
			"temperature": {Type: re.Double, Unit: "℃"},
		}},
	}}, nil
}

func (*trialStore) History(_ context.Context, q catalog.Query) ([]catalog.Release, error) {
	if q.TenantID != trialTenant || q.RuleID != trialRule ||
		q.VersionID != trialBase && q.VersionID != trialCandidate {
		return nil, catalog.ErrMissing
	}
	return []catalog.Release{
		{
			State: "COMMITTED",
			Items: []catalog.Item{
				{Enabled: true, Binding: catalog.Binding{Selector: catalog.Selector{Devices: []string{trialDevice}}}},
			},
		},
	}, nil
}

func (*trialStore) Bindings(context.Context, catalog.Query) ([]catalog.Binding, error) {
	return nil, nil
}

type trialAccess struct {
	catalog.Access
	reject         bool
	scripts        int
	result, reason string
}

func (a *trialAccess) Visible(_ context.Context, actor catalog.Actor, ids []string) ([]string, error) {
	if actor.TenantID != trialTenant || a.reject || len(ids) != 1 || ids[0] != trialDevice {
		return nil, nil
	}
	return ids, nil
}

func (a *trialAccess) TestScript(_ context.Context, tenant, rule string,
	script catalog.Script, input []byte,
) ([]byte, string, error) {
	a.scripts++
	if tenant != trialTenant || rule != trialRule || script.NodeID != "draft" || script.Source != "test" ||
		string(input) != `{"t":9}` {
		return nil, "", catalog.ErrDenied
	}
	return []byte(a.result), a.reason, nil
}

type trialLimit bool

func (l trialLimit) AllowN(_ context.Context, key string, limit ratelimit.Limit, n int) (ratelimit.Result, error) {
	if key != strings.ReplaceAll(trialTenant, "-", "")+":trial:tenant" || limit != ratelimit.PerMinute(30) || n != 1 {
		return ratelimit.Result{}, catalog.ErrDenied
	}
	return ratelimit.Result{Allowed: bool(l)}, nil
}

func trialService(t *testing.T) (context.Context, *Service, *trialStore, *trialAccess) {
	t.Helper()
	db := &trialStore{}
	port := &trialAccess{result: `{"ok":true}`}
	now := clock.NewFake(time.Unix(1700000000, 0).UTC())
	auth := authz.New(authz.RoleProviderFunc(func(_ context.Context, tenant, role string) (authz.Grant, error) {
		if tenant != trialTenant || role != "editor" {
			return authz.Grant{}, nil
		}
		return authz.Grant{Version: 1, Permissions: []string{"rule:rule:update"}}, nil
	}), authz.WithClock(now))
	svc := &Service{Catalog: catalog.New(db, port, now, "unit", nil), Clock: now, Limits: trialLimit(true), Auth: auth}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, TenantID: trialTenant, ID: trialUser, DataScope: principal.ScopeAll,
		Roles: []string{"editor"}, PermVersion: 1,
	})
	return ctx, svc, db, port
}

func trialSamples() []*rulev1.RuleSample {
	at := timestamppb.New(time.Unix(1700000000, 0).UTC())
	return []*rulev1.RuleSample{{
		Mid: "t1", Device: "devices/" + trialDevice, ArrivalTime: at, EventTime: at, ReceiveTime: at,
		Fields: []*rulev1.RuleSampleField{{
			Path: "temperature", Unit: "℃", SampleTime: at, Eligible: true, ModelVersion: 1,
			Value: &rulev1.RuleValue{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: 9}},
		}},
	}}
}

func TestTrialRPC(t *testing.T) {
	ctx, svc, db, port := trialService(t)
	test := &rulev1.TestRuleRequest{Name: trialResource, Samples: trialSamples()}
	got, err := svc.TestRule(ctx, test)
	if err != nil || got.Result.Status != "COMPLETE" || got.Result.Processed != 1 || len(got.Result.Trace) != 1 ||
		got.Result.Trace[0].State != "TRUE" {
		t.Fatal(got, err)
	}
	test.Version = trialVersionPrefix + trialBase
	got, err = svc.TestRule(ctx, test)
	if err != nil || got.Result.Trace[0].State != "FALSE" {
		t.Fatal(got, err)
	}
	compare := &rulev1.CompareRuleVersionsRequest{
		Name: trialResource, Samples: trialSamples(),
		Baseline: trialVersionPrefix + trialBase, Candidate: trialVersionPrefix + trialCandidate,
	}
	result, err := svc.CompareRuleVersions(ctx, compare)
	if err != nil || result.Baseline.FirstDifference != 1 || result.Candidate.FirstDifference != 1 ||
		result.FirstDifference != "1/NODE/choose/hot" {
		t.Fatal(result, err)
	}
	compare.Candidate = compare.Baseline
	result, err = svc.CompareRuleVersions(ctx, compare)
	if err != nil || result.FirstDifference != "" {
		t.Fatal(result, err)
	}
	compare.Candidate = ""
	result, err = svc.CompareRuleVersions(ctx, compare)
	if err != nil || result.FirstDifference != "1/NODE/choose/hot" {
		t.Fatal(result, err)
	}
	if port.scripts != 0 || len(db.audits) != 5 {
		t.Fatal(port.scripts, db.audits)
	}
	db.reject = true
	if _, err := svc.CompareRuleVersions(ctx, compare); !errors.Is(err, catalog.ErrDenied) {
		t.Fatal(err)
	}
	if _, err := svc.TestRule(ctx, test); !errors.Is(err, catalog.ErrDenied) {
		t.Fatal(err)
	}
}

func TestTrialBoundaries(t *testing.T) {
	ctx, svc, db, port := trialService(t)
	test := &rulev1.TestRuleRequest{Name: trialResource, Samples: trialSamples()}
	if _, err := svc.TestRule(t.Context(), test); err == nil {
		t.Fatal("anonymous")
	}
	test.Version = "rules/" + trialTenant + "/versions/" + trialBase
	if _, err := svc.TestRule(ctx, test); !errors.Is(err, catalog.ErrMissing) {
		t.Fatal(err)
	}
	test.Version = ""
	port.reject = true
	if _, err := svc.TestRule(ctx, test); !errors.Is(err, catalog.ErrMissing) {
		t.Fatal(err)
	}
	port.reject = false
	svc.Limits = trialLimit(false)
	if _, err := svc.TestRule(ctx, test); !errors.Is(err, ratelimit.ErrRateLimited) {
		t.Fatal(err)
	}
	svc.Limits = trialLimit(true)
	test.Samples[0].Mid = ""
	if _, err := svc.TestRule(ctx, test); err == nil {
		t.Fatal("missing MID")
	}
	for _, req := range []*rulev1.CompareRuleVersionsRequest{
		nil,
		{Name: "invalid"},
		{Name: trialResource, Baseline: "invalid"},
		{
			Name: trialResource, Baseline: trialVersionPrefix + trialBase,
			Candidate: "rules/" + trialUser + "/versions/" + trialBase,
		},
		{Name: trialResource, Baseline: trialVersionPrefix + trialBase, Samples: test.Samples},
	} {
		if _, err := svc.CompareRuleVersions(ctx, req); err == nil {
			t.Fatal(req)
		}
	}
	if len(db.audits) > 0 || port.scripts != 0 {
		t.Fatal("invalid input reached audit or script")
	}
}

func TestTrialScript(t *testing.T) {
	ctx, svc, db, port := trialService(t)
	req := &rulev1.TestRuleScriptRequest{Name: trialResource, Script: &rulev1.RuleScriptSource{
		NodeId: "draft", Source: "test",
	}, InputJson: `{"t":9}`}
	got, err := svc.TestRuleScript(ctx, req)
	if err != nil || got.OutputJson != port.result || port.scripts != 1 || len(db.audits) != 1 {
		t.Fatal(got, err)
	}
	port.reason = "TIMEOUT"
	got, err = svc.TestRuleScript(ctx, req)
	if err != nil || got.Reason != "TIMEOUT" || got.OutputJson != "" {
		t.Fatal(got, err)
	}
	port.reason, port.result = "", `{"t":true,"t":false}`
	got, err = svc.TestRuleScript(ctx, req)
	if err != nil || got.Reason != "OUTPUT_INVALID" || got.OutputJson != "" {
		t.Fatal(got, err)
	}
	req.InputJson = `{"t":[]}`
	if _, err := svc.TestRuleScript(ctx, req); err == nil {
		t.Fatal("non-scalar")
	}
	for _, body := range []string{`{"tenant_id":"other"}`, `{"nested.path":1}`, `{"grant_ref":"no"}`} {
		req.InputJson = body
		if _, err := svc.TestRuleScript(ctx, req); err == nil {
			t.Fatal("reserved field passed draft boundary")
		}
	}
	req.InputJson = `{"t":9}`
	db.reject = true
	if _, err := svc.TestRuleScript(ctx, req); !errors.Is(err, catalog.ErrDenied) {
		t.Fatal(err)
	}
	db.reject = false
	req.Script.Source = ""
	if _, err := svc.TestRuleScript(ctx, req); err == nil {
		t.Fatal("missing source")
	}
	svc.Limits = trialLimit(false)
	if _, err := svc.TestRuleScript(ctx, req); !errors.Is(err, ratelimit.ErrRateLimited) {
		t.Fatal(err)
	}
	req.Name = "missing"
	if _, err := svc.TestRuleScript(ctx, req); !errors.Is(err, catalog.ErrMissing) {
		t.Fatal(err)
	}
	if _, err := svc.TestRuleScript(t.Context(), req); err == nil {
		t.Fatal("anonymous")
	}
	viewer := principal.WithPrincipal(ctx, &principal.Principal{
		ID: trialUser, TenantID: trialTenant, Type: principal.TypeUser, Roles: []string{"viewer"},
		DataScope: principal.ScopeAll,
	})
	if _, err := svc.TestRuleScript(viewer, req); !errors.Is(err, authz.ErrDenied) {
		t.Fatal(err)
	}
	svc.Auth = nil
	if _, err := svc.TestRuleScript(ctx, req); !errors.Is(err, catalog.ErrDenied) {
		t.Fatal(err)
	}
	if port.scripts != 3 {
		t.Fatal(port.scripts)
	}
}

func TestTrialResponseLimit(t *testing.T) {
	prefix := strings.Repeat("n", 200) + "/"
	oversized := func(pending bool) *rulev1.RuleSimulationResult {
		r := &rulev1.RuleSimulationResult{Status: "COMPLETE", Processed: 256, FirstDifference: 3000}
		items := make([]*rulev1.RuleTrace, 3000)
		for i := range items {
			items[i] = &rulev1.RuleTrace{
				Path:    prefix + strconv.Itoa(i),
				Ordinal: 123,
				Kind:    "ACTION",
				State:   "RAISE",
				Object:  "devices/" + trialDevice,
				Digest:  make([]byte, 32),
			}
		}
		if pending {
			r.Pending = items
		} else {
			r.Trace = items
		}
		return r
	}
	out := &rulev1.CompareRuleVersionsResponse{Baseline: oversized(false), Candidate: oversized(true)}
	if err := fitResults(out.Baseline, out.Candidate); err != nil {
		t.Fatal(err)
	}
	data, err := protojson.Marshal(out)
	if err != nil || len(data) > 1<<20 || proto.Size(out) > 1<<20 {
		t.Fatal(err, len(data))
	}
	for _, r := range []*rulev1.RuleSimulationResult{out.Baseline, out.Candidate} {
		if r.Status != "TRUNCATED" || r.Reason != "OUTPUT_BYTES" || r.FirstDifference != 0 ||
			r.Trace[len(r.Trace)-1].Kind != "UNPROCESSED" {
			t.Fatal(r.Status, r.Reason)
		}
	}
	out.Baseline = &rulev1.RuleSimulationResult{FirstDifference: 1}
	out.Candidate = &rulev1.RuleSimulationResult{
		FirstDifference: 1,
		Pending:         []*rulev1.RuleTrace{{Kind: "TIMER", Path: "hold"}},
	}
	if firstDifference(out) != "1/TIMER/hold" {
		t.Fatal(firstDifference(out))
	}
	out.Candidate.Pending[0].Kind = "UNPROCESSED"
	if firstDifference(out) != "" {
		t.Fatal("truncation as difference")
	}
	out.Candidate.Pending[0].Path = "\xff"
	if err := fitResults(out.Candidate); !errors.Is(err, catalog.ErrIncomplete) {
		t.Fatal(err)
	}
}

func TestTrialInputLimit(t *testing.T) {
	ctx, svc, db, port := trialService(t)
	req := &rulev1.TestRuleRequest{Name: trialResource}
	text := strings.Repeat("x", 4096)
	for i := range 5 {
		sample := trialSamples()[0]
		sample.Mid = fmt.Sprintf("row%d", i)
		for j := range 54 {
			sample.Fields = append(sample.Fields, &rulev1.RuleSampleField{
				Path:  fmt.Sprintf("other%d", j),
				Value: &rulev1.RuleValue{Value: &rulev1.RuleValue_TextValue{TextValue: text}},
			})
		}
		req.Samples = append(req.Samples, sample)
	}
	out, err := svc.TestRule(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	r := out.Result
	if r.Status != "TRUNCATED" || r.Processed != 4 || r.Reason != "INPUT_BYTES" || len(r.Trace) != 5 {
		t.Fatal(r.Status, r.Processed, r.Reason, len(r.Trace))
	}
	if r.Trace[4].Kind != "UNPROCESSED" || r.Trace[4].Ordinal != 5 || len(db.audits) != 1 || port.scripts != 0 {
		t.Fatal(r.Trace[4])
	}
}
