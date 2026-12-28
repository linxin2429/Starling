package sink

import (
	"context"
	"crypto/rand"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

type controls struct {
	target  biz.Target
	test    biz.Probe
	outcome biz.Delivery
	changed biz.Change
	issued  biz.Ticket
	pages   []biz.Page
	err     error
}

func setup(t *testing.T) (*Service, *controls, context.Context) {
	t.Helper()
	pager, err := pagination.NewPager(rand.Text()+rand.Text(), "")
	require.NoError(t, err)
	actor := &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: idgen.NewString(),
		DataScope: principal.ScopeAll,
	}
	now := time.Unix(1800000000, 0).UTC()
	d := &biz.Destination{Protocol: biz.Webhook, Host: "example.org", Port: 443, Path: "/one"}
	d.Normalize()
	id := idgen.NewString()
	c := &controls{
		target: biz.Target{
			ID: id, DisplayName: "示例", Revision: 9, ActiveRevision: 1, State: biz.Active, Circuit: biz.Closed,
			Published: d, Created: now, Updated: now,
		},
		test: biz.Probe{
			ID: idgen.NewString(), TargetID: id, Created: now, State: "PASSED",
			Phases: []biz.Phase{{Name: "DNS", State: "PASSED", Duration: time.Millisecond}},
		},
		outcome: biz.Delivery{
			ID: idgen.NewString(), TargetID: id, ActionID: idgen.NewString(), Created: now,
			Revision: 8, State: biz.Unknown, Unresolved: true,
			Attempts: []biz.Attempt{{ID: idgen.NewString(), Purpose: biz.Send}},
		},
	}
	return &Service{Management: c, Issuer: c, Pager: pager, Clock: clock.NewFake(now.Add(time.Minute))}, c,
		principal.WithPrincipal(t.Context(), actor)
}

func (c *controls) Change(_ context.Context, _ biz.Actor, change biz.Change) (biz.Mutation, error) {
	c.changed = change
	return biz.Mutation{Target: &c.target, Test: &c.test, Delivery: &c.outcome}, c.err
}

func (c *controls) Get(context.Context, biz.Actor, string) (*biz.Target, error) {
	return &c.target, c.err
}

func (c *controls) List(context.Context, biz.Actor, listing.Query) ([]biz.Target, int32, error) {
	return []biz.Target{c.target, c.target}, 2, c.err
}

func (c *controls) Preview(context.Context, biz.Actor, string, int64) (biz.Diff, error) {
	return biz.Diff{Bindings: 3, Draft: 2}, c.err
}

func (c *controls) Stats(context.Context, biz.Actor, string) (biz.Stats, error) {
	return biz.Stats{Count: 5, Outcomes: map[string]int64{"FAILED": 7}}, c.err
}

func (c *controls) GetTest(context.Context, biz.Actor, string, string) (*biz.Probe, error) {
	return &c.test, c.err
}

func (c *controls) ListTests(_ context.Context, _ biz.Actor, _ string, p biz.Page) ([]biz.Probe, error) {
	c.pages = append(c.pages, p)
	return []biz.Probe{c.test, c.test}, c.err
}

func (c *controls) GetDelivery(context.Context, biz.Actor, string, string) (*biz.Delivery, error) {
	return &c.outcome, c.err
}

func (c *controls) ListDeliveries(_ context.Context, _ biz.Actor, _ string, p biz.Page) ([]biz.Delivery, error) {
	c.pages = append(c.pages, p)
	return []biz.Delivery{c.outcome, c.outcome}, c.err
}

func (c *controls) Issue(_ context.Context, q biz.Ticket) (*biz.Material, error) {
	c.issued = q
	purpose := biz.Send
	if q.Probe {
		purpose = biz.ProbeOnly
	}
	return &biz.Material{
		TargetID: c.target.ID, Config: *c.target.Published, Purpose: purpose,
		Credential: biz.Credential{SigningKey: []byte(rand.Text() + rand.Text())},
	}, c.err
}

func TestTargetMutations(t *testing.T) {
	s, c, ctx := setup(t)
	name := "ruleSinks/" + c.target.ID
	etag := aip.Etag(9)
	v := target(&c.target)
	_, err := s.CreateRuleSink(ctx, &v1.CreateRuleSinkRequest{RuleSink: v})
	require.Error(t, err)
	v.Name = ""
	created, err := s.CreateRuleSink(ctx, &v1.CreateRuleSinkRequest{RuleSink: v, RequestId: uuid.NewV4().String()})
	require.NoError(t, err)
	require.Equal(t, name, created.GetName())
	require.NotZero(t, c.changed.RequestDigest)
	require.Equal(t, biz.Create, c.changed.Operation)
	require.Equal(t, c.target.Published, c.changed.Config)
	v.Name = name
	mask := &fieldmaskpb.FieldMask{Paths: []string{"display_name", "destination"}}
	_, err = s.UpdateRuleSink(ctx, &v1.UpdateRuleSinkRequest{RuleSink: v, UpdateMask: mask})
	require.NoError(t, err)
	require.Equal(t, biz.Edit, c.changed.Operation)
	require.Equal(t, int64(9), c.changed.Expected)
	require.Equal(t, c.target.DisplayName, *c.changed.DisplayName)
	mask.Paths = []string{"state"}
	_, err = s.UpdateRuleSink(ctx, &v1.UpdateRuleSinkRequest{RuleSink: v, UpdateMask: mask})
	require.Error(t, err)
	secret := rand.Text() + rand.Text()
	staged, err := s.StageRuleSinkCredential(ctx, &v1.StageRuleSinkCredentialRequest{
		Name: name, Etag: etag, Credential: &v1.SinkCredential{SigningKey: []byte(secret)}, TargetRevision: 1,
	})
	require.NoError(t, err)
	require.NotContains(t, staged.String(), secret)
	require.Equal(t, biz.Stage, c.changed.Operation)
	require.Empty(t, c.changed.Credential.SigningKey)
	_, err = s.StageRuleSinkCredential(ctx, &v1.StageRuleSinkCredentialRequest{})
	require.ErrorIs(t, err, biz.ErrEndpoint)
	test, err := s.TestRuleSinkConnection(ctx, &v1.TestRuleSinkConnectionRequest{
		Name: name, Etag: etag, TargetRevision: 1, CredentialVersion: 4,
	})
	require.NoError(t, err)
	require.Equal(t, biz.Test, c.changed.Operation)
	require.Equal(t, int64(4), c.changed.CredentialVersion)
	require.Equal(t, name+"/tests/"+c.test.ID, test.GetName())
	_, err = s.ActivateRuleSinkCredential(ctx, &v1.ActivateRuleSinkCredentialRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Activate, c.changed.Operation)
	_, err = s.PublishRuleSink(ctx, &v1.PublishRuleSinkRequest{
		Name: name, Etag: etag,
		DraftRevision: 3, DiffDigest: []byte("x"),
	})
	require.NoError(t, err)
	require.Equal(t, biz.Publish, c.changed.Operation)
	require.Equal(t, int64(3), c.changed.Revision)
	require.Equal(t, []byte("x"), c.changed.DiffDigest)
	_, err = s.EnableRuleSink(ctx, &v1.EnableRuleSinkRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Enable, c.changed.Operation)
	_, err = s.ResetRuleSinkCircuit(ctx, &v1.ResetRuleSinkCircuitRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Reset, c.changed.Operation)
	_, err = s.RevokeRuleSinkCredential(ctx, &v1.RevokeRuleSinkCredentialRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Revoke, c.changed.Operation)
	_, err = s.DisableRuleSink(ctx, &v1.DisableRuleSinkRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Disable, c.changed.Operation)
	_, err = s.DeleteRuleSink(ctx, &v1.DeleteRuleSinkRequest{Name: name, Etag: etag})
	require.NoError(t, err)
	require.Equal(t, biz.Delete, c.changed.Operation)
}

func TestManagementReading(t *testing.T) {
	s, c, ctx := setup(t)
	name := "ruleSinks/" + c.target.ID
	obj, err := s.GetRuleSink(ctx, &v1.GetRuleSinkRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, aip.Etag(9), obj.GetEtag())
	list, err := s.ListRuleSinks(ctx, &v1.ListRuleSinksRequest{
		PageSize: 1, Filter: `state = "ACTIVE" AND protocol = "webhook"`, OrderBy: "create_time desc,name desc",
	})
	require.NoError(t, err)
	require.Len(t, list.GetRuleSinks(), 1)
	require.NotEmpty(t, list.GetNextPageToken())
	diff, err := s.PreviewRuleSink(ctx, &v1.PreviewRuleSinkRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, int64(3), diff.GetBindingCount())
	stats, err := s.GetRuleSinkStats(ctx, &v1.GetRuleSinkStatsRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, int64(5), stats.GetPendingCount())
	test, err := s.GetRuleSinkTest(ctx, &v1.GetRuleSinkTestRequest{Name: name + "/tests/" + c.test.ID})
	require.NoError(t, err)
	require.Len(t, test.GetPhases(), 1)
	deliveryName := name + "/deliveries/" + c.outcome.ID
	item, err := s.GetRuleSinkDelivery(ctx, &v1.GetRuleSinkDeliveryRequest{Name: deliveryName})
	require.NoError(t, err)
	require.Len(t, item.GetAttempts(), 1)
	reconciled, err := s.ReconcileRuleSinkDelivery(ctx, &v1.ReconcileRuleSinkDeliveryRequest{
		Name: deliveryName, Etag: item.GetEtag(), RequestId: uuid.NewV4().String(), Reason: "核对",
	})
	require.NoError(t, err)
	require.True(t, reconciled.GetUnresolved())
	require.Equal(t, biz.Reconcile, c.changed.Operation)
	require.Equal(t, c.outcome.ID, c.changed.DeliveryID)
}

func TestHistoryCursors(t *testing.T) {
	s, c, ctx := setup(t)
	name := "ruleSinks/" + c.target.ID
	tests := &v1.ListRuleSinkTestsRequest{Parent: name, PageSize: 1, Filter: `state="PASSED"`}
	page, err := s.ListRuleSinkTests(ctx, tests)
	require.NoError(t, err)
	require.Len(t, page.GetRuleSinkTests(), 1)
	require.NotEmpty(t, page.GetNextPageToken())
	tests.PageToken = page.GetNextPageToken()
	_, err = s.ListRuleSinkTests(ctx, tests)
	require.NoError(t, err)
	require.Equal(t, c.test.ID, c.pages[1].BeforeID)
	require.Equal(t, c.pages[0].Until, c.pages[1].Until)
	tests.Parent = "ruleSinks/" + idgen.NewString()
	_, err = s.ListRuleSinkTests(ctx, tests)
	require.Error(t, err)
	deliveries := &v1.ListRuleSinkDeliveriesRequest{Parent: name, PageSize: 1, PageToken: page.GetNextPageToken()}
	_, err = s.ListRuleSinkDeliveries(ctx, deliveries)
	require.Error(t, err)
	deliveries.PageToken = ""
	deliveries.StartTime = timestamppb.New(s.Clock.Now().Add(-time.Hour))
	deliveries.EndTime = timestamppb.New(s.Clock.Now())
	reports, err := s.ListRuleSinkDeliveries(ctx, deliveries)
	require.NoError(t, err)
	require.NotEmpty(t, reports.GetNextPageToken())
	require.Len(t, reports.GetRuleSinkDeliveries(), 1)
	deliveries.PageToken = reports.GetNextPageToken()
	_, err = s.ListRuleSinkDeliveries(ctx, deliveries)
	require.NoError(t, err)
	require.Equal(t, c.outcome.ID, c.pages[3].BeforeID)
	deliveries.StartTime = nil
	deliveries.PageToken = ""
	deliveries.PageSize = 0
	_, err = s.ListRuleSinkDeliveries(ctx, deliveries)
	require.NoError(t, err)
	deliveries.StartTime = timestamppb.New(s.Clock.Now().Add(-48 * time.Hour))
	_, err = s.ListRuleSinkDeliveries(ctx, deliveries)
	require.Error(t, err)
}

func TestBadRequests(t *testing.T) {
	s, c, ctx := setup(t)
	name := "ruleSinks/" + c.target.ID
	for _, filter := range []string{`state="BOGUS"`, `protocol="http"`, "bogus", "unknown=9"} {
		_, err := s.ListRuleSinks(ctx, &v1.ListRuleSinksRequest{Filter: filter})
		require.Error(t, err)
	}
	_, err := s.ListRuleSinks(ctx, &v1.ListRuleSinksRequest{OrderBy: "name asc"})
	require.Error(t, err)
	for _, bad := range []*v1.ListRuleSinkTestsRequest{
		{Parent: "wrong"},
		{Parent: name, PageSize: -1},
		{Parent: name, Filter: "?"},
		{Parent: name, Filter: `state="OTHER"`},
	} {
		_, err = s.ListRuleSinkTests(ctx, bad)
		require.Error(t, err)
	}
	_, err = s.GetRuleSink(ctx, &v1.GetRuleSinkRequest{Name: "broken"})
	require.Error(t, err)
	_, err = s.GetRuleSinkDelivery(ctx, &v1.GetRuleSinkDeliveryRequest{Name: name + "/tests/" + c.test.ID})
	require.Error(t, err)
	_, err = s.DeleteRuleSink(ctx, &v1.DeleteRuleSinkRequest{Name: name})
	require.Error(t, err)
	_, err = s.EnableRuleSink(t.Context(), &v1.EnableRuleSinkRequest{Name: name, Etag: aip.Etag(9)})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.UpdateRuleSink(ctx, &v1.UpdateRuleSinkRequest{
		RuleSink:   &v1.RuleSink{Name: name},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"destination"}},
	})
	require.Error(t, err)
	c.err = biz.ErrUnavailable
	_, err = s.GetRuleSink(ctx, &v1.GetRuleSinkRequest{Name: name})
	require.ErrorIs(t, err, c.err)
}

func TestGroupServiceIdentity(t *testing.T) {
	s, c, _ := setup(t)
	auth := &principal.Principal{Type: principal.TypeService, ID: "rule-sink-blue", IssuedBy: "rule-sink-blue"}
	ctx := principal.WithPrincipal(t.Context(), auth)
	req := &v1.AuthorizeSinkAttemptRequest{
		TenantId: idgen.NewString(), Group: "blue",
		Work:      &v1.AuthorizeSinkAttemptRequest_DeliveryId{DeliveryId: idgen.NewString()},
		AttemptId: idgen.NewString(), RequestId: uuid.NewV4().String(), LeaseGeneration: 3,
	}
	result, err := s.AuthorizeSinkAttempt(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, result.GetCredential().GetSigningKey())
	require.Equal(t, req.GetDeliveryId(), c.issued.WorkID)
	req.Work = &v1.AuthorizeSinkAttemptRequest_TestId{TestId: idgen.NewString()}
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.NoError(t, err)
	require.True(t, c.issued.Probe)
	req.Group = "other"
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
	req.Group = "blue"
	req.RequestId = idgen.NewString()
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
	req.RequestId = uuid.NewV4().String()
	auth.IssuedBy = "rule-sink-other"
	_, err = s.AuthorizeSinkAttempt(ctx, req)
	require.ErrorIs(t, err, biz.ErrDenied)
}
