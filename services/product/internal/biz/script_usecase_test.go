package biz_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

const sampleScript = "/* private-source */"

type scriptEnv struct {
	products          *mock.MockProductRepo
	repo              *mock.MockScriptRepo
	topics            *mock.MockTopicClassRepo
	runner            *mock.MockScriptRunner
	metrics           *mock.MockScriptMetrics
	usage             *mock.MockUsageRepo
	events            *mock.MockEventPublisher
	audits            *mock.MockAuditor
	drafts, publishes *mock.MockRateLimiter
	calls             []string
	product           *biz.Product
	draft             *biz.ScriptDraft
	target            biz.DraftTarget
	uc                *biz.ScriptUsecase
}

func newScriptEnv(t *testing.T) *scriptEnv {
	t.Helper()
	c := gomock.NewController(t)
	e := &scriptEnv{
		products: mock.NewMockProductRepo(c), repo: mock.NewMockScriptRepo(c),
		topics: mock.NewMockTopicClassRepo(c), runner: mock.NewMockScriptRunner(c), metrics: mock.NewMockScriptMetrics(c),
		usage: mock.NewMockUsageRepo(c), events: mock.NewMockEventPublisher(c), audits: mock.NewMockAuditor(c),
		drafts: mock.NewMockRateLimiter(c), publishes: mock.NewMockRateLimiter(c), product: productAt(1),
		target: biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID},
		draft: &biz.ScriptDraft{
			TenantID: testTenant, ProductID: tmProductID, Revision: 2,
			Source: sampleScript, SourceSHA256: biz.ScriptDigest(sampleScript),
		},
	}
	e.product.DataFormat = biz.DataFormatRaw
	e.uc = biz.NewScriptUsecase(biz.ScriptDeps{
		Tx:       directTx{calls: &e.calls},
		Products: e.products, Scripts: e.repo, TopicClasses: e.topics, Usage: e.usage, Runner: e.runner,
		DraftLimiter: e.drafts, PublishLimiter: e.publishes, Events: e.events, Auditor: e.audits,
		IDs: &seqIDs{}, Metrics: e.metrics, Quota: biz.Quota{ScriptVersionsPerProduct: 3, TSLBytesPerTenant: 1000},
	})
	return e
}

func (e *scriptEnv) read(lock biz.LockMode, d *biz.ScriptDraft) {
	e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, lock).Return(e.product, nil)
	e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(d, nil)
}

func (e *scriptEnv) publishCheck(r *biz.ScriptResult, err error) {
	e.drafts.EXPECT().Allow(gomock.Any(), testTenant)
	e.publishes.EXPECT().Allow(gomock.Any(), testTenant)
	e.read(biz.LockNone, e.draft)
	if r != nil || err != nil {
		e.runner.EXPECT().RunDraft(gomock.Any(), e.draft, biz.ScriptInput{Function: biz.ScriptRawToProtocol}).Return(r, err)
	}
}

func (e *scriptEnv) writes(fs []biz.ScriptFunction, usageErr error) {
	v := &biz.ScriptVersion{
		ID: versionID, TenantID: testTenant, ProductID: tmProductID, Version: e.product.ScriptVersion + 1,
		Source: e.draft.Source, SourceSHA256: e.draft.SourceSHA256, Description: "v", Functions: fs,
	}
	next := *e.draft
	next.BaseVersion = v.Version
	updated := *e.product
	updated.Revision++
	updated.ScriptVersion = v.Version
	e.repo.EXPECT().InsertVersion(gomock.Any(), v).Return(v, nil)
	e.repo.EXPECT().SaveDraft(gomock.Any(), &next).Return(&next, nil)
	e.repo.EXPECT().SetScriptVersion(gomock.Any(), testTenant, tmProductID, v.Version).Return(&updated, nil)
	e.events.EXPECT().Publish(gomock.Any(), biz.Event{
		TenantID: testTenant, AggregateID: tmProductID.String(), AggregateVersion: updated.Revision,
		Payload: biz.ProductChanged{
			ProductKey: updated.ProductKey, Revision: updated.Revision,
			Change: biz.ChangeScriptPublished, ThingModelVersion: updated.ThingModelVersion,
		},
	})
	e.audits.EXPECT().Record(gomock.Any(), biz.AuditEntry{
		TenantID: testTenant, Entity: "script_version", Action: "published", ResourceType: biz.ScriptVersionResourceType,
		ResourceName: biz.ScriptVersionResourceName(tmProductID, v.ID),
		New:          biz.ScriptAudit{SourceSHA256: v.SourceSHA256, SourceBytes: len(sampleScript), Version: v.Version, Functions: fs},
	})
	e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, int64(len(sampleScript)), int64(1000)).Return(usageErr)
}

func TestScriptLimits(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"save", "revert", "run", "publish", "publish-second"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newScriptEnv(t)
			if name == "publish-second" {
				e.drafts.EXPECT().Allow(gomock.Any(), testTenant)
				e.publishes.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
			} else {
				e.drafts.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
			}
			var err error
			switch name {
			case "save":
				_, err = e.uc.UpdateDraft(t.Context(), e.target, new("x"))
			case "revert":
				_, err = e.uc.RevertDraft(t.Context(), e.target, versionID)
			case "run":
				_, err = e.uc.RunDraft(t.Context(), e.target, biz.ScriptInput{})
			default:
				_, err = e.uc.Publish(t.Context(), e.target, "")
			}
			require.ErrorIs(t, err, errLimited)
			assert.Empty(t, e.calls)
		})
	}
}

func TestScriptLoadRules(t *testing.T) {
	t.Parallel()
	for outcome := int32(1); outcome <= 6; outcome++ {
		t.Run(fmt.Sprintf("status_%d", outcome), func(t *testing.T) {
			t.Parallel()
			e := newScriptEnv(t)
			e.product.DataFormat = biz.DataFormatAlinkJSON
			fs := []biz.ScriptFunction{biz.ScriptTransformPayload}
			e.publishCheck(&biz.ScriptResult{Outcome: outcome, Functions: fs}, nil)
			e.read(biz.LockUpdate, e.draft)
			e.writes(fs, nil)
			e.metrics.EXPECT().ScriptPublished(biz.PublishResultPublished)
			rec := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
			ctx, span := tp.Tracer("test").Start(t.Context(), "product.PublishScriptDraft")
			got, err := e.uc.Publish(ctx, e.target, "v")
			span.End()
			require.NoError(t, err)
			assert.Empty(t, got.Source)
			assert.Equal(t, fs, got.Functions)
			require.Len(t, rec.Ended(), 2)
			child := rec.Ended()[0]
			assert.Equal(t, "product.CheckScript", child.Name())
			attrs := spanAttrs(child)
			assert.Equal(t, int64(len(sampleScript)), attrs["iot.script.source_bytes"].AsInt64())
			assert.Equal(t, []string{"transformPayload"}, attrs["iot.script.implemented_functions"].AsStringSlice())
			assert.NotContains(t, fmt.Sprint(child.Attributes(), child.Events()), "private-source")
		})
		t.Run(fmt.Sprintf("empty_%d", outcome), func(t *testing.T) {
			t.Parallel()
			e := newScriptEnv(t)
			e.publishCheck(&biz.ScriptResult{Outcome: outcome, ErrorMessage: "异常（3:1）"}, nil)
			e.metrics.EXPECT().ScriptPublished(biz.PublishResultInvalid)
			_, err := e.uc.Publish(t.Context(), e.target, "")
			require.ErrorIs(t, err, biz.ErrProductScriptInvalid)
			meta := errorx.From(err).Metadata()
			assert.Equal(t, "load_failed", meta["rule"])
			assert.Equal(t, "异常（3:1）", meta["detail"])
			assert.Len(t, e.calls, 1)
		})
	}
}

func TestScriptPublishRechecks(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"raw", "topic", "edited", "changed", "count", "bytes", "corrupt", "identical"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newScriptEnv(t)
			fs := []biz.ScriptFunction{biz.ScriptRawToProtocol}
			if name == "raw" {
				fs = []biz.ScriptFunction{biz.ScriptTransformPayload}
			}
			if name == "identical" {
				e.publishCheck(nil, nil)
			} else {
				e.publishCheck(&biz.ScriptResult{Functions: fs}, nil)
			}
			if name == "count" || name == "corrupt" || name == "identical" {
				e.product.ScriptVersion = 2
				if name == "count" {
					e.product.ScriptVersion = 3
				}
				v := &biz.ScriptVersion{Source: sampleScript, SourceSHA256: e.draft.SourceSHA256, Version: e.product.ScriptVersion}
				switch name {
				case "count":
					v.Source = "old"
					v.SourceSHA256 = biz.ScriptDigest(v.Source)
				case "corrupt":
					v.SourceSHA256 = strings.Repeat("0", 64)
				}
				e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, v.Version).Return(v, nil)
			}
			locked := *e.draft
			if name == "edited" {
				locked.Revision++
			}
			if name == "changed" {
				locked.Source = "new"
			}
			if name != "identical" {
				e.read(biz.LockUpdate, &locked)
			}
			if name != "edited" && name != "changed" && name != "raw" && name != "identical" {
				e.topics.EXPECT().ListTopicClasses(gomock.Any(), testTenant, tmProductID).
					Return([]*biz.TopicClass{{ScriptEnabled: name == "topic"}}, nil)
			}
			var expected error
			switch name {
			case "raw", "topic":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultInvalid)
				expected = biz.ErrProductScriptInvalid
			case "edited", "changed":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultConflict)
				expected = biz.ErrConflict
			case "count":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultQuotaExceeded)
				e.metrics.EXPECT().QuotaRejected(biz.QuotaScriptVersionsPerProduct)
				expected = biz.ErrQuotaExceeded
			case "bytes":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultQuotaExceeded)
				e.writes(fs, biz.QuotaExceeded(biz.QuotaTSLBytesPerTenant))
				expected = biz.ErrQuotaExceeded
			case "corrupt":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultPublished)
				e.writes(fs, nil)
			case "identical":
				e.metrics.EXPECT().ScriptPublished(biz.PublishResultUnchanged)
				expected = biz.ErrProductScriptUnchanged
			}
			got, err := e.uc.Publish(t.Context(), e.target, "v")
			require.ErrorIs(t, err, expected)
			switch name {
			case "raw":
				assert.Equal(t, "rawDataToProtocol", errorx.From(err).Metadata()["function"])
				assert.Equal(t, "data_format", errorx.From(err).Metadata()["required_by"])
			case "topic":
				assert.Equal(t, "transformPayload", errorx.From(err).Metadata()["function"])
				assert.Equal(t, "topic_class", errorx.From(err).Metadata()["required_by"])
			case "count":
				assert.Equal(t, biz.QuotaScriptVersionsPerProduct, errorx.From(err).Metadata()["quota"])
			case "bytes":
				assert.Nil(t, got)
			case "corrupt":
				assert.Equal(t, int64(3), got.Version)
			case "identical":
				assert.Equal(t, "2", errorx.From(err).Metadata()["version"])
			}
		})
	}
}

func TestScriptDraftValidation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newScriptEnv(t)
	for _, s := range []string{"\x00", "\xff", strings.Repeat("a", 131073)} {
		_, err := e.uc.UpdateDraft(ctx, e.target, &s)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	_, err := e.uc.Publish(ctx, e.target, "bad\x00")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	for _, data := range []string{"", "null", "[]", "1", "true", `{"x":}`, "{\"x\":\"\xff\"}"} {
		e.drafts.EXPECT().Allow(gomock.Any(), testTenant)
		_, err := e.uc.RunDraft(ctx, e.target, biz.ScriptInput{Function: biz.ScriptProtocolToRaw, Data: []byte(data)})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	assert.Empty(t, e.calls)
	e.draft.Source, e.draft.SourceSHA256 = "", biz.ScriptDigest("")
	e.publishCheck(nil, nil)
	e.metrics.EXPECT().ScriptPublished(biz.PublishResultInvalid)
	_, err = e.uc.Publish(ctx, e.target, "")
	require.ErrorIs(t, err, biz.ErrProductScriptInvalid)
	assert.Equal(t, "empty_source", errorx.From(err).Metadata()["rule"])
	e.read(biz.LockNone, e.draft)
	e.drafts.EXPECT().Allow(gomock.Any(), testTenant)
	_, err = e.uc.RunDraft(ctx, e.target, biz.ScriptInput{Function: biz.ScriptRawToProtocol})
	require.ErrorIs(t, err, biz.ErrProductScriptInvalid)
	assert.Equal(t, "empty_source", errorx.From(err).Metadata()["rule"])
}

func TestScriptRunAuditFailure(t *testing.T) {
	t.Parallel()
	e := newScriptEnv(t)
	input := biz.ScriptInput{Function: biz.ScriptProtocolToRaw, Data: []byte(` {"private":true} `)}
	e.drafts.EXPECT().Allow(gomock.Any(), testTenant)
	e.read(biz.LockNone, e.draft)
	e.runner.EXPECT().RunDraft(gomock.Any(), e.draft, input).Return(&biz.ScriptResult{Outcome: 1, Data: []byte("private-output")}, nil)
	e.audits.EXPECT().Record(gomock.Any(), biz.AuditEntry{
		TenantID: testTenant, Entity: "script_draft", Action: "executed", ResourceType: biz.ScriptDraftResourceType,
		ResourceName: biz.ScriptDraftResourceName(tmProductID),
		New:          biz.ScriptRunAudit{Function: input.Function, Outcome: 1, SourceSHA256: e.draft.SourceSHA256},
	}).Return(errors.New("outbox"))
	got, err := e.uc.RunDraft(t.Context(), e.target, input)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	assert.Nil(t, got)
	assert.NotContains(t, err.Error(), "private-")
}
