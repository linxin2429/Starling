package biz_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	tcProductID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000cc")
	tcID        = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001") // seqIDs 的第一个 ID
)

// tcEnv 是 Topic 类用例的测试环境：真实用例 + mock 仓储与端口。
type tcEnv struct {
	products *mock.MockProductRepo
	repo     *mock.MockTopicClassRepo
	scripts  *mock.MockScriptRepo
	events   *mock.MockEventPublisher
	auditor  *mock.MockAuditor
	metrics  *mock.MockTopicClassMetrics
	txCalls  []string
	uc       *biz.TopicClassUsecase
	ctx      context.Context
}

func newTCEnv(t *testing.T) *tcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &tcEnv{
		products: mock.NewMockProductRepo(ctrl), repo: mock.NewMockTopicClassRepo(ctrl), scripts: mock.NewMockScriptRepo(ctrl),
		events: mock.NewMockEventPublisher(ctrl), auditor: mock.NewMockAuditor(ctrl),
		metrics: mock.NewMockTopicClassMetrics(ctrl), ctx: userCtx(testTenant),
	}
	e.uc = biz.NewTopicClassUsecase(biz.TopicClassDeps{
		Tx: directTx{calls: &e.txCalls}, Events: e.events, Auditor: e.auditor, IDs: &seqIDs{}, Products: e.products,
		TopicClasses: e.repo, Scripts: e.scripts, Metrics: e.metrics,
	})
	return e
}

// tcProduct 返回 Topic 类所属的产品（state 为产品状态）。
func tcProduct(state biz.ProductState) *biz.Product {
	p := storedProduct(tcProductID)
	p.State = state
	return p
}

func storedClass(path string, access biz.TopicAccess) *biz.TopicClass {
	return &biz.TopicClass{
		ID: tcID, TenantID: testTenant, ProductID: tcProductID, Path: path, Access: access, Description: "d",
		Revision: 2, CreatedAt: testNow, UpdatedAt: testNow,
	}
}

// expectLocked 期望先以 FOR UPDATE 锁定产品行（D6）。
func (e *tcEnv) expectLocked(p *biz.Product) *gomock.Call {
	return e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tcProductID, biz.LockUpdate).Return(p, nil)
}

// expectChanged 期望递增产品 revision、发布 product.changed（TOPIC_CLASSES_CHANGED）并写一条 Topic 类审计，返回审计内容。
func (e *tcEnv) expectChanged(t *testing.T, p *biz.Product, after *gomock.Call) *biz.AuditEntry {
	t.Helper()
	touched := *p
	touched.Revision++
	entry := &biz.AuditEntry{}
	gomock.InOrder(
		after,
		e.repo.EXPECT().TouchProduct(gomock.Any(), testTenant, tcProductID).Return(&touched, nil),
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, evs ...biz.Event) error {
			require.Len(t, evs, 1)
			assert.Equal(t, touched.Revision, evs[0].AggregateVersion)
			assert.Equal(t, tcProductID.String(), evs[0].AggregateID)
			assert.Equal(t, biz.ProductChanged{
				ProductKey: p.ProductKey, Revision: touched.Revision, Change: biz.ChangeTopicClassesChanged,
			}, evs[0].Payload)
			return nil
		}),
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, es ...biz.AuditEntry) error {
			require.Len(t, es, 1)
			*entry = es[0]
			return nil
		}),
	)
	return entry
}

func TestTopicClassCreate(t *testing.T) {
	t.Parallel()
	in := biz.TopicClassInput{
		TenantID: testTenant, ProductID: tcProductID, Path: "telemetry/up", Access: biz.TopicAccessPub, Description: "上行",
	}

	for _, state := range []biz.ProductState{biz.ProductDeveloping, biz.ProductPublished} {
		t.Run("创建成功："+string(state), func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			p := tcProduct(state)
			count := e.repo.EXPECT().CountTopicClasses(gomock.Any(), testTenant, tcProductID).
				Return(biz.MaxTopicClassesPerProduct-1, nil)
			insert := e.repo.EXPECT().InsertTopicClass(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
					assert.Equal(t, tcID, c.ID)
					assert.Equal(t, in.Path, c.Path)
					assert.Equal(t, in.Access, c.Access)
					out := *c
					out.Revision = 1
					return &out, nil
				})
			gomock.InOrder(e.expectLocked(p), count, insert)
			entry := e.expectChanged(t, p, insert)
			got, err := e.uc.Create(e.ctx, in)
			require.NoError(t, err)
			assert.Equal(t, "/a1B2c3D4e5F/${deviceName}/user/telemetry/up", got.Template())
			assert.Equal(t, "topic_class", entry.Entity)
			assert.Equal(t, "created", entry.Action)
			assert.Equal(t, biz.TopicClassResourceType, entry.ResourceType)
			assert.Equal(t, "products/"+tcProductID.String()+"/topicClasses/"+tcID.String(), entry.ResourceName)
			assert.Nil(t, entry.Old)
			assert.Same(t, got, entry.New)
			assert.Equal(t, []string{"tx:" + testTenant.String()}, e.txCalls)
		})
	}

	t.Run("第 51 个超出配额", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		e.expectLocked(tcProduct(biz.ProductDeveloping))
		e.repo.EXPECT().CountTopicClasses(gomock.Any(), testTenant, tcProductID).Return(biz.MaxTopicClassesPerProduct, nil)
		e.metrics.EXPECT().QuotaRejected(biz.QuotaTopicClassesPerProduct)
		_, err := e.uc.Create(e.ctx, in)
		assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
		assert.Equal(t, biz.QuotaTopicClassesPerProduct, errorx.From(err).Metadata()["quota"])
	})

	// 设备协议 §3.3 的每条规则一个用例（protocol/topic 判定，biz 映射为 TOPIC_CLASS_INVALID 的 rule）
	long := strings.Repeat("a", 64)
	rules := []struct {
		name   string
		path   string
		access biz.TopicAccess
		rule   string
	}{
		{"级别为空", "a//b", biz.TopicAccessPub, topic.RuleInvalidLevel},
		{"非法字符", "a/b.c", biz.TopicAccessPub, topic.RuleInvalidLevel},
		{"单级超过 64 字节", long + "a", biz.TopicAccessPub, topic.RuleInvalidLevel},
		{"超过 5 级", "a/b/c/d/e/f", biz.TopicAccessPub, topic.RuleLevelCount},
		{"总长超过 150 字节", long + "/" + long + "/" + strings.Repeat("a", 21), biz.TopicAccessPub, topic.RulePathTooLong},
		{"发布类使用 +", "a/+", biz.TopicAccessPub, topic.RuleWildcardNotAllowed},
		{"发布订阅类使用 #", "a/#", biz.TopicAccessAll, topic.RuleWildcardNotAllowed},
		{"# 不在末级", "#/a", biz.TopicAccessSub, topic.RuleWildcardPosition},
		{"未知权限", "a", biz.TopicAccess("rw"), topic.RuleInvalidAccess},
	}
	for _, tc := range rules {
		t.Run("规则："+tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			e.expectLocked(tcProduct(biz.ProductDeveloping))
			bad := in
			bad.Path, bad.Access = tc.path, tc.access
			_, err := e.uc.Create(e.ctx, bad)
			require.ErrorIs(t, err, biz.ErrTopicClassInvalid)
			assert.Equal(t, tc.rule, errorx.From(err).Metadata()["rule"])
		})
	}

	// 订阅类可以使用通配符，150 字节与 5 级为边界
	bounds := []struct {
		name   string
		path   string
		access biz.TopicAccess
	}{
		{"订阅类使用 + 与 #", "a/+/b/#", biz.TopicAccessSub},
		{"总长 150 字节", long + "/" + long + "/" + strings.Repeat("a", 20), biz.TopicAccessPub},
		{"5 级", "a/b/c/d/e", biz.TopicAccessAll},
	}
	for _, c := range bounds {
		t.Run("边界："+c.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			p := tcProduct(biz.ProductDeveloping)
			e.expectLocked(p)
			e.repo.EXPECT().CountTopicClasses(gomock.Any(), testTenant, tcProductID).Return(0, nil)
			insert := e.repo.EXPECT().InsertTopicClass(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, c *biz.TopicClass) (*biz.TopicClass, error) { return c, nil })
			e.expectChanged(t, p, insert)
			ok := in
			ok.Path, ok.Access = c.path, c.access
			_, err := e.uc.Create(e.ctx, ok)
			require.NoError(t, err)
		})
	}

	// 必填校验在事务之前
	required := []struct {
		name  string
		blank func(*biz.TopicClassInput)
		field string
	}{
		{"path 为空", func(r *biz.TopicClassInput) { r.Path = "" }, "field.topic_class.path"},
		{"access 为空", func(r *biz.TopicClassInput) { r.Access = "" }, "field.topic_class.access"},
	}
	for _, tc := range required {
		t.Run("必填："+tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			bad := in
			tc.blank(&bad)
			_, err := e.uc.Create(e.ctx, bad)
			assert.Equal(t, "不能为空", errorx.From(err).Metadata()[tc.field])
			assert.Empty(t, e.txCalls)
		})
	}

	deps := []struct {
		name   string
		expect func(e *tcEnv)
		check  func(t *testing.T, err error)
	}{
		{
			name: "产品不存在",
			expect: func(e *tcEnv) {
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tcProductID, biz.LockUpdate).
					Return(nil, biz.ErrProductNotFound)
			},
			check: func(t *testing.T, err error) { require.ErrorIs(t, err, biz.ErrProductNotFound) },
		},
		{
			name: "path 重复",
			expect: func(e *tcEnv) {
				e.expectLocked(tcProduct(biz.ProductDeveloping))
				e.repo.EXPECT().CountTopicClasses(gomock.Any(), testTenant, tcProductID).Return(1, nil)
				e.repo.EXPECT().InsertTopicClass(gomock.Any(), gomock.Any()).Return(nil, biz.ErrTopicClassPathDuplicated)
			},
			check: func(t *testing.T, err error) { require.ErrorIs(t, err, biz.ErrTopicClassPathDuplicated) },
		},
		{
			name: "计数失败",
			expect: func(e *tcEnv) {
				e.expectLocked(tcProduct(biz.ProductDeveloping))
				e.repo.EXPECT().CountTopicClasses(gomock.Any(), testTenant, tcProductID).Return(0, errorx.Internal("X", "db"))
			},
			check: func(t *testing.T, err error) { assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err)) },
		},
	}
	for _, tc := range deps {
		t.Run("依赖错误："+tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			tc.expect(e)
			_, err := e.uc.Create(e.ctx, in)
			tc.check(t, err)
		})
	}
}

func TestTopicClassUpdate(t *testing.T) {
	t.Parallel()
	target := biz.TopicClassTarget{TenantID: testTenant, ProductID: tcProductID, ID: tcID}
	upd := func(access biz.TopicAccess, desc string, fields ...string) biz.TopicClassUpdate {
		return biz.TopicClassUpdate{TopicClassTarget: target, Fields: fields, Access: access, Description: desc}
	}
	cases := []struct {
		name    string
		state   biz.ProductState
		cur     *biz.TopicClass
		in      biz.TopicClassUpdate
		changed []string
		err     error
		rule    string
		field   string
	}{
		{
			name: "开发中改 access 与描述", state: biz.ProductDeveloping, cur: storedClass("a/b", biz.TopicAccessPub),
			in:      upd(biz.TopicAccessAll, "新", biz.TopicClassFieldAccess, biz.TopicClassFieldDescription),
			changed: []string{biz.TopicClassFieldAccess, biz.TopicClassFieldDescription},
		},
		{
			name: "开发中只改描述", state: biz.ProductDeveloping, cur: storedClass("a/b", biz.TopicAccessPub),
			in: upd("", "新", biz.TopicClassFieldDescription), changed: []string{biz.TopicClassFieldDescription},
		},
		{
			name: "已发布改描述被拒", state: biz.ProductPublished, cur: storedClass("a/b", biz.TopicAccessPub),
			in: upd("", "新", biz.TopicClassFieldDescription), err: biz.ErrProductPublishedImmutable,
			field: "topic_class.description",
		},
		{
			name: "已发布改 access 被拒", state: biz.ProductPublished, cur: storedClass("a/b", biz.TopicAccessPub),
			in: upd(biz.TopicAccessSub, "d", biz.TopicClassFieldAccess), err: biz.ErrProductPublishedImmutable,
			field: "topic_class.access",
		},
		{
			name: "已发布同时改 access 与描述被拒", state: biz.ProductPublished, cur: storedClass("a/+", biz.TopicAccessSub),
			in:  upd(biz.TopicAccessPub, "新", biz.TopicClassFieldAccess, biz.TopicClassFieldDescription),
			err: biz.ErrProductPublishedImmutable, field: "topic_class.access",
		},
		{
			name: "订阅类改为发布类时通配符被拒", state: biz.ProductDeveloping, cur: storedClass("a/+", biz.TopicAccessSub),
			in: upd(biz.TopicAccessPub, "", biz.TopicClassFieldAccess), err: biz.ErrTopicClassInvalid,
			rule: topic.RuleWildcardNotAllowed,
		},
		{
			name: "etag 不匹配", state: biz.ProductDeveloping, cur: storedClass("a/b", biz.TopicAccessPub),
			in: biz.TopicClassUpdate{
				TopicClassTarget: biz.TopicClassTarget{TenantID: testTenant, ProductID: tcProductID, ID: tcID, ExpectedRevision: 1},
				Fields:           []string{biz.TopicClassFieldDescription}, Description: "新",
			},
			err: biz.ErrConflict,
		},
		{
			name: "取值相同不写库（已发布同样适用）", state: biz.ProductPublished, cur: storedClass("a/b", biz.TopicAccessPub),
			in: upd(biz.TopicAccessPub, "d", biz.TopicClassFieldAccess, biz.TopicClassFieldDescription),
		},
		{
			name: "掩码为空不写库", state: biz.ProductDeveloping, cur: storedClass("a/b", biz.TopicAccessPub),
			in: upd(biz.TopicAccessSub, "x"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			p := tcProduct(tc.state)
			get := e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(tc.cur, nil)
			gomock.InOrder(e.expectLocked(p), get)
			if tc.changed == nil {
				got, err := e.uc.Update(e.ctx, tc.in)
				if tc.err != nil {
					require.ErrorIs(t, err, tc.err)
					if tc.rule != "" {
						assert.Equal(t, tc.rule, errorx.From(err).Metadata()["rule"])
					}
					if tc.field != "" {
						assert.Equal(t, tc.field, errorx.From(err).Metadata()["field"])
					}
					return
				}
				require.NoError(t, err)
				assert.Same(t, tc.cur, got, "没有变化时返回当前值")
				return
			}
			old := *tc.cur
			update := e.repo.EXPECT().UpdateTopicClass(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
					assert.Equal(t, old.Revision, c.Revision, "以读取时的 revision 为条件")
					assert.Equal(t, old.Path, c.Path, "path 不可修改")
					out := *c
					out.Revision++
					return &out, nil
				})
			entry := e.expectChanged(t, p, update)
			got, err := e.uc.Update(e.ctx, tc.in)
			require.NoError(t, err)
			assert.Equal(t, old.Revision+1, got.Revision)
			assert.Equal(t, p.ProductKey, got.ProductKey)
			assert.Equal(t, "updated", entry.Action)
			assert.Equal(t, tc.changed, entry.ChangedFields)
			assert.Equal(t, old.Description, entry.Old.(*biz.TopicClass).Description)
			assert.Same(t, got, entry.New)
		})
	}

	t.Run("显式掩码 access 但未提供", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		_, err := e.uc.Update(e.ctx, upd("", "", biz.TopicClassFieldAccess))
		assert.Equal(t, "不能为空", errorx.From(err).Metadata()["field.topic_class.access"])
		assert.Empty(t, e.txCalls)
	})

	t.Run("Topic 类不存在", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		e.expectLocked(tcProduct(biz.ProductDeveloping))
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(nil, biz.ErrTopicClassNotFound)
		_, err := e.uc.Update(e.ctx, upd("", "x", biz.TopicClassFieldDescription))
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
	})
}

func TestTopicClassDelete(t *testing.T) {
	t.Parallel()
	target := biz.TopicClassTarget{TenantID: testTenant, ProductID: tcProductID, ID: tcID}

	t.Run("开发中删除", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		p := tcProduct(biz.ProductDeveloping)
		cur := storedClass("a/b", biz.TopicAccessPub)
		get := e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(cur, nil)
		del := e.repo.EXPECT().DeleteTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(nil)
		gomock.InOrder(e.expectLocked(p), get, del)
		entry := e.expectChanged(t, p, del)
		withEtag := target
		withEtag.ExpectedRevision = cur.Revision
		require.NoError(t, e.uc.Delete(e.ctx, withEtag))
		assert.Equal(t, "deleted", entry.Action)
		assert.Same(t, cur, entry.Old)
		assert.Nil(t, entry.New)
	})

	t.Run("已发布删除被拒", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		e.expectLocked(tcProduct(biz.ProductPublished))
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
			Return(storedClass("a/b", biz.TopicAccessPub), nil)
		err := e.uc.Delete(e.ctx, target)
		require.ErrorIs(t, err, biz.ErrProductPublishedImmutable)
		assert.Equal(t, "topic_classes", errorx.From(err).Metadata()["field"])
	})

	t.Run("etag 不匹配", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		e.expectLocked(tcProduct(biz.ProductDeveloping))
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
			Return(storedClass("a/b", biz.TopicAccessPub), nil)
		withEtag := target
		withEtag.ExpectedRevision = 9
		require.ErrorIs(t, e.uc.Delete(e.ctx, withEtag), biz.ErrConflict)
	})

	t.Run("递增 revision 失败时不发布事件", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		e.expectLocked(tcProduct(biz.ProductDeveloping))
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
			Return(storedClass("a/b", biz.TopicAccessPub), nil)
		e.repo.EXPECT().DeleteTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(nil)
		e.repo.EXPECT().TouchProduct(gomock.Any(), testTenant, tcProductID).Return(nil, biz.ErrProductNotFound)
		require.ErrorIs(t, e.uc.Delete(e.ctx, target), biz.ErrProductNotFound)
	})

	t.Run("发布事件失败时不写审计", func(t *testing.T) {
		t.Parallel()
		e := newTCEnv(t)
		p := tcProduct(biz.ProductDeveloping)
		e.expectLocked(p)
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
			Return(storedClass("a/b", biz.TopicAccessPub), nil)
		e.repo.EXPECT().DeleteTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(nil)
		e.repo.EXPECT().TouchProduct(gomock.Any(), testTenant, tcProductID).Return(p, nil)
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errorx.Internal("X", "outbox"))
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(e.uc.Delete(e.ctx, target)))
	})
}

func TestTopicClassRead(t *testing.T) {
	t.Parallel()
	p := tcProduct(biz.ProductPublished)
	// expectProduct 期望以快照读取产品（不加锁），返回 p 或 err。
	expectProduct := func(e *tcEnv, err error) {
		out := p
		if err != nil {
			out = nil
		}
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tcProductID, biz.LockNone).Return(out, err)
	}
	cases := []struct {
		name   string
		expect func(e *tcEnv)
		read   func(e *tcEnv) ([]*biz.TopicClass, error)
		count  int
		err    error
		code   errorx.Code
	}{
		{
			name: "Get 成功",
			expect: func(e *tcEnv) {
				expectProduct(e, nil)
				e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
					Return(storedClass("a/b", biz.TopicAccessPub), nil)
			},
			read:  getOne,
			count: 1,
		},
		{
			name: "List 成功",
			expect: func(e *tcEnv) {
				expectProduct(e, nil)
				e.repo.EXPECT().ListTopicClasses(gomock.Any(), testTenant, tcProductID).Return([]*biz.TopicClass{
					storedClass("a", biz.TopicAccessPub), storedClass("b", biz.TopicAccessSub),
				}, nil)
			},
			read:  listAll,
			count: 2,
		},
		{
			name:   "Get 他租户的产品",
			expect: func(e *tcEnv) { expectProduct(e, biz.ErrProductNotFound) },
			read:   getOne,
			err:    biz.ErrProductNotFound,
		},
		{
			name:   "List 他租户的产品",
			expect: func(e *tcEnv) { expectProduct(e, biz.ErrProductNotFound) },
			read:   listAll,
			err:    biz.ErrProductNotFound,
		},
		{
			name: "Get 不属于该产品的 Topic 类",
			expect: func(e *tcEnv) {
				expectProduct(e, nil)
				e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).
					Return(nil, biz.ErrTopicClassNotFound)
			},
			read: getOne,
			err:  biz.ErrTopicClassNotFound,
		},
		{
			name: "List 仓储失败",
			expect: func(e *tcEnv) {
				expectProduct(e, nil)
				e.repo.EXPECT().ListTopicClasses(gomock.Any(), testTenant, tcProductID).
					Return(nil, errorx.Internal("X", "db"))
			},
			read: listAll,
			code: errorx.CodeInternal,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			tc.expect(e)
			got, err := tc.read(e)
			assert.Equal(t, []string{"snapshot:" + testTenant.String()}, e.txCalls)
			switch {
			case tc.err != nil:
				require.ErrorIs(t, err, tc.err)
			case tc.code != errorx.CodeOK:
				assert.Equal(t, tc.code, errorx.CodeOf(err))
			default:
				require.NoError(t, err)
				require.Len(t, got, tc.count)
				for _, c := range got {
					assert.Equal(t, p.ProductKey, c.ProductKey)
				}
			}
		})
	}
}

// getOne 以 Get 读取 tcID，结果包装为切片以便与 List 共用断言。
func getOne(e *tcEnv) ([]*biz.TopicClass, error) {
	c, err := e.uc.Get(e.ctx, testTenant, tcProductID, tcID)
	if err != nil {
		return nil, err
	}
	return []*biz.TopicClass{c}, nil
}

func listAll(e *tcEnv) ([]*biz.TopicClass, error) { return e.uc.List(e.ctx, testTenant, tcProductID) }

// TestTopicScriptBinding 检查创建与修改时使用的都是合并后的权限和脚本开关。
func TestTopicScriptBinding(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name          string
		access        biz.TopicAccess
		version       int64
		repoErr, want error
	}{
		{"只能订阅", biz.TopicAccessSub, 1, nil, biz.ErrTopicClassInvalid},
		{"尚未发布", biz.TopicAccessAll, 0, nil, biz.ErrProductScriptRequired},
		{"缺少转换入口", biz.TopicAccessPub, 1, nil, biz.ErrProductScriptRequired},
		{"版本缺失", biz.TopicAccessAll, 1, biz.ErrProductScriptNotFound, biz.ErrProductScriptRequired},
		{"依赖故障", biz.TopicAccessPub, 1, biz.ErrUnavailable, biz.ErrUnavailable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTCEnv(t)
			p := tcProduct(biz.ProductDeveloping)
			p.ScriptVersion = tt.version
			e.expectLocked(p)
			if tt.access != biz.TopicAccessSub && tt.version > 0 {
				e.scripts.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tcProductID, tt.version).
					Return(&biz.ScriptVersion{Functions: []biz.ScriptFunction{biz.ScriptRawToProtocol}}, tt.repoErr)
			}
			_, err := e.uc.Create(e.ctx, biz.TopicClassInput{
				TenantID: testTenant, ProductID: tcProductID, Path: "custom", Access: tt.access, ScriptEnabled: true,
			})
			require.ErrorIs(t, err, tt.want)
		})
	}
	for _, disable := range []bool{false, true} {
		e := newTCEnv(t)
		p := tcProduct(biz.ProductDeveloping)
		p.ScriptVersion = 1
		current := storedClass("custom", biz.TopicAccessAll)
		current.ScriptEnabled = true
		e.expectLocked(p)
		e.repo.EXPECT().GetTopicClass(gomock.Any(), testTenant, tcProductID, tcID).Return(current, nil)
		in := biz.TopicClassUpdate{
			TopicClassTarget: biz.TopicClassTarget{TenantID: testTenant, ProductID: tcProductID, ID: tcID},
			Fields:           []string{biz.TopicClassFieldAccess}, Access: biz.TopicAccessSub,
		}
		if disable {
			in.Fields = append(in.Fields, biz.TopicClassFieldScriptEnabled)
			changed := *current
			changed.Access, changed.ScriptEnabled, changed.ProductKey = biz.TopicAccessSub, false, p.ProductKey
			updated := e.repo.EXPECT().UpdateTopicClass(gomock.Any(), &changed).Return(&changed, nil)
			e.expectChanged(t, p, updated)
		}
		got, err := e.uc.Update(e.ctx, in)
		if disable {
			require.NoError(t, err)
			assert.False(t, got.ScriptEnabled)
		} else {
			require.ErrorIs(t, err, biz.ErrTopicClassInvalid)
			assert.Equal(t, "script_requires_publish", errorx.From(err).Metadata()["rule"])
		}
	}
}
