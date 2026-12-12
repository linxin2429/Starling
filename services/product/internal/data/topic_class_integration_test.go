//go:build integration

package data_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// tcEnv 是 Topic 类集成测试的环境：真实的仓储、outbox 事件、审计与用例；metrics 为用例指标的独立注册表。
type tcEnv struct {
	*repoEnv
	repo    *data.TopicClassRepo
	uc      *biz.TopicClassUsecase
	metrics *repoEnv
}

func newTCEnv(t *testing.T) *tcEnv {
	t.Helper()
	e := newRepoEnv(t)
	dt := data.New(e.db.App, e.clk, idgen.V7{})
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: e.clk, IDs: idgen.V7{}})
	auditCodec := aip.NewCodec("审计值")
	service.RegisterTopicClassAudit(auditCodec)
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(e.clk))
	require.NoError(t, err)
	repo := data.NewTopicClassRepo(dt)
	return &tcEnv{repoEnv: e, repo: repo, metrics: &repoEnv{reg: reg}, uc: biz.NewTopicClassUsecase(biz.TopicClassDeps{
		Tx: e.tx, Events: data.NewEventPublisher(dt, writer, aip.NewCodec("事件载荷")),
		Auditor: data.NewAuditor(dt, rec, auditCodec), IDs: idgen.V7{}, Products: e.products, TopicClasses: repo,
		Metrics: m,
	})}
}

func classInput(p *biz.Product, path string, access biz.TopicAccess) biz.TopicClassInput {
	return biz.TopicClassInput{TenantID: p.TenantID, ProductID: p.ID, Path: path, Access: access}
}

// productChanged 返回租户的全部 product.changed 载荷（按写入顺序）与对应的 aggregate_version。
func (e *tcEnv) productChanged(t *testing.T, tenant uuid.UUID) ([]*productv1.ProductChangedPayload, []int64) {
	t.Helper()
	rows, err := e.adminConn(t).Query(t.Context(), `SELECT payload FROM mq_outbox
WHERE subject = 'dom.product.product.changed' AND tenant_id = $1 ORDER BY created_at, id`, tenant)
	require.NoError(t, err)
	raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)
	out, versions := make([]*productv1.ProductChangedPayload, 0, len(raws)), make([]int64, 0, len(raws))
	for _, raw := range raws {
		de := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(raw, de))
		p := &productv1.ProductChangedPayload{}
		require.NoError(t, de.GetPayload().UnmarshalTo(p))
		out, versions = append(out, p), append(versions, de.GetAggregateVersion())
	}
	return out, versions
}

// TestTopicClassRepo 覆盖仓储：插入与读取往返、按 path 升序列出、计数、path 唯一约束翻译、条件更新、删除、
// 产品 revision 递增，以及子资源必须属于路径中的产品、他租户不可见（RLS 与显式租户条件）。
func TestTopicClassRepo(t *testing.T) {
	e := newTCEnv(t)
	tenant, other := idgen.New(), idgen.New()
	p := e.create(t, newProduct(tenant, "p"), emptyDoc(t))
	q := e.create(t, newProduct(tenant, "q"), emptyDoc(t))
	ctx := userCtx(t.Context(), tenant)
	in := func(fn func(ctx context.Context) error) error { return e.tx.InTx(ctx, tenant, fn) }

	var a *biz.TopicClass
	require.NoError(t, in(func(ctx context.Context) error {
		var err error
		a, err = e.repo.InsertTopicClass(ctx, &biz.TopicClass{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Path: "z/up", Access: biz.TopicAccessPub, Description: "d",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), a.Revision)
		assert.Equal(t, "user:u1", a.CreatedBy)
		_, err = e.repo.InsertTopicClass(ctx, &biz.TopicClass{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Path: "a/+", Access: biz.TopicAccessSub,
		})
		require.NoError(t, err)
		got, err := e.repo.GetTopicClass(ctx, tenant, p.ID, a.ID)
		require.NoError(t, err)
		assert.Equal(t, a, got, "读出与写入相同（时间截断到微秒）")
		list, err := e.repo.ListTopicClasses(ctx, tenant, p.ID)
		require.NoError(t, err)
		require.Len(t, list, 2)
		assert.Equal(t, []string{"a/+", "z/up"}, []string{list[0].Path, list[1].Path}, "按 path 升序")
		n, err := e.repo.CountTopicClasses(ctx, tenant, p.ID)
		require.NoError(t, err)
		assert.Equal(t, 2, n)

		// 子资源必须属于路径中的产品
		_, err = e.repo.GetTopicClass(ctx, tenant, q.ID, a.ID)
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
		require.ErrorIs(t, e.repo.DeleteTopicClass(ctx, tenant, q.ID, a.ID), biz.ErrTopicClassNotFound)
		n, err = e.repo.CountTopicClasses(ctx, tenant, q.ID)
		require.NoError(t, err)
		assert.Zero(t, n)

		next := *a
		next.Access, next.Description = biz.TopicAccessAll, "新"
		updated, err := e.repo.UpdateTopicClass(ctx, &next)
		require.NoError(t, err)
		assert.Equal(t, int64(2), updated.Revision)
		assert.Equal(t, biz.TopicAccessAll, updated.Access)
		assert.Equal(t, a.CreatedAt, updated.CreatedAt)
		_, err = e.repo.UpdateTopicClass(ctx, &next)
		require.ErrorIs(t, err, biz.ErrConflict, "revision 条件不满足")
		wrongProduct := *updated
		wrongProduct.ProductID = q.ID
		_, err = e.repo.UpdateTopicClass(ctx, &wrongProduct)
		require.ErrorIs(t, err, biz.ErrConflict, "不属于该产品的行不会被更新")

		touched, err := e.repo.TouchProduct(ctx, tenant, p.ID)
		require.NoError(t, err)
		assert.Equal(t, p.Revision+1, touched.Revision)
		assert.Equal(t, p.ProductKey, touched.ProductKey)
		return nil
	}))

	// path 在产品内唯一（不同产品可以相同）；唯一约束翻译为 TOPIC_CLASS_PATH_DUPLICATED，事务回滚
	err := in(func(ctx context.Context) error {
		_, err := e.repo.InsertTopicClass(ctx, &biz.TopicClass{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Path: "z/up", Access: biz.TopicAccessSub,
		})
		return err
	})
	require.ErrorIs(t, err, biz.ErrTopicClassPathDuplicated)
	assert.Equal(t, "z/up", errorx.From(err).Metadata()["path"])
	require.NoError(t, in(func(ctx context.Context) error {
		_, err := e.repo.InsertTopicClass(ctx, &biz.TopicClass{
			ID: idgen.New(), TenantID: tenant, ProductID: q.ID, Path: "z/up", Access: biz.TopicAccessSub,
		})
		return err
	}))

	// 他租户：RLS 与显式租户条件都使其不可见
	require.NoError(t, e.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		_, err := e.repo.GetTopicClass(ctx, other, p.ID, a.ID)
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
		_, err = e.repo.GetTopicClass(ctx, tenant, p.ID, a.ID)
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound, "省略租户条件仍被 RLS 隔离")
		list, err := e.repo.ListTopicClasses(ctx, tenant, p.ID)
		require.NoError(t, err)
		assert.Empty(t, list)
		require.ErrorIs(t, e.repo.DeleteTopicClass(ctx, tenant, p.ID, a.ID), biz.ErrTopicClassNotFound)
		_, err = e.repo.TouchProduct(ctx, tenant, p.ID)
		require.ErrorIs(t, err, biz.ErrProductNotFound)
		return nil
	}))

	require.NoError(t, in(func(ctx context.Context) error {
		require.NoError(t, e.repo.DeleteTopicClass(ctx, tenant, p.ID, a.ID))
		require.ErrorIs(t, e.repo.DeleteTopicClass(ctx, tenant, p.ID, a.ID), biz.ErrTopicClassNotFound)
		_, err := e.repo.GetTopicClass(ctx, tenant, p.ID, a.ID)
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
		return nil
	}))
}

// TestTopicClassFlow 经用例走通：创建、更新、删除各自递增产品 revision、发布 product.changed（TOPIC_CLASSES_CHANGED）并写审计；
// 已发布的产品只允许新增；被拒的写入不留下事件与审计。
func TestTopicClassFlow(t *testing.T) {
	e := newTCEnv(t)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.create(t, newProduct(tenant, "p"), emptyDoc(t))

	c, err := e.uc.Create(ctx, classInput(p, "telemetry/up", biz.TopicAccessPub))
	require.NoError(t, err)
	assert.Equal(t, "/"+p.ProductKey+"/${deviceName}/user/telemetry/up", c.Template())
	_, err = e.uc.Create(ctx, classInput(p, "telemetry/up", biz.TopicAccessSub))
	require.ErrorIs(t, err, biz.ErrTopicClassPathDuplicated)
	_, err = e.uc.Create(ctx, classInput(p, "cmd/#", biz.TopicAccessPub))
	require.ErrorIs(t, err, biz.ErrTopicClassInvalid)

	c, err = e.uc.Update(ctx, biz.TopicClassUpdate{
		TopicClassTarget: biz.TopicClassTarget{TenantID: tenant, ProductID: p.ID, ID: c.ID, ExpectedRevision: c.Revision},
		Fields:           []string{biz.TopicClassFieldAccess}, Access: biz.TopicAccessAll,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), c.Revision)
	unchanged, err := e.uc.Update(ctx, biz.TopicClassUpdate{
		TopicClassTarget: biz.TopicClassTarget{TenantID: tenant, ProductID: p.ID, ID: c.ID},
		Fields:           []string{biz.TopicClassFieldAccess}, Access: biz.TopicAccessAll,
	})
	require.NoError(t, err)
	assert.Equal(t, c.Revision, unchanged.Revision, "没有变化不写库")
	sub, err := e.uc.Create(ctx, classInput(p, "cmd/+", biz.TopicAccessSub))
	require.NoError(t, err)
	require.NoError(t, e.uc.Delete(ctx, biz.TopicClassTarget{TenantID: tenant, ProductID: p.ID, ID: sub.ID}))

	got, err := e.get(t.Context(), tenant, p.ID)
	require.NoError(t, err)
	assert.Equal(t, p.Revision+4, got.Revision, "创建、更新、创建、删除各递增一次")
	events, versions := e.productChanged(t, tenant)
	require.Len(t, events, 4)
	for i, ev := range events {
		assert.Equal(t, productv1.ProductChangedPayload_CHANGE_TOPIC_CLASSES_CHANGED, ev.GetChange())
		assert.Equal(t, p.Revision+int64(i)+1, ev.GetRevision())
		assert.Equal(t, ev.GetRevision(), versions[i])
		assert.Equal(t, p.ProductKey, ev.GetProductKey())
	}
	for subject, want := range map[string]int{
		"audit.product.topic_class.created": 2, "audit.product.topic_class.updated": 1,
		"audit.product.topic_class.deleted": 1,
	} {
		assert.Equal(t, want, e.countRows(t, "mq_outbox WHERE subject = $1 AND tenant_id = $2", subject, tenant), subject)
	}

	// 已发布：只允许新增，修改（含描述）与删除都被拒
	e.adminExec(t, `UPDATE product SET state = 'published', thing_model_version = 1, publish_time = now() WHERE id = $1`,
		p.ID)
	target := biz.TopicClassTarget{TenantID: tenant, ProductID: p.ID, ID: c.ID}
	_, err = e.uc.Update(ctx, biz.TopicClassUpdate{
		TopicClassTarget: target, Fields: []string{biz.TopicClassFieldAccess}, Access: biz.TopicAccessPub,
	})
	require.ErrorIs(t, err, biz.ErrProductPublishedImmutable)
	require.ErrorIs(t, e.uc.Delete(ctx, target), biz.ErrProductPublishedImmutable)
	_, err = e.uc.Update(ctx, biz.TopicClassUpdate{
		TopicClassTarget: target, Fields: []string{biz.TopicClassFieldDescription}, Description: "已发布改描述",
	})
	require.ErrorIs(t, err, biz.ErrProductPublishedImmutable)
	_, err = e.uc.Create(ctx, classInput(p, "event/alarm", biz.TopicAccessPub))
	require.NoError(t, err)
	events, _ = e.productChanged(t, tenant)
	assert.Len(t, events, 5, "被拒的写入没有事件")
	list, err := e.uc.List(ctx, tenant, p.ID)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, []string{"event/alarm", "telemetry/up"}, []string{list[0].Path, list[1].Path})
	assert.Equal(t, c.Description, list[1].Description, "被拒的修改没有写库")
	assert.Equal(t, c.Revision, list[1].Revision)
}

// TestTopicClassQuotaConcurrent 覆盖 Topic 类配额边界：已有 48 个时并发创建 8 个，只有 2 个成功，总数恰为 50
// （创建事务先锁产品行再计数，D6、D14）；其余返回 QUOTA_EXCEEDED 并计入指标。
func TestTopicClassQuotaConcurrent(t *testing.T) {
	e := newTCEnv(t)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.create(t, newProduct(tenant, "p"), emptyDoc(t))
	const existing, concurrent = biz.MaxTopicClassesPerProduct - 2, 8
	e.adminExec(t, `INSERT INTO product_topic_class (id, tenant_id, product_id, path, access, created_by, updated_by)
SELECT gen_random_uuid(), $1, $2, 'seed/' || g, 'pub', 'test', 'test' FROM generate_series(1, $3::int) g`,
		tenant, p.ID, existing)

	errs := make([]error, concurrent)
	var wg sync.WaitGroup
	for i := range concurrent {
		wg.Go(func() {
			_, errs[i] = e.uc.Create(ctx, classInput(p, fmt.Sprintf("c/%d", i), biz.TopicAccessPub))
		})
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case errorx.IsReason(err, errorx.ReasonQuotaExceeded):
			assert.Equal(t, biz.QuotaTopicClassesPerProduct, errorx.From(err).Metadata()["quota"])
		default:
			require.NoError(t, err, "没有死锁或其他失败")
		}
	}
	assert.Equal(t, 2, ok)
	assert.Equal(t, biz.MaxTopicClassesPerProduct,
		e.countRows(t, "product_topic_class WHERE product_id = $1", p.ID), "不超额")
	assert.InDelta(t, concurrent-2, e.metrics.metricValue(t, "iot_product_quota_rejections_total",
		"quota", biz.QuotaTopicClassesPerProduct), 0)
	got, err := e.get(t.Context(), tenant, p.ID)
	require.NoError(t, err)
	assert.Equal(t, p.Revision+2, got.Revision)
}

// TestTopicClassCreateWaitsForProductDelete 覆盖删除产品与创建 Topic 类交错：删除事务持有产品行锁时，创建在锁上等待；
// 删除提交后，创建以 PRODUCT_NOT_FOUND 结束，不会给已删除的产品写入 Topic 类。
func TestTopicClassCreateWaitsForProductDelete(t *testing.T) {
	e := newTCEnv(t)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.create(t, newProduct(tenant, "p"), emptyDoc(t))

	// 两个 goroutine 都以 t.Context() 被取消作为退出信号：测试提前失败时，删除事务不再等待 release 并回滚，
	// 等锁的创建随之取消（TEST-08）。
	locked, release, deleted := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		deleted <- e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
			if _, err := e.products.GetProduct(ctx, tenant, p.ID, biz.LockUpdate); err != nil {
				return err
			}
			close(locked)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			_, err := e.products.SoftDeleteProduct(ctx, tenant, p.ID)
			return err
		})
	}()
	select {
	case <-locked:
	case err := <-deleted:
		require.FailNow(t, "删除事务未取得产品行锁", "%v", err)
	}
	created := make(chan error, 1)
	go func() {
		_, err := e.uc.Create(ctx, classInput(p, "late/up", biz.TopicAccessPub))
		created <- err
	}()
	require.Eventually(t, func() bool {
		var n int
		err := e.adminRow(t, `SELECT count(*) FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&n)
		return err == nil && n >= 1
	}, 20*time.Second, 10*time.Millisecond, "创建未进入等锁状态")
	close(release)
	require.NoError(t, <-deleted)
	require.ErrorIs(t, <-created, biz.ErrProductNotFound)
	assert.Zero(t, e.countRows(t, "product_topic_class WHERE product_id = $1", p.ID))
	events, _ := e.productChanged(t, tenant)
	assert.Empty(t, events)
}
