package sink

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Verify 拒绝组登录与配置不一致、分组角色越权或工作队列租户清单漂移的实例。
func (w *Work) Verify(ctx context.Context, conn *mq.Conn, group string) error {
	if len(w.Registry) == 0 || !mq.ValidSinkGroup(group) {
		return biz.ErrDenied
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tenants := make([]uuid.UUID, 0, len(w.Registry))
	for tenant, route := range w.Registry {
		id, err := idgen.Parse(tenant)
		if err != nil || route.Group != group {
			return biz.ErrDenied
		}
		tenants = append(tenants, id)
	}
	if err := w.login(ctx, tenants[0].String(), group); err != nil {
		return err
	}
	cfg := mq.SinkStream(group, tenants, mq.DefaultSinkMaxMsgsPerSubject, mq.StreamOptions{})
	return mq.VerifyStreams(ctx, conn.JetStream(), cfg)
}

func (w *Work) login(ctx context.Context, tenant, group string) error {
	name := "rule_sink_" + strings.ReplaceAll(group, "-", "_")
	return w.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var ok bool
		err := found(tx.Raw(`SELECT current_user=session_user AND session_user::text=?
            AND NOT rolbypassrls AND NOT rolsuper AND NOT rolcreaterole
            AND has_column_privilege('rule_delivery','id','SELECT')
            AND NOT has_column_privilege('rule_sink_dispatch','payload_cipher','SELECT')
            AND NOT has_any_column_privilege('rule_sink_credential','SELECT')
            FROM pg_roles WHERE rolname=current_user`, name).Scan(&ok))
		if err != nil {
			return err
		}
		if !ok {
			return biz.ErrDenied
		}
		return nil
	})
}
