package send

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/linxin2429/Starling/pkg/egress"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// 固定初始化字符串不接收业务输入，环境中的密码、服务文件、证书和运行时参数不能成为目标配置。
func (a *attempt) pgConfig(ctx context.Context) (*pgx.ConnConfig, error) {
	conn, err := pgx.ParseConfig("host=unused.invalid user=sink dbname=sink port=5432 sslmode=verify-full " +
		"passfile='' servicefile='' sslcert='' sslkey='' sslrootcert='' channel_binding=require " +
		"require_auth=scram-sha-256 target_session_attrs=any")
	if err != nil {
		return nil, biz.ErrEndpoint
	}
	d := &a.m.Config
	conn.Host, conn.Port, conn.Database, conn.User = d.Host, 5432, d.Database, a.m.Credential.Login
	conn.Password = string(a.m.Credential.Secret)
	conn.TLSConfig, err = a.tlsConfig(conn.Host)
	if err != nil {
		return nil, err
	}
	conn.Fallbacks = nil
	conn.SSLNegotiation = "postgres"
	conn.ConnectTimeout = 2 * time.Second
	conn.MaxProtocolMessageBodyLen = maxFrame
	conn.RuntimeParams = map[string]string{"application_name": "starling", "search_path": "pg_catalog"}
	conn.DefaultQueryExecMode = pgx.QueryExecModeExec
	conn.LookupFunc = func(_ context.Context, host string) ([]string, error) {
		if host != d.Host {
			return nil, egress.ErrBlocked
		}
		return []string{host}, nil
	}
	conn.DialFunc = a.dbDial(ctx)
	conn.AfterNetConnect = func(ctx context.Context, _ *pgconn.Config, c net.Conn) (net.Conn, error) {
		return c, a.handshake(ctx, c)
	}
	return conn, nil
}

func (a *attempt) postgres(ctx context.Context) biz.Outcome {
	cfg, err := a.pgConfig(ctx)
	if err != nil {
		return outcome(biz.PolicyBlocked, "PG_POLICY")
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		if e, ok := errors.AsType[*pgconn.PgError](err); ok && (e.Code == "28P01" || e.Code == "28000") {
			return outcome(biz.PolicyBlocked, "PG_AUTH")
		}
		return a.failure(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	return a.pgTransaction(ctx, conn)
}

func (a *attempt) pgTransaction(ctx context.Context, conn *pgx.Conn) biz.Outcome {
	a.pass(auth)
	if a.m.Purpose == biz.ProbeOnly {
		if err := a.begin(ctx); err != nil {
			return a.failure(err)
		}
		return pgProbe(ctx, conn, a.m.Config.Table)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return a.failure(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := a.begin(ctx); err != nil {
		return a.failure(err)
	}
	o, err := pgRow(ctx, tx, a.m)
	if err != nil {
		if rollback := tx.Rollback(ctx); rollback == nil {
			return outcome(biz.Rejected, "PG_ROLLED_BACK")
		}
		return a.failure(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return a.failure(err)
	}
	return o
}

func pgRow(ctx context.Context, tx pgx.Tx, m *biz.Material) (biz.Outcome, error) {
	table := pgx.Identifier{"public", m.Config.Table}.Sanitize()
	var hash string
	if m.Purpose == biz.Send {
		sql := "INSERT INTO " + table + ` (target_id,message_id,payload_digest,payload,signature,event_time)
            VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (target_id,message_id) DO NOTHING RETURNING payload_digest`
		err := tx.QueryRow(ctx, sql, m.TargetID, m.ActionID, digest(m), m.Payload, m.Signature, m.EventTime).Scan(&hash)
		if err == nil {
			return compare(m, hash), nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return biz.Outcome{}, err
		}
	}
	sql := "SELECT payload_digest FROM " + table + " WHERE target_id=$1 AND message_id=$2"
	err := tx.QueryRow(ctx, sql, m.TargetID, m.ActionID).Scan(&hash)
	if errors.Is(err, pgx.ErrNoRows) {
		if m.Purpose == biz.Query {
			return outcome(biz.Absent, "ROW_MISSING"), nil
		}
		return outcome(biz.Ambiguous, "ROW_UNKNOWN"), nil
	}
	if err != nil {
		return biz.Outcome{}, err
	}
	return compare(m, hash), nil
}

func pgProbe(ctx context.Context, conn *pgx.Conn, table string) biz.Outcome {
	const query = `SELECT
        (SELECT count(*)=6 FROM information_schema.columns WHERE table_schema='public' AND table_name=$1 AND
            ((column_name IN ('target_id','message_id') AND data_type='uuid')
             OR (column_name IN ('payload_digest','signature') AND data_type='text')
             OR (column_name='payload' AND data_type='bytea')
             OR (column_name='event_time' AND data_type='timestamp with time zone')))
        AND EXISTS(SELECT 1 FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid
            JOIN pg_namespace n ON n.oid=t.relnamespace
            WHERE n.nspname='public' AND t.relname=$1 AND i.indisunique AND i.indisvalid
            AND i.indnkeyatts=2 AND i.indpred IS NULL AND i.indimmediate
            AND pg_get_indexdef(i.indexrelid,1,true)='target_id'
            AND pg_get_indexdef(i.indexrelid,2,true)='message_id')
        AND NOT pg_is_in_recovery()`
	var ok bool
	if conn.QueryRow(ctx, query, table).Scan(&ok) != nil || !ok {
		return outcome(biz.Rejected, "PG_SCHEMA")
	}
	return outcome(biz.Confirmed, "PG_VERIFIED")
}
